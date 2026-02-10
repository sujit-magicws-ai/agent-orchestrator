import logging
import azure.durable_functions as df

logger = logging.getLogger(__name__)

bp = df.Blueprint()

PERSONA_NAMES = ["Alice", "Bob", "Carol"]


@bp.orchestration_trigger(context_name="context")
def dispatcher_orchestration(context: df.DurableOrchestrationContext):
    """Dispatcher: route task to least-loaded persona, run pipeline, decrement on completion.

    Uses atomic try_acquire: entity checks depth < max AND increments in one call.
    This prevents race conditions where concurrent dispatchers see stale depths.

    1. For each persona, call try_acquire (atomic check-and-increment)
    2. Start pipeline sub-orchestration and wait
    3. Signal task_done to decrement counter
    4. Return result

    Input: {"task": "Invoice #101"}
    """
    input_data = context.get_input()
    task = input_data["task"]

    # Generate replay-safe task ID
    task_id = context.new_uuid()

    # Fill-first routing: atomic try_acquire (check + increment in one call)
    chosen_persona = None
    for name in PERSONA_NAMES:
        entity_id = df.EntityId("persona_entity", name)
        acquired = yield context.call_entity(entity_id, "try_acquire")
        if not context.is_replaying:
            logger.info(f"Dispatcher [{task_id}]: {name} try_acquire={acquired}")
        if acquired:
            chosen_persona = name
            break

    # All personas full → return error
    if chosen_persona is None:
        if not context.is_replaying:
            logger.warning(f"Dispatcher [{task_id}]: all personas at capacity")
        context.set_custom_status({
            "status": "rejected",
            "reason": "all_at_capacity",
            "task": task,
        })
        return {"error": "All personas at capacity", "task": task}

    if not context.is_replaying:
        logger.info(f"Dispatcher [{task_id}]: routing '{task}' to {chosen_persona}")

    # Counter already incremented by try_acquire — no separate signal needed
    entity_id = df.EntityId("persona_entity", chosen_persona)

    # Set dispatcher custom status (includes pipeline instance ID for monitoring)
    pipeline_instance_id = f"pipeline-{task_id}"
    context.set_custom_status({
        "status": "running_pipeline",
        "persona": chosen_persona,
        "task": task,
        "task_id": str(task_id),
        "pipeline_instance_id": pipeline_instance_id,
    })

    # Start pipeline sub-orchestration and wait for completion
    pipeline_input = {"task": task, "persona": chosen_persona}
    result = yield context.call_sub_orchestrator(
        "pipeline_orchestration",
        input_=pipeline_input,
        instance_id=pipeline_instance_id,
    )

    # Signal task_done to decrement counter (fire-and-forget)
    context.signal_entity(entity_id, "task_done")

    context.set_custom_status({
        "status": "completed",
        "persona": chosen_persona,
        "task": task,
        "task_id": str(task_id),
        "pipeline_instance_id": pipeline_instance_id,
    })

    if not context.is_replaying:
        logger.info(f"Dispatcher [{task_id}]: {chosen_persona} completed '{task}'")

    return {
        "persona": chosen_persona,
        "task": task,
        "task_id": str(task_id),
        "pipeline_instance_id": pipeline_instance_id,
        "result": result,
    }
