import logging
import azure.durable_functions as df

logger = logging.getLogger(__name__)

bp = df.Blueprint()


@bp.orchestration_trigger(context_name="context")
def pipeline_orchestration(context: df.DurableOrchestrationContext):
    """Pipeline sub-orchestration: runs agent_a → agent_b → agent_c in sequence.

    Sets custom_status before each step so monitoring can track progress.

    Input: {"task": "Invoice #101", "persona": "Alice"}
    """
    input_data = context.get_input()
    task = input_data["task"]
    persona = input_data["persona"]

    # Step 1: agent_a
    context.set_custom_status({
        "step": "agent_a",
        "status": "running",
        "persona": persona,
        "step_number": 1,
        "total_steps": 3,
    })
    if not context.is_replaying:
        logger.info(f"Pipeline [{persona}]: starting agent_a")
    result = yield context.call_activity("agent_a", task)

    # Step 2: agent_b
    context.set_custom_status({
        "step": "agent_b",
        "status": "running",
        "persona": persona,
        "step_number": 2,
        "total_steps": 3,
    })
    if not context.is_replaying:
        logger.info(f"Pipeline [{persona}]: starting agent_b")
    result = yield context.call_activity("agent_b", result)

    # Step 3: agent_c
    context.set_custom_status({
        "step": "agent_c",
        "status": "running",
        "persona": persona,
        "step_number": 3,
        "total_steps": 3,
    })
    if not context.is_replaying:
        logger.info(f"Pipeline [{persona}]: starting agent_c")
    result = yield context.call_activity("agent_c", result)

    # Done
    context.set_custom_status({
        "step": "done",
        "status": "completed",
        "persona": persona,
        "step_number": 3,
        "total_steps": 3,
    })
    if not context.is_replaying:
        logger.info(f"Pipeline [{persona}]: completed")

    return result
