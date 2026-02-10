import logging
import azure.durable_functions as df

logger = logging.getLogger(__name__)

bp = df.Blueprint()

PERSONA_NAMES = ["Alice", "Bob", "Carol"]


# ---------------------------------------------------------------------------
# Pipeline variant 1: signal_entity in sub-orchestration (expected to HANG)
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def pipeline_with_signal(context: df.DurableOrchestrationContext):
    """Bug #497 test: pipeline that uses signal_entity to call task_done.

    This is expected to HANG after all 3 activities complete, because
    signal_entity in sub-orchestrations is broken (GitHub #497).
    """
    input_data = context.get_input()
    task = input_data["task"]
    persona = input_data["persona"]

    context.set_custom_status({"step": "agent_a", "status": "running", "variant": "signal_entity"})
    result = yield context.call_activity("agent_a", task)

    context.set_custom_status({"step": "agent_b", "status": "running", "variant": "signal_entity"})
    result = yield context.call_activity("agent_b", result)

    context.set_custom_status({"step": "agent_c", "status": "running", "variant": "signal_entity"})
    result = yield context.call_activity("agent_c", result)

    # THIS IS THE LINE EXPECTED TO HANG (bug #497)
    entity_id = df.EntityId("persona_entity", persona)
    context.signal_entity(entity_id, "task_done")

    context.set_custom_status({"step": "done", "status": "completed", "variant": "signal_entity"})
    if not context.is_replaying:
        logger.info(f"pipeline_with_signal [{persona}]: completed (signal_entity did NOT hang!)")

    return result


# ---------------------------------------------------------------------------
# Pipeline variant 2: call_entity in sub-orchestration (expected to WORK)
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def pipeline_with_call_entity(context: df.DurableOrchestrationContext):
    """Bug #497 workaround test: pipeline that uses call_entity for task_done.

    call_entity is synchronous and should complete normally, even in
    sub-orchestrations. This validates the workaround.
    """
    input_data = context.get_input()
    task = input_data["task"]
    persona = input_data["persona"]

    context.set_custom_status({"step": "agent_a", "status": "running", "variant": "call_entity"})
    result = yield context.call_activity("agent_a", task)

    context.set_custom_status({"step": "agent_b", "status": "running", "variant": "call_entity"})
    result = yield context.call_activity("agent_b", result)

    context.set_custom_status({"step": "agent_c", "status": "running", "variant": "call_entity"})
    result = yield context.call_activity("agent_c", result)

    # This should work — call_entity is synchronous, not affected by bug #497
    entity_id = df.EntityId("persona_entity", persona)
    yield context.call_entity(entity_id, "task_done")

    context.set_custom_status({"step": "done", "status": "completed", "variant": "call_entity"})
    if not context.is_replaying:
        logger.info(f"pipeline_with_call_entity [{persona}]: completed")

    return result


# ---------------------------------------------------------------------------
# Dispatcher variant for bug test (uses pipeline_with_signal)
# Parent does NOT signal task_done — the pipeline is supposed to do it.
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def dispatcher_bug_test(context: df.DurableOrchestrationContext):
    """Dispatcher that uses pipeline_with_signal (the buggy variant).

    Does NOT signal task_done from parent — the pipeline handles it.
    If bug #497 is present, the pipeline hangs and task_done never fires.
    """
    input_data = context.get_input()
    task = input_data["task"]
    task_id = context.new_uuid()

    # Fill-first routing via atomic try_acquire
    chosen_persona = None
    for name in PERSONA_NAMES:
        entity_id = df.EntityId("persona_entity", name)
        acquired = yield context.call_entity(entity_id, "try_acquire")
        if not context.is_replaying:
            logger.info(f"Dispatcher-BugTest [{task_id}]: {name} try_acquire={acquired}")
        if acquired:
            chosen_persona = name
            break

    if chosen_persona is None:
        return {"error": "All personas at capacity", "task": task}

    if not context.is_replaying:
        logger.info(f"Dispatcher-BugTest [{task_id}]: routing '{task}' to {chosen_persona}")

    pipeline_instance_id = f"bugtest-{task_id}"
    context.set_custom_status({
        "status": "running_pipeline",
        "persona": chosen_persona,
        "task": task,
        "variant": "signal_entity (bug #497 test)",
        "pipeline_instance_id": pipeline_instance_id,
    })

    pipeline_input = {"task": task, "persona": chosen_persona}
    result = yield context.call_sub_orchestrator(
        "pipeline_with_signal",
        input_=pipeline_input,
        instance_id=pipeline_instance_id,
    )

    # NO task_done signal here — pipeline_with_signal handles it (or hangs trying)

    context.set_custom_status({
        "status": "completed",
        "persona": chosen_persona,
        "variant": "signal_entity (bug #497 test)",
    })

    return {
        "persona": chosen_persona,
        "task": task,
        "task_id": str(task_id),
        "pipeline_instance_id": pipeline_instance_id,
        "variant": "signal_entity",
        "result": result,
    }


# ---------------------------------------------------------------------------
# Dispatcher variant for workaround test (uses pipeline_with_call_entity)
# Parent does NOT signal task_done — the pipeline handles it via call_entity.
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def dispatcher_workaround_test(context: df.DurableOrchestrationContext):
    """Dispatcher that uses pipeline_with_call_entity (the workaround variant).

    Does NOT signal task_done from parent — the pipeline handles it via call_entity.
    Expected to complete normally.
    """
    input_data = context.get_input()
    task = input_data["task"]
    task_id = context.new_uuid()

    # Fill-first routing via atomic try_acquire
    chosen_persona = None
    for name in PERSONA_NAMES:
        entity_id = df.EntityId("persona_entity", name)
        acquired = yield context.call_entity(entity_id, "try_acquire")
        if not context.is_replaying:
            logger.info(f"Dispatcher-Workaround [{task_id}]: {name} try_acquire={acquired}")
        if acquired:
            chosen_persona = name
            break

    if chosen_persona is None:
        return {"error": "All personas at capacity", "task": task}

    if not context.is_replaying:
        logger.info(f"Dispatcher-Workaround [{task_id}]: routing '{task}' to {chosen_persona}")

    pipeline_instance_id = f"workaround-{task_id}"
    context.set_custom_status({
        "status": "running_pipeline",
        "persona": chosen_persona,
        "task": task,
        "variant": "call_entity (workaround test)",
        "pipeline_instance_id": pipeline_instance_id,
    })

    pipeline_input = {"task": task, "persona": chosen_persona}
    result = yield context.call_sub_orchestrator(
        "pipeline_with_call_entity",
        input_=pipeline_input,
        instance_id=pipeline_instance_id,
    )

    # NO task_done signal here — pipeline_with_call_entity handles it via call_entity

    context.set_custom_status({
        "status": "completed",
        "persona": chosen_persona,
        "variant": "call_entity (workaround test)",
    })

    return {
        "persona": chosen_persona,
        "task": task,
        "task_id": str(task_id),
        "pipeline_instance_id": pipeline_instance_id,
        "variant": "call_entity",
        "result": result,
    }


# ---------------------------------------------------------------------------
# Pipeline that fails at step 2 BUT catches its own error.
# Returns a structured result (never throws to the parent).
# This is the correct pattern: pipeline owns its error handling.
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def pipeline_with_failure(context: df.DurableOrchestrationContext):
    """Pipeline that fails at step 2 but catches the error.

    Returns {"status": "failed", "error": "...", "completed_steps": [...]}
    instead of throwing. The dispatcher always gets a result, so task_done
    always fires.
    """
    input_data = context.get_input()
    task = input_data["task"]
    persona = input_data["persona"]

    completed_steps = []
    result = task

    steps = [
        ("agent_a", "agent_a"),
        ("agent_fail", "agent_fail"),
        ("agent_c", "agent_c"),
    ]

    for i, (step_name, activity_name) in enumerate(steps):
        context.set_custom_status({
            "step": step_name,
            "status": "running",
            "persona": persona,
            "step_number": i + 1,
            "total_steps": len(steps),
        })

        try:
            result = yield context.call_activity(activity_name, result)
            completed_steps.append(step_name)
        except Exception as e:
            if not context.is_replaying:
                logger.warning(f"Pipeline [{persona}]: {step_name} failed: {e}")
            context.set_custom_status({
                "step": step_name,
                "status": "failed",
                "persona": persona,
                "step_number": i + 1,
                "total_steps": len(steps),
            })
            return {
                "status": "failed",
                "failed_step": step_name,
                "error": str(e),
                "completed_steps": completed_steps,
            }

    context.set_custom_status({
        "step": "done",
        "status": "completed",
        "persona": persona,
    })
    return {"status": "success", "result": result, "completed_steps": completed_steps}


# ---------------------------------------------------------------------------
# Dispatcher WITHOUT pipeline error handling (raw pipeline that throws).
# If the pipeline throws, task_done never fires → slot leak.
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def pipeline_raw_failure(context: df.DurableOrchestrationContext):
    """Pipeline that throws to the parent (no internal error handling)."""
    input_data = context.get_input()
    task = input_data["task"]
    persona = input_data["persona"]

    result = yield context.call_activity("agent_a", task)
    result = yield context.call_activity("agent_fail", result)  # THROWS
    result = yield context.call_activity("agent_c", result)
    return result


@bp.orchestration_trigger(context_name="context")
def dispatcher_no_error_handling(context: df.DurableOrchestrationContext):
    """Dispatcher with raw-failing pipeline. Proves slot leak."""
    input_data = context.get_input()
    task = input_data["task"]
    task_id = context.new_uuid()

    chosen_persona = None
    for name in PERSONA_NAMES:
        entity_id = df.EntityId("persona_entity", name)
        acquired = yield context.call_entity(entity_id, "try_acquire")
        if acquired:
            chosen_persona = name
            break

    if chosen_persona is None:
        return {"error": "All personas at capacity", "task": task}

    if not context.is_replaying:
        logger.info(f"Dispatcher-NoErrorHandling [{task_id}]: routing to {chosen_persona}")

    entity_id = df.EntityId("persona_entity", chosen_persona)
    pipeline_instance_id = f"fail-nohandling-{task_id}"

    result = yield context.call_sub_orchestrator(
        "pipeline_raw_failure",
        input_={"task": task, "persona": chosen_persona},
        instance_id=pipeline_instance_id,
    )

    # Never executes — pipeline threw, dispatcher fails
    context.signal_entity(entity_id, "task_done")

    return {"persona": chosen_persona, "task": task, "result": result}


# ---------------------------------------------------------------------------
# Dispatcher WITH error-handling pipeline.
# Pipeline catches its own errors and always returns a result.
# Dispatcher always reaches task_done → no slot leak.
# ---------------------------------------------------------------------------

@bp.orchestration_trigger(context_name="context")
def dispatcher_with_error_handling(context: df.DurableOrchestrationContext):
    """Dispatcher with error-handling pipeline. No slot leak.

    The pipeline catches errors internally and returns a structured result.
    The dispatcher always gets a result (never an exception), so task_done
    always fires. This is the correct pattern.

    NOTE: try/finally with yield DOES NOT WORK in Durable Functions Python —
    it causes a non-determinism error during replay. The solution is to make
    the pipeline own its error handling so the dispatcher never needs try/finally.
    """
    input_data = context.get_input()
    task = input_data["task"]
    task_id = context.new_uuid()

    chosen_persona = None
    for name in PERSONA_NAMES:
        entity_id = df.EntityId("persona_entity", name)
        acquired = yield context.call_entity(entity_id, "try_acquire")
        if acquired:
            chosen_persona = name
            break

    if chosen_persona is None:
        return {"error": "All personas at capacity", "task": task}

    if not context.is_replaying:
        logger.info(f"Dispatcher-WithErrorHandling [{task_id}]: routing to {chosen_persona}")

    entity_id = df.EntityId("persona_entity", chosen_persona)
    pipeline_instance_id = f"fail-handled-{task_id}"

    # Pipeline catches its own errors — always returns, never throws
    result = yield context.call_sub_orchestrator(
        "pipeline_with_failure",
        input_={"task": task, "persona": chosen_persona},
        instance_id=pipeline_instance_id,
    )

    # This ALWAYS runs because pipeline never throws
    context.signal_entity(entity_id, "task_done")

    if result.get("status") == "failed":
        context.set_custom_status({
            "status": "failed",
            "persona": chosen_persona,
            "failed_step": result.get("failed_step"),
        })
    else:
        context.set_custom_status({
            "status": "completed",
            "persona": chosen_persona,
        })

    return {
        "persona": chosen_persona,
        "task": task,
        "task_id": str(task_id),
        "pipeline_instance_id": pipeline_instance_id,
        "pipeline_result": result,
    }
