import time
import logging
from temporalio import activity
from temporalio.client import Client

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Persona manager activities (route updates/signals via Temporal client)
# ExternalWorkflowHandle only supports signal/cancel — NOT execute_update.
# So we use async activities with activity.client() for atomic try_acquire.
# ---------------------------------------------------------------------------


@activity.defn
async def try_acquire_persona(input: dict) -> dict:
    """Send try_acquire update to PersonaManager workflow via client.
    Must be async to use activity.client().
    """
    from models.types import TryAcquireRequest
    from workflows.persona_workflow import PersonaManagerWorkflow

    workflow_id = input["workflow_id"]
    persona = input["persona"]

    client: Client = activity.client()
    handle = client.get_workflow_handle(workflow_id)

    response = await handle.execute_update(
        PersonaManagerWorkflow.try_acquire,
        TryAcquireRequest(persona=persona),
    )

    return {
        "acquired": response.acquired,
        "persona": response.persona,
        "queue_depth": response.queue_depth,
    }


@activity.defn
async def signal_task_done(input: dict) -> dict:
    """Send task_done signal to PersonaManager workflow via client."""
    from models.types import TaskDoneRequest
    from workflows.persona_workflow import PersonaManagerWorkflow

    workflow_id = input["workflow_id"]
    persona = input["persona"]

    client: Client = activity.client()
    handle = client.get_workflow_handle(workflow_id)

    await handle.signal(
        PersonaManagerWorkflow.task_done,
        TaskDoneRequest(persona=persona),
    )

    return {"signaled": True, "persona": persona}


# ---------------------------------------------------------------------------
# Stub agent activities
# ---------------------------------------------------------------------------


@activity.defn
def agent_a(payload: str) -> dict:
    """Stub agent A: logs, sleeps 5s, returns result."""
    logger.info(f"Agent A processing: {payload}")
    time.sleep(5)
    result = {"input": payload, "agent_a": "done"}
    logger.info("Agent A completed")
    return result


@activity.defn
def agent_b(payload: dict) -> dict:
    """Stub agent B: logs, sleeps 5s, returns result."""
    logger.info(f"Agent B processing: {payload}")
    time.sleep(5)
    result = {**payload, "agent_b": "done"}
    logger.info("Agent B completed")
    return result


@activity.defn
def agent_c(payload: dict) -> dict:
    """Stub agent C: logs, sleeps 5s, returns result."""
    logger.info(f"Agent C processing: {payload}")
    time.sleep(5)
    result = {**payload, "agent_c": "done"}
    logger.info("Agent C completed")
    return result


@activity.defn
def agent_fail(payload) -> dict:
    """Test agent that always fails after 2s. Used to test error handling."""
    logger.info(f"Agent FAIL processing: {payload}")
    time.sleep(2)
    raise RuntimeError(f"Simulated failure processing: {payload}")


# ---------------------------------------------------------------------------
# Phase E: HITL notification activities
# ---------------------------------------------------------------------------


@activity.defn
def notify_human(input: dict) -> dict:
    """Stub: notify a human that approval is needed."""
    logger.info(f"HITL: Notifying human for approval — task={input.get('task')}, persona={input.get('persona')}")
    time.sleep(1)
    return {"notified": True, "task": input.get("task"), "persona": input.get("persona")}


@activity.defn
def notify_escalation(input: dict) -> dict:
    """Stub: notify that approval timed out and was escalated."""
    logger.info(f"HITL: ESCALATION — approval timed out for task={input.get('task')}, persona={input.get('persona')}")
    time.sleep(1)
    return {"escalated": True, "task": input.get("task"), "persona": input.get("persona")}
