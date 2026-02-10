import time
import logging
import azure.durable_functions as df

logger = logging.getLogger(__name__)

bp = df.Blueprint()


@bp.activity_trigger(input_name="payload")
def agent_a(payload):
    """Stub agent A: logs, sleeps 5s, returns result."""
    logger.info(f"Agent A processing: {payload}")
    time.sleep(5)
    result = {"input": payload, "agent_a": "done"}
    logger.info("Agent A completed")
    return result


@bp.activity_trigger(input_name="payload")
def agent_b(payload):
    """Stub agent B: logs, sleeps 5s, returns result."""
    logger.info(f"Agent B processing: {payload}")
    time.sleep(5)
    result = {**payload, "agent_b": "done"}
    logger.info("Agent B completed")
    return result


@bp.activity_trigger(input_name="payload")
def agent_c(payload):
    """Stub agent C: logs, sleeps 5s, returns result."""
    logger.info(f"Agent C processing: {payload}")
    time.sleep(5)
    result = {**payload, "agent_c": "done"}
    logger.info("Agent C completed")
    return result


@bp.activity_trigger(input_name="payload")
def agent_fail(payload):
    """Test agent that always fails after 2s. Used to test error handling."""
    logger.info(f"Agent FAIL processing: {payload}")
    time.sleep(2)
    raise RuntimeError(f"Simulated failure processing: {payload}")
