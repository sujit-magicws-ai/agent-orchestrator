import logging
import azure.durable_functions as df

logger = logging.getLogger(__name__)

bp = df.Blueprint()

PERSONA_NAMES = ["Alice", "Bob", "Carol"]
MAX_QUEUE_DEPTH = 2


@bp.entity_trigger(context_name="context")
def persona_entity(context: df.DurableEntityContext):
    """Persona entity: tracks queue depth counter.

    Operations:
        handle_task  - Increment queue_depth.
        task_done    - Decrement queue_depth (min 0), increment total_processed.
        get_queue_depth - Return current queue_depth.
        get_status   - Return full state dict.
    """
    current_state = context.get_state(lambda: {
        "persona": context.entity_key,
        "queue_depth": 0,
        "total_processed": 0,
    })

    operation = context.operation_name

    if operation == "handle_task":
        current_state["queue_depth"] += 1
        logger.info(
            f"Persona {context.entity_key}: handle_task, "
            f"queue_depth={current_state['queue_depth']}"
        )

    elif operation == "task_done":
        current_state["queue_depth"] = max(0, current_state["queue_depth"] - 1)
        current_state["total_processed"] += 1
        logger.info(
            f"Persona {context.entity_key}: task_done, "
            f"queue_depth={current_state['queue_depth']}, "
            f"total_processed={current_state['total_processed']}"
        )

    elif operation == "try_acquire":
        if current_state["queue_depth"] < MAX_QUEUE_DEPTH:
            current_state["queue_depth"] += 1
            logger.info(
                f"Persona {context.entity_key}: try_acquire ACCEPTED, "
                f"queue_depth={current_state['queue_depth']}"
            )
            context.set_result(True)
        else:
            logger.info(
                f"Persona {context.entity_key}: try_acquire REJECTED (full), "
                f"queue_depth={current_state['queue_depth']}"
            )
            context.set_result(False)

    elif operation == "get_queue_depth":
        context.set_result(current_state["queue_depth"])

    elif operation == "get_status":
        context.set_result(current_state)

    else:
        logger.warning(
            f"Persona {context.entity_key}: unknown operation '{operation}'"
        )

    context.set_state(current_state)
