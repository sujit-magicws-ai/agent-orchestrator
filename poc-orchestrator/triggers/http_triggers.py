import json
import logging
import azure.functions as func
import azure.durable_functions as df

logger = logging.getLogger(__name__)

bp = df.Blueprint()

PERSONA_NAMES = ["Alice", "Bob", "Carol"]


# --- Phase A endpoints ---


@bp.route(route="health", methods=["GET"])
async def health_check(req: func.HttpRequest) -> func.HttpResponse:
    return func.HttpResponse(
        json.dumps({"status": "healthy"}),
        status_code=200,
        mimetype="application/json",
    )


@bp.route(route="personas", methods=["GET"])
@bp.durable_client_input(client_name="client")
async def get_personas(req: func.HttpRequest, client) -> func.HttpResponse:
    """Read state of all 3 persona entities."""
    results = []
    for name in PERSONA_NAMES:
        entity_id = df.EntityId("persona_entity", name)
        state = await client.read_entity_state(entity_id)
        if state.entity_exists:
            results.append(state.entity_state)
        else:
            results.append({
                "persona": name,
                "queue_depth": 0,
                "total_processed": 0,
                "exists": False,
            })
    return func.HttpResponse(
        json.dumps(results, indent=2),
        status_code=200,
        mimetype="application/json",
    )


@bp.route(route="entity/{name}/signal/{operation}", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def signal_entity(req: func.HttpRequest, client) -> func.HttpResponse:
    """Test helper: directly signal a persona entity by name and operation."""
    name = req.route_params.get("name")
    operation = req.route_params.get("operation")

    entity_id = df.EntityId("persona_entity", name)
    await client.signal_entity(entity_id, operation)

    logger.info(f"Signaled entity '{name}' with operation '{operation}'")

    return func.HttpResponse(
        json.dumps({
            "signaled": True,
            "entity": name,
            "operation": operation,
        }),
        status_code=200,
        mimetype="application/json",
    )


# --- Phase B endpoints ---


@bp.route(route="run-pipeline", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def run_pipeline(req: func.HttpRequest, client) -> func.HttpResponse:
    """Start the pipeline sub-orchestration directly (bypasses dispatcher).

    Body: {"task": "Invoice #101", "persona": "TestPersona"}
    """
    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body"}),
            status_code=400,
            mimetype="application/json",
        )

    task = body.get("task", "unnamed-task")
    persona = body.get("persona", "TestPersona")

    pipeline_input = {"task": task, "persona": persona}
    instance_id = await client.start_new(
        "pipeline_orchestration",
        client_input=pipeline_input,
    )

    logger.info(f"Started pipeline_orchestration: {instance_id}")

    return func.HttpResponse(
        json.dumps({"id": instance_id, "task": task, "persona": persona}),
        status_code=202,
        mimetype="application/json",
    )


@bp.route(route="status/{instance_id}", methods=["GET"])
@bp.durable_client_input(client_name="client")
async def get_status(req: func.HttpRequest, client) -> func.HttpResponse:
    """Check orchestration status by instance ID."""
    instance_id = req.route_params.get("instance_id")
    status = await client.get_status(instance_id)

    if status is None or status.instance_id is None:
        return func.HttpResponse(
            json.dumps({"error": f"Instance '{instance_id}' not found"}),
            status_code=404,
            mimetype="application/json",
        )

    result = {
        "instance_id": status.instance_id,
        "name": status.name,
        "runtime_status": str(status.runtime_status),
        "custom_status": status.custom_status,
        "output": status.output,
        "created_time": str(status.created_time) if status.created_time else None,
        "last_updated_time": str(status.last_updated_time) if status.last_updated_time else None,
    }

    return func.HttpResponse(
        json.dumps(result, indent=2, default=str),
        status_code=200,
        mimetype="application/json",
    )


# --- Phase C endpoints ---


@bp.route(route="submit", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def submit_task(req: func.HttpRequest, client) -> func.HttpResponse:
    """Start dispatcher orchestration — full end-to-end flow.

    Body: {"task": "Invoice #101"}
    Returns: 202 with dispatcher instance ID.
    """
    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body"}),
            status_code=400,
            mimetype="application/json",
        )

    task = body.get("task", "unnamed-task")

    instance_id = await client.start_new(
        "dispatcher_orchestration",
        client_input={"task": task},
    )

    logger.info(f"Started dispatcher_orchestration: {instance_id}")

    return func.HttpResponse(
        json.dumps({"id": instance_id, "task": task}),
        status_code=202,
        mimetype="application/json",
    )


# --- Phase D endpoints ---


@bp.route(route="submit-bug-test", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def submit_bug_test(req: func.HttpRequest, client) -> func.HttpResponse:
    """Start dispatcher that uses pipeline_with_signal (bug #497 test).

    Expected: pipeline hangs after activities complete. Dispatcher stays Running forever.
    Body: {"task": "Bug test #1"}
    """
    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body"}),
            status_code=400,
            mimetype="application/json",
        )

    task = body.get("task", "unnamed-task")

    instance_id = await client.start_new(
        "dispatcher_bug_test",
        client_input={"task": task},
    )

    logger.info(f"Started dispatcher_bug_test: {instance_id}")

    return func.HttpResponse(
        json.dumps({"id": instance_id, "task": task, "variant": "signal_entity (bug #497)"}),
        status_code=202,
        mimetype="application/json",
    )


@bp.route(route="submit-workaround-test", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def submit_workaround_test(req: func.HttpRequest, client) -> func.HttpResponse:
    """Start dispatcher that uses pipeline_with_call_entity (workaround test).

    Expected: completes normally, queue_depth decrements.
    Body: {"task": "Workaround test #1"}
    """
    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body"}),
            status_code=400,
            mimetype="application/json",
        )

    task = body.get("task", "unnamed-task")

    instance_id = await client.start_new(
        "dispatcher_workaround_test",
        client_input={"task": task},
    )

    logger.info(f"Started dispatcher_workaround_test: {instance_id}")

    return func.HttpResponse(
        json.dumps({"id": instance_id, "task": task, "variant": "call_entity (workaround)"}),
        status_code=202,
        mimetype="application/json",
    )


@bp.route(route="submit-failure-no-handling", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def submit_failure_no_handling(req: func.HttpRequest, client) -> func.HttpResponse:
    """Dispatcher WITHOUT try/finally + failing pipeline. Proves slot leak."""
    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body"}),
            status_code=400,
            mimetype="application/json",
        )

    task = body.get("task", "unnamed-task")
    instance_id = await client.start_new(
        "dispatcher_no_error_handling",
        client_input={"task": task},
    )

    return func.HttpResponse(
        json.dumps({"id": instance_id, "task": task, "variant": "no error handling"}),
        status_code=202,
        mimetype="application/json",
    )


@bp.route(route="submit-failure-with-handling", methods=["POST"])
@bp.durable_client_input(client_name="client")
async def submit_failure_with_handling(req: func.HttpRequest, client) -> func.HttpResponse:
    """Dispatcher WITH try/finally + failing pipeline. Proves slot is released."""
    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body"}),
            status_code=400,
            mimetype="application/json",
        )

    task = body.get("task", "unnamed-task")
    instance_id = await client.start_new(
        "dispatcher_with_error_handling",
        client_input={"task": task},
    )

    return func.HttpResponse(
        json.dumps({"id": instance_id, "task": task, "variant": "with error handling"}),
        status_code=202,
        mimetype="application/json",
    )


@bp.route(route="pipeline-status/{instance_id}", methods=["GET"])
@bp.durable_client_input(client_name="client")
async def get_pipeline_status(req: func.HttpRequest, client) -> func.HttpResponse:
    """Check pipeline sub-orchestration status — identical to /status but named
    distinctly so it's clear you're querying the child pipeline, not the parent dispatcher.
    """
    instance_id = req.route_params.get("instance_id")
    status = await client.get_status(instance_id)

    if status is None or status.instance_id is None:
        return func.HttpResponse(
            json.dumps({"error": f"Instance '{instance_id}' not found"}),
            status_code=404,
            mimetype="application/json",
        )

    result = {
        "instance_id": status.instance_id,
        "name": status.name,
        "runtime_status": str(status.runtime_status),
        "custom_status": status.custom_status,
        "output": status.output,
        "created_time": str(status.created_time) if status.created_time else None,
        "last_updated_time": str(status.last_updated_time) if status.last_updated_time else None,
    }

    return func.HttpResponse(
        json.dumps(result, indent=2, default=str),
        status_code=200,
        mimetype="application/json",
    )
