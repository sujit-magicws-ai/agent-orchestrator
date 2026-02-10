import sys
import os

# Add project root to path so imports work when run via uvicorn
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from uuid import uuid4
from contextlib import asynccontextmanager
from fastapi import FastAPI
from temporalio.client import Client
from temporalio.service import RPCError

from models.types import (
    PERSONA_MANAGER_ID,
    TASK_QUEUE,
    TaskDoneRequest,
    AllPersonaStatus,
    PipelineInput,
)
from models.types import DispatcherInput
from workflows.persona_workflow import PersonaManagerWorkflow
from workflows.pipeline_workflow import (
    PipelineWorkflow,
    PipelineWithFailureWorkflow,
    PipelineRawFailureWorkflow,
    PipelineWithHITLWorkflow,
)
from workflows.dispatcher_workflow import (
    DispatcherWorkflow,
    DispatcherNoErrorHandlingWorkflow,
    DispatcherWithErrorHandlingWorkflow,
    DispatcherWithTryFinallyWorkflow,
    DispatcherWithHITLWorkflow,
)

client: Client = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global client
    client = await Client.connect("localhost:7233")
    yield


app = FastAPI(title="Temporal PoC", lifespan=lifespan)


# --- Phase A endpoints ---


@app.get("/api/health")
async def health():
    return {"status": "healthy"}


@app.get("/api/personas")
async def get_personas():
    """Read state of all 3 personas. Equivalent to DF GET /api/personas."""
    handle = client.get_workflow_handle(PERSONA_MANAGER_ID)
    result: AllPersonaStatus = await handle.query(
        PersonaManagerWorkflow.get_all_status
    )
    return [
        {
            "persona": p.persona,
            "queue_depth": p.queue_depth,
            "total_processed": p.total_processed,
        }
        for p in result.personas
    ]


@app.post("/api/entity/{name}/signal/{operation}")
async def signal_entity(name: str, operation: str):
    """Test helper: directly signal a persona.
    Equivalent to DF POST /api/entity/{name}/signal/{operation}.
    """
    handle = client.get_workflow_handle(PERSONA_MANAGER_ID)

    if operation == "handle_task":
        await handle.signal(PersonaManagerWorkflow.handle_task, name)
    elif operation == "task_done":
        await handle.signal(
            PersonaManagerWorkflow.task_done,
            TaskDoneRequest(persona=name),
        )
    else:
        return {"signaled": False, "entity": name, "operation": operation, "error": "unknown operation"}

    return {"signaled": True, "entity": name, "operation": operation}


# --- Phase B endpoints ---


@app.post("/api/run-pipeline", status_code=202)
async def run_pipeline(body: dict):
    """Start pipeline directly (no dispatcher).
    Equivalent to DF POST /api/run-pipeline.
    """
    task = body.get("task", "unnamed-task")
    persona = body.get("persona", "TestPersona")

    input_data = PipelineInput(task=task, persona=persona)
    handle = await client.start_workflow(
        PipelineWorkflow.run,
        input_data,
        id=f"pipeline-{uuid4().hex[:8]}",
        task_queue=TASK_QUEUE,
    )

    return {"id": handle.id, "task": task, "persona": persona}


@app.get("/api/status/{instance_id}")
async def get_status(instance_id: str):
    """Check workflow status. Equivalent to DF GET /api/status/{instance_id}."""
    handle = client.get_workflow_handle(instance_id)

    try:
        desc = await handle.describe()
    except RPCError:
        return {"error": f"Instance '{instance_id}' not found"}

    result = {
        "instance_id": instance_id,
        "name": desc.workflow_type,
        "runtime_status": desc.status.name,
        "custom_status": None,
        "output": None,
        "created_time": str(desc.start_time) if desc.start_time else None,
    }

    # Try to get custom_status via query (only works while running)
    if desc.status.name == "RUNNING":
        # Try DispatcherWorkflow query first, then PipelineWorkflow
        for query_fn in [
            DispatcherWorkflow.get_status,
            PipelineWorkflow.get_status,
            PipelineWithFailureWorkflow.get_status,
            PipelineRawFailureWorkflow.get_status,
            PipelineWithHITLWorkflow.get_status,
        ]:
            try:
                result["custom_status"] = await handle.query(query_fn)
                break
            except Exception:
                continue

    # If completed, get the result
    if desc.status.name == "COMPLETED":
        try:
            result["output"] = await handle.result()
        except Exception:
            pass

    # If failed, capture the error
    if desc.status.name == "FAILED":
        try:
            await handle.result()
        except Exception as e:
            result["error"] = str(e)

    return result


@app.get("/api/pipeline-status/{instance_id}")
async def get_pipeline_status(instance_id: str):
    """Alias for /status. Named distinctly for pipeline sub-orchestration queries."""
    return await get_status(instance_id)


# --- Phase C endpoints ---


@app.post("/api/submit", status_code=202)
async def submit_task(body: dict):
    """Start dispatcher orchestration — full end-to-end flow.
    Equivalent to DF POST /api/submit.
    """
    task = body.get("task", "unnamed-task")

    input_data = DispatcherInput(task=task)
    handle = await client.start_workflow(
        DispatcherWorkflow.run,
        input_data,
        id=f"dispatcher-{uuid4().hex[:8]}",
        task_queue=TASK_QUEUE,
    )

    return {"id": handle.id, "task": task}


# --- Phase D endpoints ---


@app.post("/api/submit-failure-no-handling", status_code=202)
async def submit_failure_no_handling(body: dict):
    """D1: Pipeline throws, no error handling → SLOT LEAK."""
    task = body.get("task", "unnamed-task")

    input_data = DispatcherInput(task=task)
    handle = await client.start_workflow(
        DispatcherNoErrorHandlingWorkflow.run,
        input_data,
        id=f"dispatcher-nohandling-{uuid4().hex[:8]}",
        task_queue=TASK_QUEUE,
    )

    return {"id": handle.id, "task": task, "test": "D1-no-handling"}


@app.post("/api/submit-failure-with-handling", status_code=202)
async def submit_failure_with_handling(body: dict):
    """D2: Pipeline catches own errors → no slot leak."""
    task = body.get("task", "unnamed-task")

    input_data = DispatcherInput(task=task)
    handle = await client.start_workflow(
        DispatcherWithErrorHandlingWorkflow.run,
        input_data,
        id=f"dispatcher-handled-{uuid4().hex[:8]}",
        task_queue=TASK_QUEUE,
    )

    return {"id": handle.id, "task": task, "test": "D2-with-handling"}


@app.post("/api/submit-try-finally", status_code=202)
async def submit_try_finally(body: dict):
    """D3: THE KEY TEST — try/finally in dispatcher. Works in Temporal, broken in DF."""
    task = body.get("task", "unnamed-task")

    input_data = DispatcherInput(task=task)
    handle = await client.start_workflow(
        DispatcherWithTryFinallyWorkflow.run,
        input_data,
        id=f"dispatcher-tryfinally-{uuid4().hex[:8]}",
        task_queue=TASK_QUEUE,
    )

    return {"id": handle.id, "task": task, "test": "D3-try-finally"}


# --- Phase E endpoints ---


@app.post("/api/submit-hitl", status_code=202)
async def submit_hitl(body: dict):
    """E: Start HITL dispatcher — pipeline pauses for human approval."""
    task = body.get("task", "unnamed-task")

    input_data = DispatcherInput(task=task)
    handle = await client.start_workflow(
        DispatcherWithHITLWorkflow.run,
        input_data,
        id=f"dispatcher-hitl-{uuid4().hex[:8]}",
        task_queue=TASK_QUEUE,
    )

    return {"id": handle.id, "task": task, "test": "E-hitl"}


@app.post("/api/approval/{workflow_id}")
async def send_approval(workflow_id: str, body: dict):
    """Send approval/rejection signal to a HITL pipeline workflow.

    Body: {"approved": true/false, "comments": "optional reason"}
    """
    handle = client.get_workflow_handle(workflow_id)

    decision = {
        "approved": body.get("approved", False),
        "comments": body.get("comments", ""),
    }

    await handle.signal(PipelineWithHITLWorkflow.approve, decision)

    return {"signaled": True, "workflow_id": workflow_id, "decision": decision}


@app.get("/api/pending-approvals")
async def pending_approvals():
    """List workflows currently waiting for human approval."""
    from temporalio.client import WorkflowExecutionStatus

    pending = []
    async for wf in client.list_workflows(
        query="WorkflowType = 'PipelineWithHITLWorkflow' AND ExecutionStatus = 'Running'"
    ):
        handle = client.get_workflow_handle(wf.id)
        try:
            status = await handle.query(PipelineWithHITLWorkflow.get_status)
            if status.get("status") == "waiting_for_human":
                pending.append({
                    "workflow_id": wf.id,
                    "status": status,
                })
        except Exception:
            continue

    return {"pending": pending, "count": len(pending)}
