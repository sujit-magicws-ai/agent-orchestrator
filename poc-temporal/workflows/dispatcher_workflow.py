from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from models.types import (
        DispatcherInput,
        PipelineInput,
        PERSONA_NAMES,
        PERSONA_MANAGER_ID,
        TASK_QUEUE,
    )
    from workflows.pipeline_workflow import (
        PipelineWorkflow,
        PipelineWithFailureWorkflow,
        PipelineRawFailureWorkflow,
        PipelineWithHITLWorkflow,
    )
    from activities.agents import try_acquire_persona, signal_task_done

NO_RETRY = RetryPolicy(maximum_attempts=1)


@workflow.defn
class DispatcherWorkflow:
    """Fill-first routing: try_acquire each persona, start pipeline, signal task_done.

    Equivalent to DF dispatcher_orchestration.

    NOTE: ExternalWorkflowHandle only supports signal/cancel, NOT execute_update.
    So try_acquire is routed through an async activity that uses the Temporal client.
    task_done is also routed through an activity for consistency.
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: DispatcherInput) -> dict:
        task = input.task
        task_id = str(workflow.uuid4())[:8]

        # Fill-first routing: atomic try_acquire via activity
        chosen_persona = None
        for name in PERSONA_NAMES:
            response = await workflow.execute_activity(
                try_acquire_persona,
                {"workflow_id": PERSONA_MANAGER_ID, "persona": name},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            workflow.logger.info(
                f"Dispatcher [{task_id}]: {name} try_acquire={response['acquired']}"
            )
            if response["acquired"]:
                chosen_persona = name
                break

        # All full -> reject
        if chosen_persona is None:
            workflow.logger.warning(
                f"Dispatcher [{task_id}]: all personas at capacity"
            )
            self._current_status = {
                "status": "rejected",
                "reason": "all_at_capacity",
                "task": task,
            }
            return {"error": "All personas at capacity", "task": task}

        workflow.logger.info(
            f"Dispatcher [{task_id}]: routing '{task}' to {chosen_persona}"
        )

        # Start pipeline as child workflow
        pipeline_id = f"pipeline-{task_id}"
        self._current_status = {
            "status": "running_pipeline",
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "pipeline_instance_id": pipeline_id,
        }

        pipeline_input = PipelineInput(task=task, persona=chosen_persona)
        result = await workflow.execute_child_workflow(
            PipelineWorkflow.run,
            pipeline_input,
            id=pipeline_id,
            task_queue=TASK_QUEUE,
        )

        # Signal task_done via activity
        await workflow.execute_activity(
            signal_task_done,
            {"workflow_id": PERSONA_MANAGER_ID, "persona": chosen_persona},
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=NO_RETRY,
        )

        self._current_status = {
            "status": "completed",
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "pipeline_instance_id": pipeline_id,
        }

        workflow.logger.info(
            f"Dispatcher [{task_id}]: {chosen_persona} completed '{task}'"
        )

        return {
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "pipeline_instance_id": pipeline_id,
            "result": result,
        }

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status


# ---------------------------------------------------------------------------
# Phase D: Error handling variants
# ---------------------------------------------------------------------------


@workflow.defn
class DispatcherNoErrorHandlingWorkflow:
    """Dispatcher that uses PipelineRawFailure with NO error handling.

    When the pipeline throws, the exception propagates up.
    task_done is never signaled → SLOT LEAK. Same behavior as DF.
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: DispatcherInput) -> dict:
        task = input.task
        task_id = str(workflow.uuid4())[:8]

        # Fill-first routing
        chosen_persona = None
        for name in PERSONA_NAMES:
            response = await workflow.execute_activity(
                try_acquire_persona,
                {"workflow_id": PERSONA_MANAGER_ID, "persona": name},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            if response["acquired"]:
                chosen_persona = name
                break

        if chosen_persona is None:
            return {"error": "All personas at capacity", "task": task}

        pipeline_id = f"pipeline-nohandling-{task_id}"
        self._current_status = {
            "status": "running_pipeline",
            "persona": chosen_persona,
            "task": task,
            "pipeline_instance_id": pipeline_id,
        }

        # Raw pipeline — throws on failure. No try/catch here.
        # task_done never fires → slot leak!
        result = await workflow.execute_child_workflow(
            PipelineRawFailureWorkflow.run,
            PipelineInput(task=task, persona=chosen_persona),
            id=pipeline_id,
            task_queue=TASK_QUEUE,
        )

        # This line is never reached when pipeline fails
        await workflow.execute_activity(
            signal_task_done,
            {"workflow_id": PERSONA_MANAGER_ID, "persona": chosen_persona},
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=NO_RETRY,
        )

        return {"persona": chosen_persona, "task": task, "result": result}

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status


@workflow.defn
class DispatcherWithErrorHandlingWorkflow:
    """Dispatcher that uses PipelineWithFailure (pipeline catches its own errors).

    Pipeline always returns a structured result — never throws.
    task_done always fires → NO slot leak. Same pattern as DF fix.
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: DispatcherInput) -> dict:
        task = input.task
        task_id = str(workflow.uuid4())[:8]

        # Fill-first routing
        chosen_persona = None
        for name in PERSONA_NAMES:
            response = await workflow.execute_activity(
                try_acquire_persona,
                {"workflow_id": PERSONA_MANAGER_ID, "persona": name},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            if response["acquired"]:
                chosen_persona = name
                break

        if chosen_persona is None:
            return {"error": "All personas at capacity", "task": task}

        pipeline_id = f"pipeline-handled-{task_id}"
        self._current_status = {
            "status": "running_pipeline",
            "persona": chosen_persona,
            "task": task,
            "pipeline_instance_id": pipeline_id,
        }

        # Pipeline catches its own errors — always returns structured result
        result = await workflow.execute_child_workflow(
            PipelineWithFailureWorkflow.run,
            PipelineInput(task=task, persona=chosen_persona),
            id=pipeline_id,
            task_queue=TASK_QUEUE,
        )

        # Always reached — pipeline never throws
        await workflow.execute_activity(
            signal_task_done,
            {"workflow_id": PERSONA_MANAGER_ID, "persona": chosen_persona},
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=NO_RETRY,
        )

        self._current_status = {
            "status": "completed",
            "persona": chosen_persona,
            "task": task,
            "pipeline_result": result,
        }

        return {"persona": chosen_persona, "task": task, "result": result}

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status


@workflow.defn
class DispatcherWithTryFinallyWorkflow:
    """THE KEY TEST: Dispatcher with try/finally around raw pipeline.

    Uses PipelineRawFailure (which throws). Dispatcher wraps the child
    workflow call in try/except/finally. The finally block signals task_done.

    THIS WORKS IN TEMPORAL — but causes non-determinism error in Durable Functions!
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: DispatcherInput) -> dict:
        task = input.task
        task_id = str(workflow.uuid4())[:8]

        # Fill-first routing
        chosen_persona = None
        for name in PERSONA_NAMES:
            response = await workflow.execute_activity(
                try_acquire_persona,
                {"workflow_id": PERSONA_MANAGER_ID, "persona": name},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            if response["acquired"]:
                chosen_persona = name
                break

        if chosen_persona is None:
            return {"error": "All personas at capacity", "task": task}

        pipeline_id = f"pipeline-tryfinally-{task_id}"
        self._current_status = {
            "status": "running_pipeline",
            "persona": chosen_persona,
            "task": task,
            "pipeline_instance_id": pipeline_id,
        }

        # THE MONEY SHOT: try/finally around a failing child workflow
        pipeline_error = None
        pipeline_result = None
        try:
            pipeline_result = await workflow.execute_child_workflow(
                PipelineRawFailureWorkflow.run,
                PipelineInput(task=task, persona=chosen_persona),
                id=pipeline_id,
                task_queue=TASK_QUEUE,
            )
        except Exception as e:
            pipeline_error = str(e)
            workflow.logger.warning(
                f"Dispatcher [{task_id}]: pipeline failed: {pipeline_error}"
            )
        finally:
            # THIS IS THE KEY: finally block always runs, signals task_done
            # In Durable Functions, this causes a non-determinism error during replay.
            # In Temporal, it just works — standard Python semantics.
            await workflow.execute_activity(
                signal_task_done,
                {"workflow_id": PERSONA_MANAGER_ID, "persona": chosen_persona},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            workflow.logger.info(
                f"Dispatcher [{task_id}]: finally block executed, task_done signaled for {chosen_persona}"
            )

        self._current_status = {
            "status": "completed",
            "persona": chosen_persona,
            "task": task,
            "try_finally_worked": True,
            "pipeline_error": pipeline_error,
            "pipeline_result": pipeline_result,
        }

        return {
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "try_finally_worked": True,
            "pipeline_error": pipeline_error,
            "pipeline_result": pipeline_result,
        }


# ---------------------------------------------------------------------------
# Phase E: HITL dispatcher
# ---------------------------------------------------------------------------


@workflow.defn
class DispatcherWithHITLWorkflow:
    """Dispatcher that routes to PipelineWithHITL.

    Same fill-first routing as DispatcherWorkflow.
    Starts PipelineWithHITLWorkflow as child — which pauses for human approval.
    Signals task_done on completion (regardless of approve/reject/escalate).
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: DispatcherInput) -> dict:
        task = input.task
        task_id = str(workflow.uuid4())[:8]

        # Fill-first routing
        chosen_persona = None
        for name in PERSONA_NAMES:
            response = await workflow.execute_activity(
                try_acquire_persona,
                {"workflow_id": PERSONA_MANAGER_ID, "persona": name},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            if response["acquired"]:
                chosen_persona = name
                break

        if chosen_persona is None:
            self._current_status = {"status": "rejected", "reason": "all_at_capacity", "task": task}
            return {"error": "All personas at capacity", "task": task}

        pipeline_id = f"pipeline-hitl-{task_id}"
        self._current_status = {
            "status": "running_pipeline",
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "pipeline_instance_id": pipeline_id,
        }

        # Start HITL pipeline as child — it will pause for human approval
        result = await workflow.execute_child_workflow(
            PipelineWithHITLWorkflow.run,
            PipelineInput(task=task, persona=chosen_persona),
            id=pipeline_id,
            task_queue=TASK_QUEUE,
        )

        # Always signal task_done (approval, rejection, or escalation all complete)
        await workflow.execute_activity(
            signal_task_done,
            {"workflow_id": PERSONA_MANAGER_ID, "persona": chosen_persona},
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=NO_RETRY,
        )

        self._current_status = {
            "status": "completed",
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "pipeline_instance_id": pipeline_id,
            "pipeline_result": result,
        }

        return {
            "persona": chosen_persona,
            "task": task,
            "task_id": task_id,
            "pipeline_instance_id": pipeline_id,
            "result": result,
        }

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status
