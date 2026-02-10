from datetime import timedelta
from temporalio import workflow
from temporalio.common import RetryPolicy

import asyncio

with workflow.unsafe.imports_passed_through():
    from models.types import PipelineInput
    from activities.agents import agent_a, agent_b, agent_c, agent_fail, notify_human, notify_escalation

NO_RETRY = RetryPolicy(maximum_attempts=1)


@workflow.defn
class PipelineWorkflow:
    """Sequential 3-step pipeline: agent_a -> agent_b -> agent_c.

    Equivalent to DF pipeline_orchestration. Tracks progress via
    @workflow.query so monitoring can poll step-level status.
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: PipelineInput) -> dict:
        task = input.task
        persona = input.persona

        # Step 1: agent_a
        self._current_status = {
            "step": "agent_a", "status": "running",
            "persona": persona, "step_number": 1, "total_steps": 3,
        }
        result = await workflow.execute_activity(
            agent_a, task,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Step 2: agent_b
        self._current_status = {
            "step": "agent_b", "status": "running",
            "persona": persona, "step_number": 2, "total_steps": 3,
        }
        result = await workflow.execute_activity(
            agent_b, result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Step 3: agent_c
        self._current_status = {
            "step": "agent_c", "status": "running",
            "persona": persona, "step_number": 3, "total_steps": 3,
        }
        result = await workflow.execute_activity(
            agent_c, result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Done
        self._current_status = {
            "step": "done", "status": "completed",
            "persona": persona,
        }
        return result

    @workflow.query
    def get_status(self) -> dict:
        """Query current pipeline progress. Replaces DF custom_status."""
        return self._current_status


@workflow.defn
class PipelineWithFailureWorkflow:
    """Pipeline that catches errors per-step: agent_a -> agent_fail -> agent_c.

    Returns structured result with status/error/completed_steps.
    Same pattern as the DF fix — pipeline catches its own errors.
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: PipelineInput) -> dict:
        task = input.task
        persona = input.persona
        completed_steps = []

        # Step 1: agent_a
        try:
            self._current_status = {
                "step": "agent_a", "status": "running",
                "persona": persona, "step_number": 1, "total_steps": 3,
            }
            result = await workflow.execute_activity(
                agent_a, task,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=NO_RETRY,
            )
            completed_steps.append("agent_a")
        except Exception as e:
            self._current_status = {"step": "agent_a", "status": "failed", "persona": persona}
            return {"status": "failed", "failed_step": "agent_a", "error": str(e), "completed_steps": completed_steps}

        # Step 2: agent_fail (will throw)
        try:
            self._current_status = {
                "step": "agent_fail", "status": "running",
                "persona": persona, "step_number": 2, "total_steps": 3,
            }
            result = await workflow.execute_activity(
                agent_fail, result,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=NO_RETRY,
            )
            completed_steps.append("agent_fail")
        except Exception as e:
            self._current_status = {"step": "agent_fail", "status": "failed", "persona": persona}
            return {"status": "failed", "failed_step": "agent_fail", "error": str(e), "completed_steps": completed_steps}

        # Step 3: agent_c (won't reach here)
        try:
            self._current_status = {
                "step": "agent_c", "status": "running",
                "persona": persona, "step_number": 3, "total_steps": 3,
            }
            result = await workflow.execute_activity(
                agent_c, result,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=NO_RETRY,
            )
            completed_steps.append("agent_c")
        except Exception as e:
            self._current_status = {"step": "agent_c", "status": "failed", "persona": persona}
            return {"status": "failed", "failed_step": "agent_c", "error": str(e), "completed_steps": completed_steps}

        self._current_status = {"step": "done", "status": "completed", "persona": persona}
        return {"status": "completed", "result": result, "completed_steps": completed_steps}

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status


@workflow.defn
class PipelineRawFailureWorkflow:
    """Pipeline with NO error handling: agent_a -> agent_fail -> agent_c.

    Throws exception to parent. Used to test slot leak and try/finally.
    """

    def __init__(self):
        self._current_status = {}

    @workflow.run
    async def run(self, input: PipelineInput) -> dict:
        task = input.task
        persona = input.persona

        # Step 1: agent_a (succeeds)
        self._current_status = {
            "step": "agent_a", "status": "running",
            "persona": persona, "step_number": 1, "total_steps": 3,
        }
        result = await workflow.execute_activity(
            agent_a, task,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Step 2: agent_fail (throws — no catch!)
        self._current_status = {
            "step": "agent_fail", "status": "running",
            "persona": persona, "step_number": 2, "total_steps": 3,
        }
        result = await workflow.execute_activity(
            agent_fail, result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Step 3: agent_c (never reached)
        self._current_status = {
            "step": "agent_c", "status": "running",
            "persona": persona, "step_number": 3, "total_steps": 3,
        }
        result = await workflow.execute_activity(
            agent_c, result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        self._current_status = {"step": "done", "status": "completed", "persona": persona}
        return result

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status


# ---------------------------------------------------------------------------
# Phase E: HITL pipeline
# ---------------------------------------------------------------------------


@workflow.defn
class PipelineWithHITLWorkflow:
    """Pipeline that pauses for human approval between agent_a and agent_b.

    agent_a -> WAIT FOR HUMAN APPROVAL -> agent_b -> agent_c

    Uses @workflow.signal for approval and workflow.wait_condition with timeout.
    On timeout: escalation notification. On rejection: early return.
    Standard Python patterns — no special timer APIs needed.
    """

    def __init__(self):
        self._current_status = {}
        self._approval_result = None

    @workflow.signal
    async def approve(self, decision: dict) -> None:
        """Signal from human: {approved: true/false, comments: "..."}"""
        self._approval_result = decision

    @workflow.run
    async def run(self, input: PipelineInput) -> dict:
        task = input.task
        persona = input.persona

        # Step 1: agent_a
        self._current_status = {
            "step": "agent_a", "status": "running",
            "persona": persona, "step_number": 1, "total_steps": 4,
        }
        result = await workflow.execute_activity(
            agent_a, task,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Step 2: Notify human and wait for approval
        self._current_status = {
            "step": "human_approval", "status": "notifying_human",
            "persona": persona, "step_number": 2, "total_steps": 4,
        }
        await workflow.execute_activity(
            notify_human,
            {"task": task, "persona": persona, "workflow_id": workflow.info().workflow_id},
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=NO_RETRY,
        )

        self._current_status = {
            "step": "human_approval", "status": "waiting_for_human",
            "persona": persona, "step_number": 2, "total_steps": 4,
            "message": "Awaiting human approval. POST /api/approval/{workflow_id} to approve/reject.",
        }

        # Wait for approval signal with 60s timeout
        try:
            await workflow.wait_condition(
                lambda: self._approval_result is not None,
                timeout=timedelta(seconds=60),
            )
        except asyncio.TimeoutError:
            # Timeout — escalate
            self._current_status = {
                "step": "human_approval", "status": "escalating",
                "persona": persona,
            }
            await workflow.execute_activity(
                notify_escalation,
                {"task": task, "persona": persona},
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=NO_RETRY,
            )
            self._current_status = {
                "step": "human_approval", "status": "escalated",
                "persona": persona,
            }
            return {
                "status": "escalated",
                "reason": "approval_timeout",
                "task": task,
                "persona": persona,
                "completed_steps": ["agent_a"],
            }

        # Got approval signal — check decision
        approved = self._approval_result.get("approved", False)
        comments = self._approval_result.get("comments", "")

        if not approved:
            self._current_status = {
                "step": "human_approval", "status": "rejected",
                "persona": persona, "comments": comments,
            }
            return {
                "status": "rejected",
                "reason": comments or "Human rejected",
                "task": task,
                "persona": persona,
                "completed_steps": ["agent_a"],
            }

        # Approved — continue pipeline
        # Step 3: agent_b
        self._current_status = {
            "step": "agent_b", "status": "running",
            "persona": persona, "step_number": 3, "total_steps": 4,
        }
        result = await workflow.execute_activity(
            agent_b, result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        # Step 4: agent_c
        self._current_status = {
            "step": "agent_c", "status": "running",
            "persona": persona, "step_number": 4, "total_steps": 4,
        }
        result = await workflow.execute_activity(
            agent_c, result,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=NO_RETRY,
        )

        self._current_status = {
            "step": "done", "status": "completed",
            "persona": persona,
        }
        return {
            "status": "completed",
            "result": result,
            "task": task,
            "persona": persona,
            "completed_steps": ["agent_a", "human_approval", "agent_b", "agent_c"],
        }

    @workflow.query
    def get_status(self) -> dict:
        return self._current_status
