import logging
from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from models.types import (
        PersonaState,
        TryAcquireRequest,
        TryAcquireResponse,
        TaskDoneRequest,
        AllPersonaStatus,
        MAX_QUEUE_DEPTH,
        PERSONA_NAMES,
    )

logger = logging.getLogger(__name__)


@workflow.defn
class PersonaManagerWorkflow:
    """Long-running workflow managing all persona states.

    Temporal equivalent of 3 Durable Entities (Alice, Bob, Carol).
    All state is in-memory but durable — every mutation is recorded in
    event history and replayed on crash/restart.

    - @workflow.update for try_acquire (atomic request-response)
    - @workflow.signal for handle_task / task_done (fire-and-forget)
    - @workflow.query for get_all_status / get_queue_depth (instant read)
    """

    def __init__(self):
        self._personas: dict[str, PersonaState] = {
            name: PersonaState(persona=name) for name in PERSONA_NAMES
        }

    @workflow.run
    async def run(self) -> None:
        # Run forever — process signals, updates, and queries
        await workflow.wait_condition(lambda: False)

    # --- Atomic try_acquire (replaces DF call_entity("try_acquire")) ---

    @workflow.update
    async def try_acquire(self, req: TryAcquireRequest) -> TryAcquireResponse:
        """Atomic check-and-increment. Returns acquired=True if slot available.

        Single-threaded workflow guarantees atomicity — no race conditions.
        """
        persona = self._personas.get(req.persona)
        if persona is None:
            return TryAcquireResponse(acquired=False, persona=req.persona, queue_depth=-1)

        if persona.queue_depth < MAX_QUEUE_DEPTH:
            persona.queue_depth += 1
            workflow.logger.info(
                f"PersonaManager: {req.persona} try_acquire ACCEPTED, "
                f"queue_depth={persona.queue_depth}"
            )
            return TryAcquireResponse(
                acquired=True, persona=req.persona, queue_depth=persona.queue_depth
            )

        workflow.logger.info(
            f"PersonaManager: {req.persona} try_acquire REJECTED (full), "
            f"queue_depth={persona.queue_depth}"
        )
        return TryAcquireResponse(
            acquired=False, persona=req.persona, queue_depth=persona.queue_depth
        )

    # --- Fire-and-forget signals ---

    @workflow.signal
    async def handle_task(self, persona_name: str) -> None:
        """Increment queue_depth. For direct testing (Phase A)."""
        if persona_name in self._personas:
            self._personas[persona_name].queue_depth += 1
            workflow.logger.info(
                f"PersonaManager: {persona_name} handle_task, "
                f"queue_depth={self._personas[persona_name].queue_depth}"
            )

    @workflow.signal
    async def task_done(self, req: TaskDoneRequest) -> None:
        """Decrement queue_depth (min 0), increment total_processed."""
        persona = self._personas.get(req.persona)
        if persona:
            persona.queue_depth = max(0, persona.queue_depth - 1)
            persona.total_processed += 1
            workflow.logger.info(
                f"PersonaManager: {req.persona} task_done, "
                f"queue_depth={persona.queue_depth}, "
                f"total_processed={persona.total_processed}"
            )

    # --- Read-only queries ---

    @workflow.query
    def get_all_status(self) -> AllPersonaStatus:
        """Return state of all personas. Zero-cost instant read."""
        return AllPersonaStatus(personas=list(self._personas.values()))

    @workflow.query
    def get_queue_depth(self, persona_name: str) -> int:
        """Return queue_depth for a single persona."""
        persona = self._personas.get(persona_name)
        return persona.queue_depth if persona else 0
