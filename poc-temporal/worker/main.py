import asyncio
import logging
import sys
import os

# Add project root to path so imports work when run as `python -m worker.main`
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import concurrent.futures

from temporalio.client import Client
from temporalio.worker import Worker

from models.types import TASK_QUEUE, PERSONA_MANAGER_ID
from workflows.persona_workflow import PersonaManagerWorkflow
from workflows.pipeline_workflow import PipelineWorkflow, PipelineWithFailureWorkflow, PipelineRawFailureWorkflow, PipelineWithHITLWorkflow
from workflows.dispatcher_workflow import (
    DispatcherWorkflow,
    DispatcherNoErrorHandlingWorkflow,
    DispatcherWithErrorHandlingWorkflow,
    DispatcherWithTryFinallyWorkflow,
    DispatcherWithHITLWorkflow,
)
from activities.agents import agent_a, agent_b, agent_c, agent_fail, try_acquire_persona, signal_task_done, notify_human, notify_escalation

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


async def main():
    client = await Client.connect("localhost:7233")
    logger.info("Connected to Temporal server at localhost:7233")

    # Ensure the PersonaManager workflow is running (start if not already)
    try:
        await client.start_workflow(
            PersonaManagerWorkflow.run,
            id=PERSONA_MANAGER_ID,
            task_queue=TASK_QUEUE,
        )
        logger.info("Started PersonaManager workflow (id=%s)", PERSONA_MANAGER_ID)
    except Exception as e:
        if "already started" in str(e).lower() or "already running" in str(e).lower():
            logger.info("PersonaManager workflow already running (id=%s)", PERSONA_MANAGER_ID)
        else:
            raise

    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[
            PersonaManagerWorkflow,
            PipelineWorkflow,
            PipelineWithFailureWorkflow,
            PipelineRawFailureWorkflow,
            DispatcherWorkflow,
            DispatcherNoErrorHandlingWorkflow,
            DispatcherWithErrorHandlingWorkflow,
            DispatcherWithTryFinallyWorkflow,
            DispatcherWithHITLWorkflow,
            PipelineWithHITLWorkflow,
        ],
        activities=[agent_a, agent_b, agent_c, agent_fail, try_acquire_persona, signal_task_done, notify_human, notify_escalation],
        activity_executor=concurrent.futures.ThreadPoolExecutor(max_workers=10),
    )

    logger.info("Worker listening on task queue: %s", TASK_QUEUE)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
