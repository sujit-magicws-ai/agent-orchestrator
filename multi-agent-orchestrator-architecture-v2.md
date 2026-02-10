# Multi-Agent Orchestrator — Architecture Document (V2)

> **V2 Changes from V1:** This revision incorporates three confirmed Python Durable Functions SDK limitations (as of SDK v1.5.0, Feb 2026) that reshape the internal wiring of Layers 1-3. It also adopts a phased storage strategy — Azure Table Storage first, Netherite later — with an abstraction guarantee ensuring the swap requires zero code changes. A monitoring UI layer (Plain HTML + Vanilla JS) has been added. All external behavior, the persona/cloning model, YAML-driven pipelines, and fault tolerance remain unchanged.

## Project Overview

Build a multi-agent AI orchestrator on Azure using **Durable Functions** with a **pluggable storage backend** (Azure Table Storage initially, Netherite in a later phase). The orchestrator runs a **configuration-driven** sequential pipeline that can mix AI agents, normal processes (email polling, API calls, DB operations, etc.), and human-in-the-loop (HITL) steps. It can spawn named clones (personas) under load and is fully fault-tolerant. Pipelines are defined in YAML — new pipelines can be created without writing orchestration code.

---

## Technology Stack

| Component | Technology |
|-----------|-----------|
| Runtime | Azure Functions (Python, v2 programming model) |
| Orchestration framework | Azure Durable Functions (SDK >= 1.2.9) |
| Storage backend (Phase 1) | Azure Table Storage (default provider) |
| Storage backend (Future) | Netherite (Azure Event Hubs + FASTER) |
| Pipeline configuration | YAML (pipeline_config.yaml) |
| Monitoring — backend | Azure Application Insights |
| Monitoring — UI | Plain HTML + Vanilla JS (served from Function App) |
| Language | Python |
| Local development | Azurite (Azure Storage emulator) |
| Infrastructure (Phase 1) | Azure Storage Account |
| Infrastructure (Netherite phase) | Azure Event Hubs (Standard tier) + Azure Storage Account |

---

## Python Durable Functions SDK Limitations

Three confirmed limitations in the Python Durable Functions SDK (v1.5.0, February 2026) affect the internal architecture. These are documented here because they change how Layers 1-3 are wired. **They do not affect external behavior, the persona model, YAML pipelines, fault tolerance, or scaling.**

### Limitation 1: Entities Cannot Start Sub-Orchestrations

**Status:** By design (cross-language constraint). Not expected to change.

**Impact:** The V1 architecture described the persona entity's `handle_task` operation as directly starting a pipeline sub-orchestration. This is not supported. Durable Entity critical sections cannot create sub-orchestrations in any language.

**Resolution:** The **dispatcher orchestration** (not the entity) starts the pipeline sub-orchestration and owns the full task lifecycle. The persona entity becomes a pure state counter — it tracks `queue_depth` and `total_processed` but does not launch any orchestrations.

**Revised task flow (V2):**

```
1. Dispatcher orchestration reads persona queue depths via call_entity(id, "get_queue_depth")
2. Dispatcher orchestration signals chosen persona via signal_entity(id, "handle_task") → increments counter
3. Dispatcher orchestration calls call_sub_orchestrator("pipeline_orchestration", ...) directly
4. Pipeline sub-orchestration runs all steps to completion
5. Dispatcher orchestration signals persona via signal_entity(id, "task_done") → decrements counter
6. Dispatcher orchestration returns final result
```

**What changes vs V1:**

| Aspect | V1 (Original) | V2 (Revised) |
|--------|---------------|--------------|
| Who starts the pipeline | Persona entity | Dispatcher orchestration |
| Persona entity role | Autonomous actor (receives + launches) | Passive counter (tracks depth only) |
| Dispatcher lifetime | Milliseconds (fire and forget) | Full pipeline duration (waits for completion) |
| Persona autonomy | Entity independently manages its work | Dispatcher coordinates everything |

**What does NOT change:** Load balancing, auto-scaling, persona creation, YAML pipelines, fault tolerance, external API behavior.

### Limitation 2: No Entity-to-Entity Signals in Python

**Status:** Python-specific limitation. C# and JavaScript support this. No timeline for Python support.

**Impact:** Minimal for this architecture. The V1 spec does not describe persona-to-persona communication. All coordination routes through the dispatcher orchestration.

**Resolution:** No architectural change needed. Documented as a constraint for future designs — if a "supervisor persona" pattern is ever needed, an orchestrator must mediate.

### Limitation 3: `signal_entity` Bug in Sub-Orchestrators

**Status:** Open bug. [GitHub Issue #497](https://github.com/Azure/azure-functions-durable-python/issues/497). Priority P2. No fix scheduled as of February 2026.

**Impact:** If the pipeline sub-orchestration calls `context.signal_entity()` (e.g., to signal `task_done` at the end), the sub-orchestration **hangs indefinitely**. `StopIteration` is never raised. The task never completes. The persona's `queue_depth` never decrements. The persona fills up and becomes permanently unavailable.

**Without workaround: Catastrophic.** With 8 personas at `max_queue_depth` of 10, the entire system would halt after 80 tasks.

**Resolution:** All entity signals (`handle_task`, `task_done`) happen in the **parent dispatcher orchestration**, never in the pipeline sub-orchestration. The pipeline sub-orchestration interacts only with activities — no entity signals. Alternatively, `call_entity` (request-response) can be used inside sub-orchestrators without triggering the bug.

### Impact Summary on Persona/Cloning Model

| Goal | Affected? | Details |
|------|-----------|---------|
| Named persona load balancing | **No** | Dispatcher reads depths and routes — identical behavior |
| Auto-scaling from 1 to 8 personas | **No** | New personas auto-create on first signal — identical |
| YAML-driven pipeline execution | **No** | Pipeline orchestration is unchanged |
| Fault tolerance via replay | **No** | Durable Functions replay works identically |
| HITL with timeout/escalation | **No** | External event pattern is unchanged |
| Routing consistency | **Minor race condition** | Two concurrent dispatchers may read same depth, causing slight over-assignment. Self-corrects as tasks complete. Not impactful with 8 personas and depth of 10 |
| Persona as autonomous actor | **Yes — weakened** | Persona is now a counter, not an independent worker. Intelligence moves to dispatcher. External behavior unchanged |

---

## Storage Backend Strategy

### Phase 1: Azure Table Storage (Default Provider)

The default Azure Storage provider uses Azure Tables and Queues for orchestration state, history, and work items. This is the simplest deployment — requires only an Azure Storage Account (or Azurite for local development).

**Phase 1 Configuration (host.json):**

```json
{
  "version": "2.0",
  "logging": {
    "logLevel": {
      "DurableTask.AzureStorage": "Warning",
      "DurableTask.Core": "Warning"
    }
  },
  "extensions": {
    "durableTask": {
      "storageProvider": {
        "connectionStringName": "AzureWebJobsStorage"
      }
    },
    "http": {
      "routePrefix": "api"
    }
  },
  "extensionBundle": {
    "id": "Microsoft.Azure.Functions.ExtensionBundle",
    "version": "[4.*, 5.0.0)"
  }
}
```

**Key:** No `"type"` field in `storageProvider`. This defaults to Azure Storage. The `connectionStringName` explicitly references `AzureWebJobsStorage` — the same key Netherite uses for snapshots, so no rename is needed later.

### Future Phase: Netherite

Netherite replaces the default Azure Table Storage backend for Durable Functions. It reduces checkpoint latency from ~200-500ms to ~10-50ms per checkpoint by using Azure Event Hubs for event sourcing and the FASTER engine for local state management.

**Netherite Configuration (host.json — future):**

```json
{
  "version": "2.0",
  "extensions": {
    "durableTask": {
      "storageProvider": {
        "type": "Netherite",
        "eventHubsConnection": "EventHubsConnection",
        "storageConnection": "AzureWebJobsStorage",
        "partitionCount": 12
      }
    }
  }
}
```

**Required additional Azure resources for Netherite:**
1. Azure Event Hubs Namespace — Standard tier minimum
2. `EventHubsConnection` added to app settings / `local.settings.json`

**Partition Count:**
- Start with 12 partitions
- This is the maximum parallelism for orchestrations
- Cannot be changed after creation — choose carefully
- For higher throughput, increase to 32

### Zero-Code-Change Abstraction Guarantee

The swap from Table Storage to Netherite must require **only configuration changes** — no code modifications.

| Concern | Phase 1 (Table Storage) | Netherite Migration |
|---------|------------------------|---------------------|
| `host.json` `durableTask` section | Omit `storageProvider.type` (defaults to Azure Storage) | Add `"type": "Netherite"`, `eventHubsConnection`, `partitionCount` |
| `local.settings.json` | `"AzureWebJobsStorage": "UseDevelopmentStorage=true"` | Add `"EventHubsConnection": "<connection_string>"` |
| Application code | **Zero** direct Azure Storage SDK imports. All state via Durable Functions SDK | **No code changes** |
| Monitoring queries | `DurableOrchestrationClient.get_status()`, `read_entity_state()` — provider-agnostic | Same APIs, no changes |
| Performance | Checkpoint latency ~200-500ms | Checkpoint latency ~10-50ms |

**Golden rule enforced across all phases:** No file in `agents/`, `processes/`, `activities/`, `orchestrations/`, `entities/`, or `shared/` may import any Azure Storage SDK directly (`azure.data.tables`, `azure.storage.queue`, `azure.storage.blob`). All durable state flows through `DurableOrchestrationContext`, `DurableEntityContext`, or `DurableOrchestrationClient` abstractions only.

---

## Architecture Components

There are four layers plus a monitoring UI. Each is described below with its responsibility and how it connects to the others.

### Layer 1: Dispatcher (Entry Point)

- **Type:** Durable Function — Orchestrator function, triggered by HTTP or Azure Service Bus
- **Responsibility:** Receives incoming tasks, checks load across all persona entities, routes the task to the least-loaded persona, starts the pipeline sub-orchestration, and signals the persona when the pipeline completes (V2: dispatcher owns the full task lifecycle)
- **Input:** Task payload must include a `pipeline_name` field that matches a pipeline defined in `pipeline_config.yaml`
- **Persona list:** Maintain an ordered list of persona names: `["Alice", "Bob", "Carol", "Diana", "Eve", "Frank", "Grace", "Hank"]`
- **Routing logic:**
  1. Generate a replay-safe `task_id` via `context.new_uuid()` (NOT `uuid.uuid4()` — must be deterministic on replay)
  2. Validate that `pipeline_name` exists in the pipeline configuration
  3. Read `max_queue_depth` from the pipeline configuration (each pipeline can define its own threshold)
  4. For each persona in the list, read its queue depth via `call_entity(entity_id, "get_queue_depth")`
  5. Find the persona with lowest `queue_depth` that is under `max_queue_depth`. Early-break if `depth == 0`
  6. If found, signal that entity with `signal_entity(entity_id, "handle_task", {"task_id": task_id})` to increment its counter
  7. Start pipeline sub-orchestration via `call_sub_orchestrator("pipeline_orchestration", instance_id=f"pipeline-{task_id}")` and **wait for completion** (V2 change)
  8. On completion, signal persona with `signal_entity(entity_id, "task_done")` to decrement counter (V2: done in dispatcher, not in pipeline)
  9. If all existing personas are at capacity, return error response
- **Configuration constants:**
  - `PERSONA_NAMES = ["Alice", "Bob", "Carol", "Diana", "Eve", "Frank", "Grace", "Hank"]`

**V2 Note — Routing Race Condition:** Two concurrent dispatcher instances may read the same persona's queue depth simultaneously and both route to the same persona, briefly exceeding `max_queue_depth`. This is eventually consistent — the system self-corrects as tasks complete. With 8 personas and a depth of 10, this is not impactful in practice. The V1 design had the same race window (between entity reading and entity incrementing), just narrower.

### Layer 2: Persona Entity (Durable Entity)

- **Type:** Durable Entity
- **Responsibility:** Represents a named orchestrator clone. Tracks its own workload via `queue_depth` and `total_processed` counters. (V2: entity is a pure state counter — it does NOT start sub-orchestrations)
- **Entity ID:** The persona name string (e.g., `"Alice"`)
- **State schema:**
  ```json
  {
    "persona": "Alice",
    "queue_depth": 0,
    "total_processed": 0
  }
  ```
- **Operations:**
  - `handle_task(payload)` — Increment `queue_depth`. (V2: does NOT start a sub-orchestration — that is done by the dispatcher)
  - `task_done()` — Decrement `queue_depth` (with `max(0, ...)` guard to prevent negative values), increment `total_processed`
  - `get_queue_depth()` — Return current `queue_depth`
  - `get_status()` — Return full state
- **Key behavior:** The entity is a receptionist — it receives counter updates and reports its load. Each operation completes in milliseconds. The dispatcher orchestration is the actual task lifecycle owner.
- **Auto-creation:** Durable Entities are virtual actors. You do not explicitly create them. Sending a signal to entity ID `"Bob"` for the first time causes Azure to create it automatically with default state.

### Layer 3: Pipeline Orchestration (Sub-Orchestration)

- **Type:** Durable Function — Sub-orchestration, started by the dispatcher orchestration (V2: started by dispatcher, not by persona entity)
- **Responsibility:** Runs a configuration-driven sequential pipeline for a single task. The pipeline is NOT hardcoded — it reads steps from `pipeline_config.yaml` and executes them in order.
- **Input:** `{"task": <task_payload>, "persona": <persona_name>, "pipeline_name": <pipeline_name>, "task_id": <uuid_string>}`
- **Critical design — batch agents into minimal activities:**
  - Do NOT create one activity per agent. This causes unnecessary checkpoints.
  - Steps of type `agent` group multiple agents into a single activity call. All agents within the step run in-memory sequentially. Only one checkpoint occurs per step.
- **V2 Critical constraint:** The pipeline sub-orchestration must NOT call `context.signal_entity()`. All entity signals happen in the parent dispatcher orchestration. See Limitation 3 above.

#### Pipeline Execution Logic (Generic)

The orchestration loops through the steps defined in the config for the given `pipeline_name`. It does NOT contain hardcoded agent names or step logic.

```
Pipeline Orchestration receives: { task, persona, pipeline_name, task_id }
    │
    ▼
Load steps from pipeline_config.yaml for pipeline_name
    │
    ▼
result = task
For each step in steps (in YAML-defined order):
    │
    ├── set_custom_status({pipeline_name, task_id, persona, current_step, step_name, step_type, total_steps, status})
    │
    ├── step.type == "agent"
    │   → call_activity_with_retry("run_agents", {result, agents: step.agents, task_id})
    │   → activity loops: for agent_name in agents → agent_registry[agent_name](result)
    │   → result = activity output
    │   → ONE checkpoint
    │
    ├── step.type == "process"
    │   → call_activity_with_retry("run_process", {result, handler: step.handler, task_id})
    │   → activity calls: process_registry[handler](result)
    │   → result = activity output
    │   → ONE checkpoint
    │
    └── step.type == "human"
        → call_activity("notify_human", {result, handler, instance_id, task_id, timeout_hours})
        → set_custom_status({..., status: "waiting_for_human"})
        → winner = task_any([wait_for_external_event("human_approval"), create_timer(deadline)])
           → deadline uses context.current_utc_datetime (NOT datetime.utcnow() — replay safety)
           → On timeout: call_activity("run_process", {escalation_handler}) if configured
           → On approval: continue with approval data in result
           → On rejection: continue with rejection data in result
        → ONE checkpoint for notification + ONE checkpoint for wait
    │
    ▼
Return final result
(V2: does NOT signal persona entity — dispatcher handles this after sub-orchestration completes)
```

- **Custom status for monitoring (V2 addition):** `set_custom_status()` is called before every step, providing real-time progress visibility. The monitoring UI reads this via `DurableOrchestrationClient.get_status()`.
- **Replay guards:** Use `context.is_replaying` to prevent duplicate log entries during orchestration replay.
- **Human approval trigger:** Expose an HTTP-triggered Azure Function that receives the orchestration instance ID and calls `raise_event("human_approval", approval_data)` on it. This endpoint is called from the monitoring UI, email links, Teams buttons, or Slack actions.

#### Three Step Types

| Type | What It Does | Config Fields | How It Runs |
|------|-------------|---------------|-------------|
| `agent` | Chains one or more AI agents (LLM calls) | `agents` (list of agent names) | Loops through `agents` list via agent registry, all in-memory |
| `process` | Runs a normal function (email polling, API call, DB query, PDF generation, webhook, etc.) | `handler` (single handler name) | Calls single `handler` via process registry |
| `human` | Pauses pipeline for human input | `handler`, `timeout_hours`, `escalation` | Notifies human, suspends orchestration, resumes on event |

### Layer 4: Activities (Execution Layer)

- **Type:** Regular Azure Functions (Activity functions)
- **Responsibility:** Execute agent chains or process handlers as dispatched by the pipeline orchestration
- **Key design:** The pipeline orchestration calls one of two generic activity functions depending on the step type. Activities are generic — they use registries to look up the actual functions to run.

#### Activity: `run_agents` (handles steps of type `agent`)

Receives a list of agent names and chains them sequentially in-memory. No checkpointing between agents. Logs per-agent duration with `task_id` for telemetry.

```python
def run_agents(payload):
    from shared.agent_registry import AGENT_REGISTRY
    result = payload["task_data"]
    task_id = payload.get("task_id", "unknown")
    for agent_name in payload["agents"]:
        agent_fn = AGENT_REGISTRY[agent_name]
        start = time.time()
        result = agent_fn(result)
        duration = time.time() - start
        logger.info(f"[task_id={task_id}] Agent '{agent_name}' completed in {duration:.2f}s")
    return result
```

#### Activity: `run_process` (handles steps of type `process`)

Receives a single handler name and calls it. Logs duration with `task_id`.

```python
def run_process(payload):
    from shared.process_registry import PROCESS_REGISTRY
    handler_fn = PROCESS_REGISTRY[payload["handler"]]
    start = time.time()
    result = handler_fn(payload["task_data"])
    duration = time.time() - start
    logger.info(f"[task_id={payload.get('task_id')}] Process '{payload['handler']}' completed in {duration:.2f}s")
    return result
```

#### Activity: `notify_human` (handles steps of type `human`)

```python
def notify_human(payload):
    # Send email, Teams message, or Slack notification
    # Include a link/button that calls the human approval HTTP endpoint
    # Include the orchestration instance ID so the approval can be routed back
    # In stub mode: logs the approval URL
    task_id = payload["task_id"]
    instance_id = payload["instance_id"]
    approval_url = f"/api/approval/{instance_id}"
    logger.info(f"[task_id={task_id}] HUMAN APPROVAL REQUIRED at: {approval_url}")
    return {"notified": True, "instance_id": instance_id, "approval_url": approval_url}
```

#### Agent Registry

Maps agent names (as defined in pipeline_config.yaml) to Python functions. Each agent is a plain Python function that receives input and returns output. Agents are stateless and typically make LLM API calls.

```python
# shared/agent_registry.py
from agents.ocr_agent import ocr_agent
from agents.extraction_agent import extraction_agent
from agents.confirmation_writer import confirmation_writer
from agents.classification_agent import classification_agent

AGENT_REGISTRY = {
    "ocr_agent": ocr_agent,
    "extraction_agent": extraction_agent,
    "confirmation_writer": confirmation_writer,
    "classification_agent": classification_agent,
}
```

#### Process Registry

Maps process handler names (as defined in pipeline_config.yaml) to Python functions. Each process is a plain Python function that performs a non-AI task (email, API, DB, file operations, etc.).

```python
# shared/process_registry.py
from processes.email_poller import email_poller
from processes.erp_validator import erp_validator
from processes.erp_booking import erp_booking
from processes.pdf_generator import pdf_generator

PROCESS_REGISTRY = {
    "email_poller": email_poller,
    "erp_validator": erp_validator,
    "erp_booking": erp_booking,
    "pdf_generator": pdf_generator,
}
```

#### Adding New Agents or Processes

To add a new agent or process:
1. Create the Python function in `agents/` or `processes/`
2. Add it to the corresponding registry
3. Reference it by name in `pipeline_config.yaml`

No changes to the orchestration, dispatcher, or entity code are needed.

---

### Layer 5: Monitoring UI (V2 Addition)

- **Type:** Plain HTML + Vanilla JS, served as static files from the Azure Function App
- **Responsibility:** Provides a web dashboard for monitoring and managing the orchestrator — pipeline definitions, persona status, task submission, orchestration tracking, human approval management, and execution trace views
- **Key design:** All monitoring data is fetched via HTTP API endpoints backed by `DurableOrchestrationClient` methods — **zero direct storage access**. This ensures the UI works identically regardless of whether the storage backend is Azure Table Storage or Netherite.

#### Monitoring API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/monitor/pipelines` | GET | All pipeline definitions from pipeline_config.yaml |
| `/api/monitor/personas` | GET | Status of all 8 personas via `read_entity_state()` |
| `/api/monitor/instances` | GET | All orchestration instances via `get_status_by()` |
| `/api/monitor/instances/{id}` | GET | Single instance detail with history |
| `/api/monitor/submit` | POST | Submit a new task (starts dispatcher orchestration) |
| `/api/monitor/approvals` | GET | Running instances where `custom_status.status == "waiting_for_human"` |
| `/api/monitor/approve/{id}` | POST | Approve/reject a human step (raises event on orchestration) |
| `/api/monitor/trace/{id}` | GET | Parsed orchestration history as structured timeline |

#### Static File Serving

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/ui/{*path}` | GET | Serves files from `static/` directory, defaults to `index.html`, directory traversal protection |

#### Dashboard Pages

1. **Dashboard** — Summary cards (active tasks, active personas, failed tasks), persona load bars, recent instances table
2. **Pipelines** — All pipeline definitions with step details from YAML
3. **Personas** — All 8 persona statuses with queue depth and total processed
4. **Instances** — Orchestration instance list with status badges (Running/Completed/Failed), filterable
5. **Submit Task** — Form to submit a task to any pipeline
6. **Approvals** — Pending human approval cards with Approve/Reject buttons and optional comments
7. **Trace** — Vertical timeline view of a single task's execution with per-step durations, agent/process timings, and HITL wait periods

#### Auto-Refresh

Dashboard, Personas, Instances, and Approvals pages auto-refresh every 5 seconds.

---

## Pipeline Configuration

Pipelines are defined in a YAML configuration file. The pipeline orchestration reads this file at runtime to determine which steps to execute and in what order. **YAML lists preserve order** — steps execute top to bottom as defined. No sequence numbers are needed.

### Configuration File: `pipeline_config.yaml`

```yaml
pipelines:
  - name: "invoice_processing"
    max_queue_depth: 10
    steps:
      - name: "poll_inbox"
        type: "process"
        handler: "email_poller"
        retry_attempts: 3

      - name: "extract_invoice_data"
        type: "agent"
        agents: ["ocr_agent", "extraction_agent"]
        retry_attempts: 3

      - name: "validate_with_erp"
        type: "process"
        handler: "erp_validator"
        retry_attempts: 2

      - name: "finance_approval"
        type: "human"
        handler: "notify_human"
        timeout_hours: 24
        escalation: "notify_cfo"

      - name: "book_in_erp"
        type: "process"
        handler: "erp_booking"
        retry_attempts: 3

      - name: "generate_confirmation"
        type: "agent"
        agents: ["confirmation_writer"]
        retry_attempts: 2

  - name: "auto_classify"
    max_queue_depth: 15
    steps:
      - name: "classify_document"
        type: "agent"
        agents: ["ocr_agent", "classification_agent"]
        retry_attempts: 3

      - name: "store_result"
        type: "process"
        handler: "db_writer"
        retry_attempts: 2

  - name: "customer_onboarding"
    max_queue_depth: 10
    steps:
      - name: "collect_data"
        type: "process"
        handler: "crm_fetcher"
        retry_attempts: 2

      - name: "risk_assessment"
        type: "agent"
        agents: ["risk_scorer", "compliance_checker"]
        retry_attempts: 3

      - name: "manager_approval"
        type: "human"
        handler: "notify_human"
        timeout_hours: 48
        escalation: "notify_director"

      - name: "provision_accounts"
        type: "process"
        handler: "account_provisioner"
        retry_attempts: 3

      - name: "welcome_email"
        type: "agent"
        agents: ["welcome_composer"]
        retry_attempts: 2

      - name: "send_welcome"
        type: "process"
        handler: "email_sender"
        retry_attempts: 3
```

### Step Schema Reference

| Field | Required | Type | Description |
|-------|----------|------|-------------|
| `name` | Yes | string | Human-readable step name, used in logs and monitoring |
| `type` | Yes | `"agent"` / `"process"` / `"human"` | Determines which activity function handles this step |
| `agents` | Yes (if type=agent) | list of strings | Ordered list of agent names matching keys in AGENT_REGISTRY |
| `handler` | Yes (if type=process or human) | string | Handler name matching key in PROCESS_REGISTRY (or "notify_human" for human steps) |
| `retry_attempts` | No | int (default 3) | Max retry attempts for the activity call |
| `timeout_hours` | No (human only) | int (default 48) | Hours to wait for human response before timeout |
| `escalation` | No (human only) | string | Handler name to call on timeout (from PROCESS_REGISTRY) |

### Pipeline Schema Reference

| Field | Required | Type | Description |
|-------|----------|------|-------------|
| `name` | Yes | string | Unique pipeline identifier, referenced in task payload |
| `max_queue_depth` | No | int (default 10) | Per-persona queue depth threshold for this pipeline |
| `steps` | Yes | list | Ordered list of steps to execute sequentially |

### Config Loading

Load the configuration at function app startup using `yaml.safe_load()`. The loaded config should be cached in memory (module-level variable) to avoid re-reading the file on every invocation.

```python
# shared/config.py
import os
import yaml

_config_cache = None

def load_pipeline_config(config_path=None):
    global _config_cache
    if _config_cache is not None:
        return _config_cache
    if config_path is None:
        config_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "pipeline_config.yaml")
    with open(config_path, "r") as f:
        config = yaml.safe_load(f)
    _config_cache = {p["name"]: p for p in config["pipelines"]}
    return _config_cache

def get_pipeline(pipeline_name):
    config = load_pipeline_config()
    if pipeline_name not in config:
        raise KeyError(f"Pipeline '{pipeline_name}' not found in configuration")
    return config[pipeline_name]

def get_all_pipeline_names():
    return list(load_pipeline_config().keys())

PERSONA_NAMES = ["Alice", "Bob", "Carol", "Diana", "Eve", "Frank", "Grace", "Hank"]
DEFAULT_RETRY_ATTEMPTS = 3
DEFAULT_TIMEOUT_HOURS = 48
DEFAULT_MAX_QUEUE_DEPTH = 10
```

### Creating a New Pipeline

To create a new pipeline without writing orchestration code:
1. Define the steps in `pipeline_config.yaml`
2. Ensure all referenced agents exist in `AGENT_REGISTRY`
3. Ensure all referenced process handlers exist in `PROCESS_REGISTRY`
4. Deploy — the generic pipeline orchestration handles it automatically

---

## Scaling Behavior

Scaling is automatic. No manual intervention required.

| Scenario | What Happens |
|----------|-------------|
| Low load | Alice handles all tasks. Single Azure Function instance. |
| Load increases | Dispatcher routes to Bob, Carol. Azure auto-scales function instances. Entities are distributed across instances. |
| Load decreases | Dispatcher stops routing to less-used personas. Their queues drain. Idle entities cost nothing (virtual actors). |
| Spike | All personas fill up. Dispatcher returns capacity error. Azure scales function instances to match active load. |

The dispatcher controls *which personas receive work*. Azure controls *how many function instances run*. These are independent.

**V2 Note:** Since the dispatcher orchestration now lives for the full pipeline duration (not just routing), each task has one long-running dispatcher instance. Azure Functions handles this natively — the Durable Functions framework manages replay and checkpointing. The number of simultaneous dispatcher instances scales with the number of active tasks, not with the number of personas.

---

## Fault Tolerance

All fault tolerance is built into Durable Functions + the storage backend. No additional infrastructure is needed.

| Failure Scenario | Automatic Recovery |
|-----------------|-------------------|
| Function instance crashes mid-activity | Orchestration replays from last checkpoint and retries the activity |
| Agent LLM call fails | Activity retry policy (max attempts, backoff interval from pipeline config) |
| Human never responds | `wait_for_external_event` timeout fires, escalation logic runs |
| Entity state corruption (Table Storage) | Entity state is durable in Azure Tables; replayed from event log |
| Entity state corruption (Netherite) | Netherite event sourcing enables state reconstruction from Event Hubs |
| Transient storage failure | Built-in retry in both Azure Storage and Netherite providers |
| Full region outage | Deploy to paired region (DR planning, out of initial scope) |
| Dispatcher crashes after pipeline completes but before `task_done` signal | Durable Functions replays the dispatcher from last checkpoint; `task_done` signal is re-sent. Queue depth self-corrects |

### Activity Retry Policy

Configure on each activity call in the orchestration, using the `retry_attempts` value from the step config:

```python
retry_options = RetryOptions(
    first_retry_interval_in_milliseconds=5000,
    max_number_of_attempts=step["retry_attempts"]  # from pipeline_config.yaml
)
result = yield context.call_activity_with_retry("run_agents", retry_options, input_data)
```

---

## Monitoring

### Backend: Azure Application Insights

All backend monitoring uses Azure Application Insights as a single pane of glass.

#### Built-in Telemetry (Durable Functions provides automatically)

- Orchestration start/complete/fail events
- Activity start/complete/fail events with duration
- Entity operation events
- Replay count per orchestration

#### Custom Metrics to Implement

| Metric | Source | How |
|--------|--------|-----|
| Queue depth per persona | Persona entity state | Log in `handle_task` and `task_done` operations |
| Tasks processed per persona | Persona entity state | Log `total_processed` |
| Agent-level latency | Activity functions | Measure and log time per agent call within run_agents activity |
| Process-level latency | Activity functions | Measure and log time per process handler within run_process activity |
| Human wait time | Pipeline orchestration | Log timestamp before `wait_for_external_event` and after |
| Step-level metrics | Pipeline orchestration | Log step name, type, and duration for each step in the pipeline |
| End-to-end task duration | Pipeline orchestration | Log total orchestration duration |

#### Correlation

Every task must carry a unique `task_id` (UUID) generated at the dispatcher via `context.new_uuid()`. This ID must be:
- Included in all log entries
- Passed through entity signals, orchestration input, and activity input
- Used as a custom property in Application Insights
- Used as the sub-orchestration instance ID prefix (`pipeline-{task_id}`)

This enables end-to-end tracing:

```
Task task-7829 timeline (pipeline: invoice_processing):
    0:00  Dispatcher received task
    0:01  Routed to Alice (queue depth: 3)
    0:01  Pipeline orchestration started (instance: pipeline-task-7829)
    0:02  Step "poll_inbox" (process) started
    0:03  Process email_poller completed (1.1s)
    0:03  Step "extract_invoice_data" (agent) started
    0:05  Agent ocr_agent completed (1.2s)
    0:06  Agent extraction_agent completed (0.8s)
    0:06  Step "validate_with_erp" (process) started
    0:07  Process erp_validator completed (0.9s)
    0:07  Step "finance_approval" (human) — waiting for approval
    4:07  Human approved (via monitoring UI)
    4:07  Step "book_in_erp" (process) started
    4:08  Process erp_booking completed (0.7s)
    4:08  Step "generate_confirmation" (agent) started
    4:09  Agent confirmation_writer completed (1.3s)
    4:09  Pipeline orchestration completed
    4:09  Dispatcher signals Alice task_done (queue depth: 2)
    4:09  Dispatcher orchestration completed
```

#### Alerts to Configure

| Alert | Condition | Severity |
|-------|-----------|----------|
| Persona overload | Any persona queue_depth > MAX_QUEUE_DEPTH for > 5 min | Warning |
| All personas full | All personas at capacity | Critical |
| Human approval stuck | wait_for_external_event pending > 24 hours | Warning |
| Agent failure rate | Activity failure rate > 5% in 15 min window | Critical |
| Checkpoint latency | Checkpoint > 100ms average (Netherite phase) | Warning |
| Orchestration stuck | Orchestration running > expected max duration | Warning |

### Frontend: Monitoring UI

See Layer 5 above for full UI specification.

---

## Project File Structure

```
multi-agent-orchestrator/
├── function_app.py                    # DFApp entry point (v2 model), registers all blueprints
├── host.json                          # Storage provider configuration (Table Storage / Netherite)
├── local.settings.json                # Connection strings (dev — Azurite)
├── requirements.txt                   # Python dependencies
├── pipeline_config.yaml               # Pipeline definitions (steps, agents, processes, HITL)
│
├── dispatcher/
│   └── __init__.py                    # HTTP trigger → starts dispatcher orchestration
│
├── orchestrations/
│   ├── __init__.py
│   ├── dispatcher_orchestration.py    # V2: Reads entity loads, routes tasks, starts pipeline,
│   │                                  #     owns full lifecycle, signals task_done on completion
│   └── pipeline_orchestration.py      # Generic config-driven pipeline (loops over steps from YAML)
│                                      # V2: does NOT signal entities (bug #497 workaround)
│
├── entities/
│   ├── __init__.py
│   └── persona_entity.py             # V2: Pure counter — handle_task, task_done, get_queue_depth,
│                                      #     get_status. Does NOT start sub-orchestrations.
│
├── activities/
│   ├── __init__.py
│   ├── run_agents.py                  # Generic activity: chains agents from AGENT_REGISTRY
│   ├── run_process.py                 # Generic activity: calls handler from PROCESS_REGISTRY
│   └── notify_human.py               # Activity: sends notification for human steps
│
├── agents/                            # AI agent functions (LLM calls)
│   ├── __init__.py
│   ├── ocr_agent.py
│   ├── extraction_agent.py
│   ├── classification_agent.py
│   ├── risk_scorer.py
│   ├── compliance_checker.py
│   ├── confirmation_writer.py
│   └── welcome_composer.py
│
├── processes/                         # Non-AI process functions (email, API, DB, files)
│   ├── __init__.py
│   ├── email_poller.py
│   ├── email_sender.py
│   ├── erp_validator.py
│   ├── erp_booking.py
│   ├── crm_fetcher.py
│   ├── account_provisioner.py
│   ├── db_writer.py
│   ├── pdf_generator.py
│   ├── notify_cfo.py                 # Escalation handler
│   └── notify_director.py            # Escalation handler
│
├── approval/
│   └── __init__.py                    # HTTP trigger: receives human approval, raises event
│
├── shared/
│   ├── __init__.py
│   ├── config.py                      # Loads pipeline_config.yaml, PERSONA_NAMES, constants
│   ├── agent_registry.py              # Maps agent names → agent functions
│   ├── process_registry.py            # Maps process handler names → process functions
│   ├── monitoring_api.py              # V2: HTTP API endpoints for monitoring UI
│   ├── static_file_server.py          # V2: Serves static files from static/ directory
│   └── telemetry.py                   # Custom Application Insights logging helpers
│
├── static/                            # V2: Monitoring UI (Plain HTML + Vanilla JS)
│   ├── index.html                     # SPA shell with navigation tabs
│   ├── style.css                      # Dashboard styles
│   ├── app.js                         # Core UI logic (fetch, render, submit)
│   ├── approvals.js                   # Approval management UI
│   └── trace.js                       # Task execution timeline UI
│
└── tests/
    ├── __init__.py
    ├── test_dispatcher.py
    ├── test_pipeline.py
    ├── test_entities.py
    ├── test_agents.py
    ├── test_processes.py
    ├── test_hitl.py                   # Approval, rejection, timeout flows
    └── test_config.py                 # Validates pipeline_config.yaml schema and registry coverage
```

---

## Implementation Phases

### Phase 1: Project Scaffolding + Local Dev Setup (1 day)

1. Create Azure Functions Python v2 project structure (`function_app.py` with `DFApp`)
2. Configure `host.json` with default storage provider (Table Storage, no `type` field)
3. Configure `local.settings.json` pointing to Azurite (`UseDevelopmentStorage=true`)
4. Set up `requirements.txt` with `azure-functions`, `azure-functions-durable>=1.2.9`, `pyyaml>=6.0`
5. Create directory structure with empty `__init__.py` files
6. Implement health-check endpoint (`GET /api/health`)
7. Verify: Azurite + `func start` + health check returns 200

### Phase 2: Configuration and Registries (1-2 days)

1. Create `pipeline_config.yaml` with all three pipelines from spec
2. Implement `shared/config.py` — YAML loading with lazy caching, `get_pipeline()`, `PERSONA_NAMES`
3. Implement stub agents (7 files in `agents/`) — each sleeps 1-3s randomly, returns input + result key
4. Implement stub processes (8 files in `processes/`) — same delay-simulating pattern
5. Implement `shared/agent_registry.py` and `shared/process_registry.py`
6. Implement `tests/test_config.py` — validate YAML schema, verify registry coverage, check defaults

### Phase 3: Persona Entities (2-3 days)

1. Implement `entities/persona_entity.py` with all four operations using Blueprint pattern
2. V2: Entity does NOT start sub-orchestrations — `handle_task` only increments `queue_depth`
3. Register entity blueprint in `function_app.py`
4. Write unit tests (mock context) and integration tests (Azurite + `func start`)
5. Verify entity auto-creation, queue depth increment/decrement, `max(0, ...)` guard

### Phase 4: Generic Pipeline Orchestration — Non-HITL (2-3 days)

1. Implement `activities/run_agents.py` — chains agents from registry, logs per-agent duration
2. Implement `activities/run_process.py` — calls handler from registry, logs duration
3. Implement `orchestrations/pipeline_orchestration.py` — generic config-driven loop with `set_custom_status()`, `RetryOptions`, `is_replaying` guard
4. V2: Pipeline does NOT signal entities — human step type raises `NotImplementedError` (Phase 7)
5. Test with `auto_classify` pipeline end-to-end

### Phase 5: Dispatcher (2-3 days)

1. Implement `orchestrations/dispatcher_orchestration.py` with V2 lifecycle: route → signal handle_task → start sub-orchestration → wait → signal task_done
2. Use `context.new_uuid()` for replay-safe task ID generation
3. V2: All entity signals happen here (not in pipeline sub-orchestration)
4. Implement HTTP trigger in `dispatcher/__init__.py` with pipeline validation
5. Test: load distribution, concurrent tasks, capacity error, invalid pipeline

### Phase 6: Monitoring UI — Core Dashboard (3-4 days)

1. Implement `shared/monitoring_api.py` — API endpoints using `DurableOrchestrationClient` (no direct storage)
2. Implement `shared/static_file_server.py` — serve static files with directory traversal protection
3. Create `static/index.html`, `style.css`, `app.js` — dashboard, pipelines, personas, instances, submit task
4. Auto-refresh every 5 seconds for live monitoring

### Phase 7: HITL Extension (2-3 days)

1. Implement `activities/notify_human.py`
2. Implement `approval/__init__.py` HTTP trigger for `raise_event("human_approval")`
3. Extend `pipeline_orchestration.py` with full human step support: notify, `task_any([event, timer])`, escalation
4. V2: Use `context.current_utc_datetime` for replay-safe deadline computation
5. Add escalation stubs (`notify_cfo.py`, `notify_director.py`) to process registry
6. Test: approval, rejection, timeout + escalation flows with `invoice_processing` pipeline

### Phase 8: Monitoring UI — HITL + Trace View (2-3 days)

1. Add `/api/monitor/approvals`, `/api/monitor/approve/{id}`, `/api/monitor/trace/{id}` endpoints
2. Create `static/approvals.js` — pending approval cards with Approve/Reject buttons
3. Create `static/trace.js` — vertical timeline with per-step durations and HITL wait periods
4. Update `index.html` with Approvals and Trace tabs

### Phase 9: Telemetry + Application Insights (2-3 days)

1. Implement `shared/telemetry.py` with `opencensus-ext-azure` (no-op when connection string empty)
2. Add custom metrics to entities, activities, and orchestrations
3. Add `task_id` correlation to all log entries
4. Configure Application Insights alerts per alert table
5. Create Application Insights dashboard

### Phase 10: Netherite Migration Path — Documentation Only (0.5-1 day)

1. Create `docs/netherite-migration.md` with exact config diffs, prerequisites, audit checklist
2. Audit codebase: confirm zero direct Azure Storage SDK imports
3. Document rollback plan and performance expectations

### Phase 11: Real Agent and Process Implementation (5-10 days, variable)

1. Replace stub agents with actual LLM-calling logic (Azure OpenAI, Document Intelligence)
2. Replace stub processes with actual integrations (email, ERP, CRM, DB, PDF)
3. Keep function signatures identical (dict in, dict out)
4. Add per-agent/process error handling, internal retry, and telemetry
5. Update registries as new agents/processes are added

### Phase 12: Load Testing and Tuning (2-3 days)

1. Simulate realistic load with concurrent task submissions across multiple pipelines
2. Verify persona auto-scaling behavior and load distribution
3. Tune `max_queue_depth` per pipeline based on observed performance
4. Verify end-to-end task latency meets requirements
5. Establish performance baselines for future regression testing

---

## Key Design Decisions and Rationale

1. **Durable Functions over Ray:** Client is Azure-native. Durable Functions provide built-in fault tolerance, checkpointing, and HITL support without managing infrastructure (no AKS/KubeRay cluster).

2. **Table Storage first, Netherite later (V2):** Start with the simplest deployment (no Event Hubs dependency). The zero-code-change abstraction guarantee means Netherite can be swapped in via config-only changes when performance demands it.

3. **Dispatcher owns task lifecycle (V2):** Due to Python entity limitations, the dispatcher orchestration starts the pipeline sub-orchestration and signals `task_done` on completion. This is architecturally different from V1 but externally identical.

4. **No entity signals in sub-orchestrators (V2):** Due to open bug #497, all entity signals happen in the parent dispatcher orchestration. The pipeline sub-orchestration interacts only with activities.

5. **Batched activities:** Agents within an `agent` step run as plain function calls inside a single activity. Only one checkpoint per step, not per agent. This eliminates 60-80% of checkpoint overhead.

6. **Virtual actors (Durable Entities):** Personas auto-create on first message and cost nothing when idle. V2: they are state counters, not autonomous actors, but the load-balancing model is identical.

7. **Sub-orchestrations:** Pipeline runs as a sub-orchestration to keep replay history short and isolated from the dispatcher orchestration.

8. **Correlation IDs:** Every task gets a replay-safe UUID at the dispatcher (`context.new_uuid()`) for end-to-end tracing across all components in Application Insights.

9. **Configuration-driven pipelines:** Pipelines are defined in YAML, not in code. The pipeline orchestration is generic — it reads steps from config and dispatches to the correct activity. New pipelines (any combination of agents, processes, and human steps) can be created without writing orchestration code.

10. **Three step types (agent, process, human):** Steps are not limited to AI agents. A pipeline can mix LLM calls, normal business processes (email, API, DB), and human checkpoints in any order. The `type` field in config determines routing.

11. **Two registries (agent + process):** Agent functions and process functions are registered separately for clarity. Adding a new agent or process requires only: write the function, add to registry, reference in YAML.

12. **YAML ordering = execution order:** Steps execute top to bottom as defined in YAML. No sequence numbers needed. Python's `yaml.safe_load()` preserves list order.

13. **Monitoring UI uses provider-agnostic APIs (V2):** All monitoring endpoints use `DurableOrchestrationClient` methods. No direct storage SDK calls. The UI works identically on Table Storage and Netherite.

14. **Custom status for real-time progress (V2):** `set_custom_status()` is called before every pipeline step, enabling the monitoring UI to show live step-by-step progress without polling individual activities.

---

## Future Scope

The following capabilities are NOT part of the initial build. They are documented here for future implementation when concrete use cases arise. The current architecture supports these extensions cleanly without requiring rewrites.

### Parallel Step Type (Fan-Out/Fan-In)

Durable Functions natively supports parallel execution using `context.task_all()`. This enables a fourth step type: `parallel`, where multiple branches run simultaneously and the pipeline waits for all to complete before continuing.

#### How It Would Work

Instead of awaiting each activity sequentially, the orchestration fires multiple activities at once:

```python
# Sequential (current behavior)
result_a = yield context.call_activity("run_agents", input_a)
result_b = yield context.call_activity("run_process", input_b)

# Parallel (fan-out/fan-in)
task_a = context.call_activity("run_agents", input_a)     # fires immediately
task_b = context.call_activity("run_process", input_b)     # fires immediately
task_c = context.call_activity("run_agents", input_c)      # fires immediately

results = yield context.task_all([task_a, task_b, task_c])  # wait for ALL
```

Azure runs these on separate function instances simultaneously. One checkpoint for the batch, not per branch.

#### Config Schema Extension

A `parallel` step would contain a `branches` list. Each branch is a regular step (agent or process). All branches execute concurrently.

```yaml
steps:
  - name: "collect_customer_info"
    type: "process"
    handler: "crm_fetcher"

  - name: "parallel_risk_checks"
    type: "parallel"
    branches:
      - name: "credit_check"
        type: "agent"
        agents: ["credit_scorer"]
      - name: "fraud_check"
        type: "agent"
        agents: ["fraud_checker"]
      - name: "sanctions_check"
        type: "process"
        handler: "sanctions_screener"

  - name: "merge_and_decide"
    type: "agent"
    agents: ["risk_decision_agent"]
```

#### Step Type Summary (Current + Future)

| Type | Execution | Wait Behavior | Status |
|------|-----------|--------------|--------|
| `agent` | Sequential agents in-memory | Wait for chain to complete | **Current** |
| `process` | Single handler | Wait for handler to complete | **Current** |
| `human` | Notify + pause | Wait for external event | **Current** |
| `parallel` | Multiple branches simultaneously | Wait for ALL branches (fan-out/fan-in) | **Future** |
| `race` | Multiple branches simultaneously | Wait for FIRST branch (`task_any()`) | **Future** |

#### Why Not Now

The sequential design is simpler to debug, monitor, and reason about. Add parallel execution when there is a concrete pipeline where independent steps are causing unnecessary latency by running sequentially.

### Netherite Storage Backend

See Storage Backend Strategy section above. Migration is a configuration-only change when performance demands it.
