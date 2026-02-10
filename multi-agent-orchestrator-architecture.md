# Multi-Agent Orchestrator — Architecture Document

## Project Overview

Build a multi-agent AI orchestrator on Azure using **Durable Functions** with the **Netherite** storage backend. The orchestrator runs a **configuration-driven** sequential pipeline that can mix AI agents, normal processes (email polling, API calls, DB operations, etc.), and human-in-the-loop (HITL) steps. It can spawn named clones (personas) under load and is fully fault-tolerant. Pipelines are defined in YAML — new pipelines can be created without writing orchestration code.

---

## Technology Stack

| Component | Technology |
|-----------|-----------|
| Runtime | Azure Functions (Python) |
| Orchestration framework | Azure Durable Functions |
| Storage backend | Netherite (Azure Event Hubs + FASTER) |
| Pipeline configuration | YAML (pipeline_config.yaml) |
| Monitoring | Azure Application Insights |
| Language | Python |
| Infrastructure | Azure Event Hubs (Standard tier), Azure Storage Account |

---

## Architecture Components

There are four layers. Each is described below with its responsibility and how it connects to the others.

### Layer 1: Dispatcher (Entry Point)

- **Type:** Durable Function — Orchestrator function, triggered by HTTP or Azure Service Bus
- **Responsibility:** Receives incoming tasks, checks load across all persona entities, routes the task to the least-loaded persona or creates a new one
- **Input:** Task payload must include a `pipeline_name` field that matches a pipeline defined in `pipeline_config.yaml`
- **Persona list:** Maintain an ordered list of persona names: `["Alice", "Bob", "Carol", "Diana", "Eve", "Frank", "Grace", "Hank"]`
- **Routing logic:**
  1. Validate that `pipeline_name` exists in the pipeline configuration
  2. Read `max_queue_depth` from the pipeline configuration (each pipeline can define its own threshold)
  3. For each persona in the list, read its queue depth from its Durable Entity
  4. Find the first persona with `queue_depth < max_queue_depth`
  5. If found, signal that entity with `handle_task` operation and `{"task": task, "pipeline_name": pipeline_name}`
  6. If all existing personas are at capacity, pick the next unused persona name from the list and signal it (Azure auto-creates the entity on first message)
- **Configuration constants:**
  - `PERSONA_NAMES = ["Alice", "Bob", "Carol", "Diana", "Eve", "Frank", "Grace", "Hank"]`

### Layer 2: Persona Entity (Durable Entity)

- **Type:** Durable Entity
- **Responsibility:** Represents a named orchestrator clone. Tracks its own workload. Fires pipeline orchestrations.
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
  - `handle_task(payload)` — Increment `queue_depth`, start a pipeline sub-orchestration with `{"task": payload.task, "persona": entity_id, "pipeline_name": payload.pipeline_name}` as input
  - `task_done()` — Decrement `queue_depth`, increment `total_processed`
  - `get_queue_depth()` — Return current `queue_depth`
  - `get_status()` — Return full state
- **Key behavior:** The entity itself does minimal work. It is a receptionist — it receives tasks, updates counters, and delegates actual agent work to sub-orchestrations. Each operation completes in milliseconds.
- **Auto-creation:** Durable Entities are virtual actors. You do not explicitly create them. Sending a signal to entity ID `"Bob"` for the first time causes Azure to create it automatically with default state.

### Layer 3: Pipeline Orchestration (Sub-Orchestration)

- **Type:** Durable Function — Sub-orchestration, started by the persona entity
- **Responsibility:** Runs a configuration-driven sequential pipeline for a single task. The pipeline is NOT hardcoded — it reads steps from `pipeline_config.yaml` and executes them in order.
- **Input:** `{"task": <task_payload>, "persona": <persona_name>, "pipeline_name": <pipeline_name>}`
- **Critical design — batch agents into minimal activities:**
  - Do NOT create one activity per agent. This causes unnecessary checkpoints.
  - Steps of type `agent` group multiple agents into a single activity call. All agents within the step run in-memory sequentially. Only one checkpoint occurs per step.

#### Pipeline Execution Logic (Generic)

The orchestration loops through the steps defined in the config for the given `pipeline_name`. It does NOT contain hardcoded agent names or step logic.

```
Pipeline Orchestration receives: { task, persona, pipeline_name }
    │
    ▼
Load steps from pipeline_config.yaml for pipeline_name
    │
    ▼
result = task
For each step in steps (in YAML-defined order):
    │
    ├── step.type == "agent"
    │   → call_activity("run_agents", {result, agents: step.agents})
    │   → activity loops: for agent_name in agents → agent_registry[agent_name](result)
    │   → result = activity output
    │   → ONE checkpoint
    │
    ├── step.type == "process"
    │   → call_activity("run_process", {result, handler: step.handler})
    │   → activity calls: process_registry[handler](result)
    │   → result = activity output
    │   → ONE checkpoint
    │
    └── step.type == "human"
        → call_activity("notify_human", {result, handler: step.handler})
        → wait_for_external_event("human_approval", timeout=step.timeout_hours)
           → On timeout: run escalation logic (step.escalation)
           → On approval: continue
           → On rejection: run rejection logic
        → ONE checkpoint for notification + ONE checkpoint for wait
    │
    ▼
Signal persona entity with "task_done" operation
Return final result
```

- **Human approval trigger:** Expose an HTTP-triggered Azure Function that receives the orchestration instance ID and calls `raise_event("human_approval", approval_data)` on it. This endpoint is called from whatever UI the human uses (web page, Teams button, Slack action, email link).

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

Receives a list of agent names and chains them sequentially in-memory. No checkpointing between agents.

```python
def run_agents(input):
    result = input["task_data"]
    for agent_name in input["agents"]:
        agent_fn = AGENT_REGISTRY[agent_name]
        result = agent_fn(result)
    return result
```

#### Activity: `run_process` (handles steps of type `process`)

Receives a single handler name and calls it.

```python
def run_process(input):
    handler_fn = PROCESS_REGISTRY[input["handler"]]
    return handler_fn(input["task_data"])
```

#### Activity: `notify_human` (handles steps of type `human`)

```python
def notify_human(notification_data):
    # Send email, Teams message, or Slack notification
    # Include a link/button that calls the human approval HTTP endpoint
    # Include the orchestration instance ID so the approval can be routed back
    pass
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
import yaml

def load_pipeline_config():
    with open("pipeline_config.yaml", "r") as f:
        config = yaml.safe_load(f)
    return {p["name"]: p for p in config["pipelines"]}

PIPELINE_CONFIG = load_pipeline_config()
PERSONA_NAMES = ["Alice", "Bob", "Carol", "Diana", "Eve", "Frank", "Grace", "Hank"]
```

### Creating a New Pipeline

To create a new pipeline without writing orchestration code:
1. Define the steps in `pipeline_config.yaml`
2. Ensure all referenced agents exist in `AGENT_REGISTRY`
3. Ensure all referenced process handlers exist in `PROCESS_REGISTRY`
4. Deploy — the generic pipeline orchestration handles it automatically

---

## Netherite Configuration

### Purpose

Netherite replaces the default Azure Table Storage backend for Durable Functions. It reduces checkpoint latency from ~200-500ms to ~10-50ms per checkpoint by using Azure Event Hubs for event sourcing and the FASTER engine for local state management.

### Required Azure Resources

1. **Azure Event Hubs Namespace** — Standard tier minimum. Netherite uses this for event sourcing.
2. **Azure Storage Account** — Used for snapshots and large state objects.

### Configuration (host.json)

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

### Partition Count

- Start with 12 partitions
- This is the maximum parallelism for orchestrations
- Cannot be changed after creation — choose carefully
- For higher throughput, increase to 32

---

## Scaling Behavior

Scaling is automatic. No manual intervention required.

| Scenario | What Happens |
|----------|-------------|
| Low load | Alice handles all tasks. Single Azure Function instance. |
| Load increases | Dispatcher creates Bob, Carol. Azure auto-scales function instances. Entities are distributed across instances. |
| Load decreases | Dispatcher stops routing to less-used personas. Their queues drain. Idle entities cost nothing (virtual actors). |
| Spike | All personas fill up. Dispatcher assigns next persona from list. Azure scales function instances to match. |

The dispatcher controls *which personas exist*. Azure controls *how many function instances run*. These are independent.

---

## Fault Tolerance

All fault tolerance is built into Durable Functions + Netherite. No additional infrastructure is needed.

| Failure Scenario | Automatic Recovery |
|-----------------|-------------------|
| Function instance crashes mid-activity | Orchestration replays from last checkpoint and retries the activity |
| Agent LLM call fails | Configure activity retry policy (max attempts, backoff interval) |
| Human never responds | `wait_for_external_event` timeout fires, escalation logic runs |
| Entity state corruption | Netherite event sourcing enables state reconstruction |
| Event Hubs transient failure | Built-in retry in Netherite |
| Full region outage | Deploy to paired region (DR planning, out of initial scope) |

### Activity Retry Policy

Configure on each activity call in the orchestration, using the `retry_attempts` value from the step config:

```python
retry_options = RetryOptions(
    first_retry_interval_in_milliseconds=5000,
    max_number_of_attempts=step["retry_attempts"]  # from pipeline_config.yaml
)
result = await context.call_activity_with_retry("run_agents", retry_options, input_data)
```

---

## Monitoring

All monitoring uses Azure Application Insights as a single pane of glass.

### Built-in Telemetry (Durable Functions provides automatically)

- Orchestration start/complete/fail events
- Activity start/complete/fail events with duration
- Entity operation events
- Replay count per orchestration

### Custom Metrics to Implement

| Metric | Source | How |
|--------|--------|-----|
| Queue depth per persona | Persona entity state | Log in `handle_task` and `task_done` operations |
| Tasks processed per persona | Persona entity state | Log `total_processed` |
| Agent-level latency | Activity functions | Measure and log time per agent call within run_agents activity |
| Process-level latency | Activity functions | Measure and log time per process handler within run_process activity |
| Human wait time | Pipeline orchestration | Log timestamp before `wait_for_external_event` and after |
| Step-level metrics | Pipeline orchestration | Log step name, type, and duration for each step in the pipeline |
| End-to-end task duration | Pipeline orchestration | Log total orchestration duration |

### Correlation

Every task must carry a unique `task_id` (UUID) generated at the dispatcher. This ID must be:
- Included in all log entries
- Passed through entity signals, orchestration input, and activity input
- Used as a custom property in Application Insights

This enables end-to-end tracing:

```
Task task-7829 timeline (pipeline: invoice_processing):
    0:00  Dispatcher received task
    0:01  Routed to Alice (queue depth: 3)
    0:01  Pipeline orchestration started
    0:02  Step "poll_inbox" (process) started
    0:03  Process email_poller completed (1.1s)
    0:03  Step "extract_invoice_data" (agent) started
    0:05  Agent ocr_agent completed (1.2s)
    0:06  Agent extraction_agent completed (0.8s)
    0:06  Step "validate_with_erp" (process) started
    0:07  Process erp_validator completed (0.9s)
    0:07  Step "finance_approval" (human) — waiting for approval
    4:07  Human approved
    4:07  Step "book_in_erp" (process) started
    4:08  Process erp_booking completed (0.7s)
    4:08  Step "generate_confirmation" (agent) started
    4:09  Agent confirmation_writer completed (1.3s)
    4:09  Pipeline orchestration completed
    4:09  Alice task_done (queue depth: 2)
```

### Alerts to Configure

| Alert | Condition | Severity |
|-------|-----------|----------|
| Persona overload | Any persona queue_depth > MAX_QUEUE_DEPTH for > 5 min | Warning |
| All personas full | All personas at capacity | Critical |
| Human approval stuck | wait_for_external_event pending > 24 hours | Warning |
| Agent failure rate | Activity failure rate > 5% in 15 min window | Critical |
| Checkpoint latency | Netherite checkpoint > 100ms average | Warning |
| Orchestration stuck | Orchestration running > expected max duration | Warning |

---

## Project File Structure

```
multi-agent-orchestrator/
├── host.json                          # Netherite configuration
├── local.settings.json                # Connection strings (dev)
├── requirements.txt                   # Python dependencies
├── pipeline_config.yaml               # Pipeline definitions (steps, agents, processes, HITL)
│
├── dispatcher/
│   └── __init__.py                    # HTTP/Service Bus trigger → dispatcher orchestration
│
├── orchestrations/
│   ├── dispatcher_orchestration.py    # Reads entity loads, routes tasks with pipeline_name
│   └── pipeline_orchestration.py      # Generic config-driven pipeline (loops over steps from YAML)
│
├── entities/
│   └── persona_entity.py             # Durable Entity: handle_task, task_done, get_queue_depth, get_status
│
├── activities/
│   ├── run_agents.py                  # Generic activity: chains agents from AGENT_REGISTRY
│   ├── run_process.py                 # Generic activity: calls handler from PROCESS_REGISTRY
│   └── notify_human.py               # Activity: sends notification for human steps
│
├── agents/                            # AI agent functions (LLM calls)
│   ├── ocr_agent.py
│   ├── extraction_agent.py
│   ├── classification_agent.py
│   ├── risk_scorer.py
│   ├── compliance_checker.py
│   ├── confirmation_writer.py
│   └── welcome_composer.py
│
├── processes/                         # Non-AI process functions (email, API, DB, files)
│   ├── email_poller.py
│   ├── email_sender.py
│   ├── erp_validator.py
│   ├── erp_booking.py
│   ├── crm_fetcher.py
│   ├── account_provisioner.py
│   ├── db_writer.py
│   └── pdf_generator.py
│
├── approval/
│   └── __init__.py                    # HTTP trigger: receives human approval, raises event
│
├── shared/
│   ├── config.py                      # Loads pipeline_config.yaml, PERSONA_NAMES, constants
│   ├── agent_registry.py              # Maps agent names → agent functions
│   ├── process_registry.py            # Maps process handler names → process functions
│   └── telemetry.py                   # Custom Application Insights logging helpers
│
└── tests/
    ├── test_dispatcher.py
    ├── test_pipeline.py
    ├── test_entities.py
    ├── test_agents.py
    ├── test_processes.py
    └── test_config.py                 # Validates pipeline_config.yaml schema and registry coverage
```

---

## Implementation Phases

### Phase 1: Infrastructure Setup (1-2 days)

1. Provision Azure Event Hubs namespace (Standard tier)
2. Provision Azure Storage Account
3. Create Azure Function App (Python, Consumption or Premium plan)
4. Configure Netherite in `host.json`
5. Set up Application Insights
6. Verify Netherite connectivity with a hello-world durable function

### Phase 2: Configuration and Registries (1-2 days)

1. Create `pipeline_config.yaml` with one simple test pipeline (2-3 steps, no HITL)
2. Implement `shared/config.py` — YAML loading, pipeline lookup, PERSONA_NAMES
3. Implement `shared/agent_registry.py` with placeholder agents (echo functions)
4. Implement `shared/process_registry.py` with placeholder processes (echo functions)
5. Implement `test_config.py` — validate YAML schema, verify all referenced agents/processes exist in registries
6. Install PyYAML dependency

### Phase 3: Persona Entities (2-3 days)

1. Implement `persona_entity.py` with all four operations (handle_task, task_done, get_queue_depth, get_status)
2. Write tests that create an entity, send `handle_task`, verify `get_queue_depth` increments
3. Verify entity auto-creation (signal a new persona name, confirm it exists)

### Phase 4: Generic Pipeline Orchestration — Non-HITL (2-3 days)

1. Implement `run_agents` activity — receives agent list, loops through AGENT_REGISTRY
2. Implement `run_process` activity — receives handler name, calls PROCESS_REGISTRY
3. Implement `pipeline_orchestration.py` — generic loop that reads steps from config, dispatches to correct activity based on step type
4. Implement activity retry policy using `retry_attempts` from config
5. Write tests: run test pipeline end-to-end with placeholder agents/processes, verify step ordering, verify entity counter accuracy

### Phase 5: Dispatcher (2-3 days)

1. Implement `dispatcher_orchestration.py` with load-checking and routing logic, reading `max_queue_depth` from pipeline config
2. Implement HTTP trigger in `dispatcher/__init__.py` — accepts task payload with `pipeline_name`
3. Write tests: route to least-loaded persona, spawn new persona when all full, reject invalid pipeline_name
4. Load test: send burst of tasks, verify personas spawn and distribute correctly

### Phase 6: Monitoring and Alerts (1-2 days)

1. Implement `shared/telemetry.py` with custom metric logging
2. Add `task_id` correlation to all components
3. Add custom metrics to entities, activities, and orchestrations (include step name and type in logs)
4. Configure Application Insights alerts per the alert table above
5. Create Application Insights dashboard

### Phase 7: HITL Extension (2-3 days)

1. Implement `notify_human` activity
2. Implement `approval/__init__.py` HTTP trigger for raising events
3. Extend `pipeline_orchestration.py` to handle `type: "human"` steps — notify, wait_for_external_event, handle approval/rejection/timeout
4. Implement escalation logic (call escalation handler from PROCESS_REGISTRY on timeout)
5. Add a HITL pipeline to `pipeline_config.yaml`
6. Write tests: approval flow, rejection flow, timeout flow

### Phase 8: Real Agent and Process Implementation (Variable)

1. Replace placeholder agents with actual LLM-calling logic in `agents/`
2. Replace placeholder processes with actual integrations in `processes/` (email, ERP, CRM, DB, etc.)
3. Each agent/process receives structured input and returns structured output
4. Handle LLM API errors, rate limiting, and retries within agent code
5. Add agent-level and process-level latency logging
6. Update registries as new agents/processes are added

### Phase 9: Load Testing and Tuning (1-2 days)

1. Simulate realistic load with concurrent task submissions across multiple pipelines
2. Verify persona auto-scaling behavior
3. Tune `max_queue_depth` per pipeline and `partitionCount` based on observed performance
4. Verify checkpoint latency stays under 100ms with Netherite
5. Verify end-to-end task latency meets requirements

---

## Key Design Decisions and Rationale

1. **Durable Functions over Ray:** Client is Azure-native. Durable Functions provide built-in fault tolerance, checkpointing, and HITL support without managing infrastructure (no AKS/KubeRay cluster).

2. **Netherite over default storage:** Reduces checkpoint latency by 10x (from ~200-500ms to ~10-50ms), making the performance comparable to in-memory solutions like Ray.

3. **Batched activities:** Agents within an `agent` step run as plain function calls inside a single activity. Only one checkpoint per step, not per agent. This eliminates 60-80% of checkpoint overhead.

4. **Virtual actors (Durable Entities):** Personas auto-create on first message and cost nothing when idle. No lifecycle management needed.

5. **Sub-orchestrations:** Pipeline runs as a sub-orchestration to keep replay history short and isolated from the dispatcher orchestration.

6. **Correlation IDs:** Every task gets a UUID at the dispatcher for end-to-end tracing across all components in Application Insights.

7. **Configuration-driven pipelines:** Pipelines are defined in YAML, not in code. The pipeline orchestration is generic — it reads steps from config and dispatches to the correct activity. New pipelines (any combination of agents, processes, and human steps) can be created without writing orchestration code.

8. **Three step types (agent, process, human):** Steps are not limited to AI agents. A pipeline can mix LLM calls, normal business processes (email, API, DB), and human checkpoints in any order. The `type` field in config determines routing.

9. **Two registries (agent + process):** Agent functions and process functions are registered separately for clarity. Adding a new agent or process requires only: write the function, add to registry, reference in YAML.

10. **YAML ordering = execution order:** Steps execute top to bottom as defined in YAML. No sequence numbers needed. Python's `yaml.safe_load()` preserves list order.

---

## Future Scope

The following capabilities are NOT part of the initial build. They are documented here for future implementation when concrete use cases arise. The current architecture supports these extensions cleanly without requiring rewrites.

### Parallel Step Type (Fan-Out/Fan-In)

Durable Functions natively supports parallel execution using `context.task_all()`. This enables a fourth step type: `parallel`, where multiple branches run simultaneously and the pipeline waits for all to complete before continuing.

#### How It Would Work

Instead of awaiting each activity sequentially, the orchestration fires multiple activities at once:

```python
# Sequential (current behavior)
result_a = await context.call_activity("run_agents", input_a)
result_b = await context.call_activity("run_process", input_b)

# Parallel (fan-out/fan-in)
task_a = context.call_activity("run_agents", input_a)     # fires immediately
task_b = context.call_activity("run_process", input_b)     # fires immediately
task_c = context.call_activity("run_agents", input_c)      # fires immediately

results = await context.task_all([task_a, task_b, task_c])  # wait for ALL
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

#### Pipeline Orchestration Logic

```
step.type == "parallel"
    → for each branch in step.branches:
        fire call_activity("run_agents" or "run_process") — don't await yet
    → results = await context.task_all(all_branch_tasks)
    → merge results into single output
    → pass merged output to next step
```

#### Step Type Summary (Current + Future)

| Type | Execution | Wait Behavior | Status |
|------|-----------|--------------|--------|
| `agent` | Sequential agents in-memory | Wait for chain to complete | **Current** |
| `process` | Single handler | Wait for handler to complete | **Current** |
| `human` | Notify + pause | Wait for external event | **Current** |
| `parallel` | Multiple branches simultaneously | Wait for ALL branches (fan-out/fan-in) | **Future** |

#### Additional Durable Functions Parallel Primitive

`context.task_any()` — waits for the **first** branch to complete rather than all. Useful for racing strategies or fallback patterns (e.g., try multiple LLM providers, use whichever responds first). This could be exposed as a `type: "race"` step in config.

#### Why Not Now

The sequential design is simpler to debug, monitor, and reason about. Add parallel execution when there is a concrete pipeline where independent steps are causing unnecessary latency by running sequentially.
