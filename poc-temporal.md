# Temporal Python PoC — Phased Implementation Plan

## Status: ALL 5 PHASES COMPLETE (2026-02-10)

All phases built, tested, and verified. Key result: **try/finally WORKS in Temporal** (broken in Durable Functions).

## Context

The Azure Durable Functions PoC (in `poc-orchestrator/`) proved the core orchestration patterns across 4 phases but revealed significant limitations: try/finally broken during replay, race conditions requiring workarounds (atomic try_acquire), entity signal bugs (#497), and verbose replay-guard boilerplate.

This plan builds a **Temporal PoC** (`poc-temporal/`) that replicates the same tests apples-to-apples, proving which limitations disappear with Temporal's async/await model. The centerpiece test: **try/finally works in Temporal** (broken in Durable Functions).

**Setup:** Local-only. `temporal server start-dev` (single binary, no Docker, no AKS). FastAPI for HTTP triggers. Python SDK `temporalio>=1.22.0`.

---

## Project Structure

```
poc-temporal/
├── requirements.txt
├── models/
│   ├── __init__.py
│   └── types.py                  # Shared dataclasses (PersonaState, PipelineInput, etc.)
├── workflows/
│   ├── __init__.py
│   ├── persona_workflow.py       # Long-running PersonaManager (replaces 3 DF entities)
│   ├── pipeline_workflow.py      # Sequential agent pipeline + failure variants
│   └── dispatcher_workflow.py    # Fill-first routing + error handling variants
├── activities/
│   ├── __init__.py
│   └── agents.py                 # agent_a(5s), agent_b(5s), agent_c(5s), agent_fail(2s)
├── api/
│   ├── __init__.py
│   └── server.py                 # FastAPI HTTP triggers (grows each phase)
├── worker/
│   ├── __init__.py
│   └── main.py                   # Worker entry point (boots PersonaManager, registers all)
└── tests/
    └── __init__.py
```

**3 terminals to run:**
1. `temporal server start-dev --db-filename temporal_dev.db`
2. `cd poc-temporal && python -m worker.main`
3. `cd poc-temporal && uvicorn api.server:app --port 8001 --reload`  *(port 8000 was occupied by another app)*

---

## Key Design Decision: Single PersonaManager Workflow

In DF, each persona (Alice/Bob/Carol) is a separate Durable Entity. In Temporal, we use **one long-running workflow** holding all 3 personas' state in a dict:

- `@workflow.update try_acquire(persona)` → atomic check-and-increment (like DF `call_entity("try_acquire")`)
- `@workflow.signal task_done(persona)` → fire-and-forget decrement (like DF `signal_entity("task_done")`)
- `@workflow.query get_all_status()` → instant read, zero network calls (like DF `read_entity_state()` x3)

**Why one workflow?** Fill-first routing becomes an in-memory dict loop — zero network round-trips vs 3 `call_entity` round-trips in DF. Atomicity is guaranteed because the workflow is single-threaded.

**Durability guarantee:** The code *looks* in-memory but every mutation (signal, update) is written to the database first. On crash/restart, the workflow replays from event history, reconstructing the exact same dict state. Same durability as DF entities backed by Azure Storage.

---

## Phase A: PersonaManager + Worker + API Scaffolding

**Goal:** Persona state management with signals, queries, and atomic updates. Equivalent to DF Phase A (entities).

### Files to create
1. **`requirements.txt`** — `temporalio>=1.22.0`, `fastapi>=0.100.0`, `uvicorn>=0.23.0`
2. **`models/types.py`** — Dataclasses: `PersonaState`, `TryAcquireRequest`, `TryAcquireResponse`, `TaskDoneRequest`, `AllPersonaStatus`, `PipelineInput`, `PipelineResult`, `DispatcherInput`. Constants: `MAX_QUEUE_DEPTH=2`, `PERSONA_NAMES=["Alice","Bob","Carol"]`, `TASK_QUEUE="poc-temporal"`, `PERSONA_MANAGER_ID="persona-manager"`
3. **`workflows/persona_workflow.py`** — `PersonaManagerWorkflow`:
   - `__init__`: creates dict of 3 `PersonaState` objects
   - `run()`: `await workflow.wait_condition(lambda: False)` (run forever)
   - `@workflow.update try_acquire(TryAcquireRequest) -> TryAcquireResponse` — if depth < max, increment and return True
   - `@workflow.signal handle_task(str)` — increment queue_depth
   - `@workflow.signal task_done(TaskDoneRequest)` — decrement (min 0), increment total_processed
   - `@workflow.query get_all_status() -> AllPersonaStatus`
   - `@workflow.query get_queue_depth(str) -> int`
4. **`worker/main.py`** — Connect to localhost:7233, start PersonaManager workflow (catch `WorkflowAlreadyStartedError`), run Worker with `workflows=[PersonaManagerWorkflow]`
5. **`api/server.py`** — FastAPI with lifespan handler for Temporal client connection:
   - `GET /api/health` → `{"status": "healthy"}`
   - `GET /api/personas` → query PersonaManager.get_all_status
   - `POST /api/entity/{name}/signal/{operation}` → signal handle_task or task_done

### Verification (curl)
```
GET  /api/health                              → {"status": "healthy"}
GET  /api/personas                            → All zeros
POST /api/entity/Alice/signal/handle_task x3  → Alice depth=3
POST /api/entity/Alice/signal/task_done  x2   → Alice depth=1, processed=2
POST /api/entity/Carol/signal/task_done       → Carol depth=0 (not negative), processed=1
```

### Result: PASSED
All tests verified. Signals, queries, atomic updates, edge cases (negative depth protection) all working.

---

## Phase B: Activities + Pipeline Workflow

**Goal:** Sequential 3-step pipeline with per-step progress tracking. Equivalent to DF Phase B.

### Files to create/modify
1. **`activities/agents.py`** — 4 sync activity functions:
   - `agent_a(str) -> dict`: sleep 5s, return `{"input": payload, "agent_a": "done"}`
   - `agent_b(dict) -> dict`: sleep 5s, return `{**payload, "agent_b": "done"}`
   - `agent_c(dict) -> dict`: sleep 5s, return `{**payload, "agent_c": "done"}`
   - `agent_fail(payload) -> dict`: sleep 2s, raise `RuntimeError`
2. **`workflows/pipeline_workflow.py`** — `PipelineWorkflow`:
   - Steps: agent_a → agent_b → agent_c (each via `workflow.execute_activity` with 30s timeout, no retry)
   - `self._current_status` dict updated before each step
   - `@workflow.query get_status() -> dict` for progress monitoring
3. **Update `worker/main.py`** — Add `PipelineWorkflow` to workflows, activities to activities list, add `ThreadPoolExecutor` for sync activities
4. **Update `api/server.py`** — Add:
   - `POST /api/run-pipeline` → start PipelineWorkflow directly (body: `{task, persona}`)
   - `GET /api/status/{instance_id}` → describe + query + result
   - `GET /api/pipeline-status/{instance_id}` → alias for status

### Verification (curl)
```
POST /api/run-pipeline {"task":"Invoice #301","persona":"Test"}  → 202
GET  /api/pipeline-status/{id}  (poll every 6s)                 → step progresses: agent_a → agent_b → agent_c → COMPLETED
GET  /api/personas                                               → unchanged (pipeline is standalone)
```

### Result: PASSED
Pipeline ran agent_a→agent_b→agent_c with query-based step progress tracking. All 3 agents completed, ~15s total.

---

## Phase C: Dispatcher — Full End-to-End

**Goal:** Fill-first routing with atomic try_acquire, child pipeline, task_done on completion. Equivalent to DF Phase C.

### Files to create/modify
1. **`workflows/dispatcher_workflow.py`** — `DispatcherWorkflow`:
   - ~~Get external handle to PersonaManager via `workflow.get_external_workflow_handle("persona-manager")`~~
   - ~~For each persona: `await persona_handle.execute_update(try_acquire, TryAcquireRequest(name))`~~
   - **BUG DISCOVERED**: `ExternalWorkflowHandle` only supports `signal()` and `cancel()` — NOT `execute_update()` or `query()`. Original plan hung indefinitely.
   - **FIX**: Route updates through async activities that use `activity.client()` to get a full `WorkflowHandle`. Added `try_acquire_persona` and `signal_task_done` activities to `agents.py`.
   - For each persona: `await workflow.execute_activity(try_acquire_persona, {...})`
   - First acquired → start `PipelineWorkflow` as child (`workflow.execute_child_workflow`)
   - On completion → `await workflow.execute_activity(signal_task_done, {...})`
   - All full → return rejection
   - `@workflow.query get_status() -> dict`
2. **Update `worker/main.py`** — Add `DispatcherWorkflow`
3. **Update `api/server.py`** — Add:
   - `POST /api/submit` → start DispatcherWorkflow (body: `{task}`)

### Verification (curl)
```
# Test 1: Single task
POST /api/submit {"task":"Invoice #101"}    → Alice gets it
GET  /api/personas (after ~15s)             → Alice depth=0, processed=1

# Test 2: Concurrent (3 tasks at once)
POST /api/submit {"task":"#201"} &
POST /api/submit {"task":"#202"} &
POST /api/submit {"task":"#203"} &
GET  /api/personas (immediately)            → Alice=2, Bob=1 (fill-first, hard limit)
GET  /api/personas (after ~15s)             → All depth=0, Alice processed=3, Bob processed=1

# Test 3: Capacity full (7 tasks, max=6 total)
POST /api/submit x7                         → 7th returns error="All personas at capacity"
```

### Result: PASSED
- C1: Single task → Alice acquired, pipeline ran, slot released.
- C2: 3 concurrent → Alice=2 (capped at max), Bob=1 (fill-first overflow). All completed, slots released.
- C3: 7 tasks (max=6) → 6 routed (Alice×2, Bob×2, Carol×2), 1 rejected with "All personas at capacity".

### Bug Fix: `workflow.uuid4()` returns UUID object
`workflow.uuid4()[:8]` failed with `TypeError: 'UUID' object is not subscriptable`. Fixed to `str(workflow.uuid4())[:8]`.

---

## Phase D: Error Handling + try/finally Validation

**Goal:** Prove try/finally works in Temporal (broken in DF). This is the centerpiece comparison. Equivalent to DF Phase D + the new try/finally test.

### Files to create/modify
1. **Add to `workflows/pipeline_workflow.py`:**
   - `PipelineWithFailureWorkflow` — agent_a → agent_fail → agent_c with try/except per step, returns structured `{status:"failed", failed_step, error, completed_steps}`
   - `PipelineRawFailureWorkflow` — agent_a → agent_fail → agent_c, NO error handling (throws to parent)
2. **Add to `workflows/dispatcher_workflow.py`:**
   - `DispatcherNoErrorHandlingWorkflow` — uses PipelineRawFailure, no try/catch. Proves slot leak.
   - `DispatcherWithErrorHandlingWorkflow` — uses PipelineWithFailure. No slot leak.
   - `DispatcherWithTryFinallyWorkflow` — **THE KEY TEST**: uses PipelineRawFailure with `try/except/finally`. Finally block signals task_done. **This works in Temporal but causes non-determinism error in DF.**
3. **Update `worker/main.py`** — Register all new workflow classes
4. **Update `api/server.py`** — Add:
   - `POST /api/submit-failure-no-handling` → slot leak test
   - `POST /api/submit-failure-with-handling` → pipeline-catches-error pattern
   - `POST /api/submit-try-finally` → **Temporal advantage test**

### Verification (curl)
```
# Test D1: No error handling → slot leak (same as DF)
POST /api/submit-failure-no-handling {"task":"Fail #1"}
GET  /api/personas (after ~8s)     → Alice depth=1 (LEAKED)

# Test D2: Pipeline catches error → no leak (same pattern as DF)
POST /api/submit-failure-with-handling {"task":"Fail #2"}
GET  /api/personas (after ~8s)     → slot released

# Test D3: try/finally → WORKS in Temporal (BROKEN in DF!)
POST /api/submit-try-finally {"task":"TryFinally #1"}
GET  /api/status/{id} (after ~8s)  → COMPLETED, try_finally_worked=true, error captured
GET  /api/personas                 → slot released via finally block
```

### Phase D Comparison Table (the money shot)

| Test | Durable Functions | Temporal |
|------|:-:|:-:|
| No error handling (pipeline throws) | Slot LEAKED | Slot LEAKED |
| Pipeline catches own errors | Slot released | Slot released |
| **try/finally in dispatcher** | **NON-DETERMINISM ERROR** | **WORKS** |

### Result: PASSED
- D1: No error handling → dispatcher FAILED, Alice depth=1 (LEAKED). Same as DF.
- D2: Pipeline catches errors → COMPLETED, `{status:"failed", failed_step:"agent_fail", completed_steps:["agent_a"]}`. Slot released.
- D3: **try/finally → WORKS!** COMPLETED with `try_finally_worked: true`, `pipeline_error: "Child Workflow execution failed"`. Finally block signaled task_done, slot released. This is the exact pattern that causes non-determinism error in DF.

---

## Phase E: Human-in-the-Loop (HITL)

**Goal:** Pipeline pauses for human approval, resumes on signal, escalates on timeout. Proves Temporal handles HITL with standard Python patterns (no special timer APIs).

### Files to create/modify
1. **`activities/agents.py`** — Add:
   - `notify_human(dict) -> dict`: logs approval URL, sleeps 1s (stub), returns `{"notified": True}`
   - `notify_escalation(dict) -> dict`: logs escalation, sleeps 1s (stub), returns `{"escalated": True}`
2. **`workflows/pipeline_workflow.py`** — Add `PipelineWithHITLWorkflow`:
   - Steps: agent_a → **wait for human approval** → agent_b → agent_c
   - `self._approval_result = None` (init)
   - `@workflow.signal approve(dict)` — sets `self._approval_result = {"approved": True/False, "comments": "..."}`
   - In `run()`:
     - After agent_a, call `notify_human` activity
     - Set status to `{"step": "human_approval", "status": "waiting_for_human"}`
     - Wait with timeout: `await workflow.wait_condition(lambda: self._approval_result is not None, timeout=timedelta(seconds=60))`
     - On `TimeoutError` → call `notify_escalation` activity, set status `"escalated"`
     - On approval → continue to agent_b, agent_c
     - On rejection → return `{status: "rejected", reason: comments}`
   - `@workflow.query get_status() -> dict` — returns current status including `waiting_for_human`
3. **`workflows/dispatcher_workflow.py`** — Add `DispatcherWithHITLWorkflow`:
   - Same fill-first routing as DispatcherWorkflow
   - Starts `PipelineWithHITLWorkflow` as child workflow
   - Signals task_done on completion (same pattern)
4. **Update `worker/main.py`** — Register new workflow + activities
5. **Update `api/server.py`** — Add:
   - `POST /api/submit-hitl` → start DispatcherWithHITLWorkflow (body: `{task}`)
   - `POST /api/approval/{workflow_id}` → signal the **pipeline** child workflow with approve/reject (body: `{approved: true/false, comments: "..."}`)
   - `GET /api/pending-approvals` → list running workflows where query returns `status=waiting_for_human`

### Verification (curl)
```
# Test E1: Approval flow
POST /api/submit-hitl {"task":"Invoice #401"}                → 202, get dispatcher_id
GET  /api/status/{dispatcher_id}                             → running, has pipeline_instance_id
GET  /api/pipeline-status/{pipeline_id}                      → status=waiting_for_human
POST /api/approval/{pipeline_id} {"approved":true}           → signaled
GET  /api/pipeline-status/{pipeline_id} (after ~10s)         → COMPLETED
GET  /api/personas                                           → slot released

# Test E2: Rejection flow
POST /api/submit-hitl {"task":"Invoice #402"}
GET  /api/pipeline-status/{pipeline_id}                      → waiting_for_human
POST /api/approval/{pipeline_id} {"approved":false,"comments":"Bad data"}
GET  /api/status/{dispatcher_id} (after ~2s)                 → COMPLETED, result.status="rejected"
GET  /api/personas                                           → slot released

# Test E3: Timeout + escalation (wait >60s without approving)
POST /api/submit-hitl {"task":"Invoice #403"}
# ...wait 65 seconds...
GET  /api/pipeline-status/{pipeline_id}                      → status=escalated
GET  /api/status/{dispatcher_id} (after escalation)          → COMPLETED, result has escalation info
GET  /api/personas                                           → slot released
```

### Phase E Comparison Table

| Aspect | Durable Functions | Temporal |
|--------|:-:|:-:|
| Wait for human | `task_any([wait_for_external_event(), create_timer()])` | `await workflow.wait_condition(..., timeout=...)` |
| Timeout handling | Manual timer + check which task won | Standard Python `TimeoutError` |
| Send approval | `client.raise_event(id, "event_name", data)` | `handle.signal(Workflow.approve, data)` |
| Current time | Must use `context.current_utc_datetime` (not `datetime.utcnow()`) | Automatic via `workflow.now()` |
| Cleanup on timeout | try/finally **broken** in DF | try/finally **works** |
| Code complexity | ~30 lines of careful orchestration plumbing | ~10 lines of standard Python |

### Result: PASSED
- E1: Approval flow → agent_a ran, pipeline paused at `waiting_for_human`, `/api/pending-approvals` listed it, approved via signal, agent_b + agent_c ran, COMPLETED with all 4 steps. Slot released.
- E2: Rejection flow → pipeline paused, rejected with `{"approved":false, "comments":"Bad data - wrong vendor"}`, COMPLETED with `status:"rejected"`, only `completed_steps:["agent_a"]`. Slot released.
- E3: Timeout escalation → pipeline paused, waited 60s with no action, `asyncio.TimeoutError` caught, `notify_escalation` called, COMPLETED with `status:"escalated", reason:"approval_timeout"`. Slot released.

---

## Full Endpoint Mapping (DF ↔ Temporal)

| Endpoint | DF (port 7071) | Temporal (port 8001) |
|----------|:-:|:-:|
| `GET /api/health` | Phase A | Phase A |
| `GET /api/personas` | Phase A | Phase A |
| `POST /api/entity/{name}/signal/{op}` | Phase A | Phase A |
| `POST /api/run-pipeline` | Phase B | Phase B |
| `GET /api/status/{id}` | Phase B | Phase B |
| `GET /api/pipeline-status/{id}` | Phase B | Phase B |
| `POST /api/submit` | Phase C | Phase C |
| `POST /api/submit-failure-no-handling` | Phase D | Phase D |
| `POST /api/submit-failure-with-handling` | Phase D | Phase D |
| **`POST /api/submit-try-finally`** | **N/A (broken)** | **Phase D** |
| `POST /api/submit-hitl` | Phase 7 (full build) | Phase E |
| `POST /api/approval/{id}` | Phase 7 (full build) | Phase E |
| `GET /api/pending-approvals` | Phase 8 (UI) | Phase E |

---

## Prerequisites

1. **Temporal CLI** installed (`temporal server start-dev` available) — installed via `winget install Temporal.TemporalCLI`
2. **Python >= 3.10** with venv
3. `pip install temporalio fastapi uvicorn`
4. No Docker, no Azurite, no Azure account needed

---

## Bugs & Learnings During Implementation

1. **ExternalWorkflowHandle limitation**: `workflow.get_external_workflow_handle()` returns a handle that only supports `signal()` and `cancel()` — NOT `execute_update()` or `query()`. Must route atomic operations through async activities using `activity.client()`.
2. **`workflow.uuid4()` returns UUID object**: Not a string. Must use `str(workflow.uuid4())[:8]` for slicing.
3. **Port 8000 conflict**: Another FastAPI app was running on 8000. Switched to 8001.
4. **`temporal` CLI not on PATH**: Installed via winget but not in bash PATH. Full path: `C:\Users\SujitSarkar\AppData\Local\Microsoft\WinGet\Packages\Temporal.TemporalCLI_Microsoft.Winget.Source_8wekyb3d8bbwe\temporal.exe`.
5. **`asyncio.TimeoutError` for HITL**: `workflow.wait_condition(..., timeout=...)` raises standard `asyncio.TimeoutError` — no special Temporal exception type needed.

---

## Final Comparison: Durable Functions vs Temporal

| Aspect | Azure Durable Functions | Temporal |
|--------|:-:|:-:|
| **try/finally with async ops** | **BROKEN** (non-determinism error) | **WORKS** (standard Python) |
| Entity/state management | 3 separate entities, 3 network calls | 1 workflow, in-memory dict |
| Atomic operations | `call_entity` (single-threaded) | `@workflow.update` (single-threaded) |
| Progress monitoring | `set_custom_status` (limited) | `@workflow.query` (rich, real-time) |
| HITL wait pattern | `task_any([event, timer])` + manual check | `workflow.wait_condition(timeout=)` |
| HITL timeout handling | Manual timer race logic | Standard `asyncio.TimeoutError` |
| Error in finally block | Non-determinism crash | Works correctly |
| Local dev setup | Docker + Azurite + `func start` | Single binary `temporal server start-dev` |
| Code complexity | Replay guards, context managers, boilerplate | Standard Python async/await |
| SDK maturity | Bug #497 (fixed in 1.5.0), try/finally broken | No equivalent bugs found |

### Workflow/Activity Count Summary

| Component | Count |
|-----------|:-----:|
| Workflows | 9 (PersonaManager, Pipeline×3, PipelineHITL, Dispatcher×4, DispatcherHITL) |
| Activities | 8 (agent_a/b/c, agent_fail, try_acquire, signal_task_done, notify_human, notify_escalation) |
| API Endpoints | 13 (health, personas, signal, run-pipeline, status×2, submit, submit-failure×2, submit-try-finally, submit-hitl, approval, pending-approvals) |
