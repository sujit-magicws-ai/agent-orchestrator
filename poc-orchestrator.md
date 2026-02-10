# Multi-Agent Orchestrator — PoC

## Goal

Prove the core concept: a dispatcher orchestration routes tasks to named persona entities using fill-first strategy, runs a pipeline via sub-orchestration, and activities execute as plain functions. Also validate that `set_custom_status()` works for monitoring through sub-orchestrations, and confirm the `signal_entity` bug (#497) in sub-orchestrators so we can de-risk the V2 workaround. Everything is hardcoded. No YAML config, no HITL, no registries.

---

## Tech Stack

- Azure Functions Python v2 programming model
- Azure Durable Functions SDK (`azure-functions-durable >= 1.2.9`)
- Local dev: Azurite (Azure Storage emulator)
- No external dependencies beyond the above

---

## What to Build

7 components. That's it.

### 1. Persona Entity

A Durable Entity that tracks a counter. Hardcode 3 personas: Alice, Bob, Carol. Max queue depth: 2.

Operations:
- `try_acquire` — **atomic check-and-increment**: if `queue_depth < MAX_QUEUE_DEPTH`, increment and return `True`; otherwise return `False`. This prevents the race condition where concurrent dispatchers see stale depths and route to the same persona.
- `handle_task` — increment counter (kept for direct testing via `/api/entity/.../signal/handle_task`, not used by dispatcher)
- `task_done` — decrement counter (min 0), increment total_processed
- `get_queue_depth` — return counter
- `get_status` — return full state dict

```python
# State: {"persona": "Alice", "queue_depth": 0, "total_processed": 0}
# Entity ID is the persona name string ("Alice", "Bob", "Carol")
```

> **Key PoC finding — atomic try_acquire:** The original design used separate `call_entity("get_queue_depth")` + `signal_entity("handle_task")`. Testing revealed a race condition: concurrent dispatchers all saw stale depth=0 and routed to the same persona, exceeding max_queue_depth (Alice got 3 tasks when max was 2). The fix combines check-and-increment into a single `call_entity("try_acquire")`. Since entities are single-threaded, this is atomic — no two dispatchers can claim the same slot. Tested with 3 concurrent submits: Alice=2 (capped at max), Bob=1 (overflow). Hard limit enforced.

### 2. Dispatcher Orchestration

A Durable Orchestration triggered by HTTP. Does this:

1. Receive task payload from HTTP trigger (just a string like "Invoice #101")
2. Iterate through `["Alice", "Bob", "Carol"]` **in order**
3. For each, call `call_entity(id, "try_acquire")` — atomic check-and-increment
4. If `try_acquire` returns `True` → persona acquired, stop looking
5. If nobody has room (all return `False`) → return error
6. `call_sub_orchestrator("pipeline_orchestration", input)` and **wait**
7. When pipeline returns, `signal_entity(chosen, "task_done")` to decrement
8. Return result

> **Why try_acquire instead of get_queue_depth + signal_entity:** See the race condition note in the Persona Entity section above. The original two-step approach allowed concurrent dispatchers to exceed max_queue_depth. The atomic try_acquire eliminates this.

Input to sub-orchestration:
```json
{"task": "Invoice #101", "persona": "Alice"}
```

### 3. Pipeline Sub-Orchestration

A Durable Orchestration that runs 3 hardcoded activities in sequence. Sets `custom_status` before each step so we can validate monitoring visibility from outside the sub-orchestration.

```python
input_data = context.get_input()
task = input_data["task"]
persona = input_data["persona"]

context.set_custom_status({"step": "agent_a", "status": "running", "persona": persona})
result = yield context.call_activity("agent_a", task)

context.set_custom_status({"step": "agent_b", "status": "running", "persona": persona})
result = yield context.call_activity("agent_b", result)

context.set_custom_status({"step": "agent_c", "status": "running", "persona": persona})
result = yield context.call_activity("agent_c", result)

context.set_custom_status({"step": "done", "status": "completed", "persona": persona})
return result
```

No loops, no config, no conditionals. The `set_custom_status()` calls prove that the monitoring pattern works through sub-orchestrations — the full build depends on this for the UI's live step-by-step progress view.

**Important discovery to validate:** The parent dispatcher's `get_status()` does NOT expose the child sub-orchestration's `custom_status`. You must query the sub-orchestration instance directly by its instance ID. Test 5 below validates this.

### 4. Pipeline Sub-Orchestration — Bug #497 Variant

A second pipeline sub-orchestration that is identical to the one above but adds a `signal_entity` call at the end. This exists solely to **confirm bug #497 is still present** and validate the workaround.

```python
# pipeline_with_signal — THE BUGGY VERSION (for testing only)
input_data = context.get_input()
task = input_data["task"]
persona = input_data["persona"]

result = yield context.call_activity("agent_a", task)
result = yield context.call_activity("agent_b", result)
result = yield context.call_activity("agent_c", result)

# This signal_entity call is expected to HANG the sub-orchestration (bug #497)
entity_id = df.EntityId("persona_entity", persona)
context.signal_entity(entity_id, "task_done")

return result
```

Also add a workaround variant that uses `call_entity` instead:

```python
# pipeline_with_call_entity — THE WORKAROUND VERSION
# ... same as above but replace signal_entity with:
yield context.call_entity(entity_id, "task_done")
# This should complete successfully
```

These are test-only orchestrations. The real dispatcher always signals from the parent (never the child). But confirming the bug exists protects us from someone accidentally moving the signal into the pipeline later.

### 5. Three Activities

Three activity functions. Each one just prints and returns. Add a `time.sleep(5)` to simulate work so we can test concurrent load.

```python
# agent_a
def agent_a(input):
    print(f"Agent A processing: {input}")
    time.sleep(5)
    return {"input": input, "agent_a": "done"}

# agent_b
def agent_b(input):
    print(f"Agent B processing: {input}")
    time.sleep(5)
    return {**input, "agent_b": "done"}

# agent_c
def agent_c(input):
    print(f"Agent C processing: {input}")
    time.sleep(5)
    return {**input, "agent_c": "done"}
```

### 6. HTTP Triggers (Entry Points)

Built incrementally across phases. Full list:

**Phase A — Entity testing:**
- `GET /api/health` — health check
- `GET /api/personas` — read all 3 persona entity states (for verifying counters)
- `POST /api/entity/{name}/signal/{operation}` — directly signal any entity by name and operation. Test helper for exercising entities without the dispatcher

**Phase B — Pipeline testing:**
- `POST /api/run-pipeline` — starts pipeline sub-orchestration directly (bypasses dispatcher). Body: `{"task": "Invoice #101", "persona": "TestPersona"}`
- `GET /api/status/{instance_id}` — check orchestration status (works for both dispatcher and pipeline instances)
- `GET /api/pipeline-status/{instance_id}` — alias for status, named distinctly for clarity when querying sub-orchestrations

**Phase C — Full flow:**
- `POST /api/submit` — starts dispatcher orchestration. Body: `{"task": "Invoice #101"}`. Returns instance ID

**Phase D — Bug testing:**
- `POST /api/submit-bug-test` — starts a dispatcher variant that uses `pipeline_with_signal` (the buggy version). For Test 6 only
- `POST /api/submit-workaround-test` — starts a dispatcher variant that uses `pipeline_with_call_entity` (the workaround version). For Test 7 only

### 7. Pipeline Status Endpoint

`GET /api/pipeline-status/{instance_id}` — queries the **sub-orchestration** instance directly (not the parent dispatcher).

This is needed because the parent dispatcher's `get_status()` does NOT include the child's `custom_status`. The full build's monitoring UI will need to query pipeline instances by their instance ID (`pipeline-{task_id}`) to show step-by-step progress. This endpoint proves that pattern works.

---

## File Structure

```
poc-orchestrator/
├── function_app.py           # DFApp entry point, registers all blueprints
├── host.json                 # Default storage provider config
├── local.settings.json       # Azurite connection
├── requirements.txt          # azure-functions, azure-functions-durable
│
├── entities/
│   └── persona_entity.py     # Entity: try_acquire, handle_task, task_done, get_queue_depth, get_status
│
├── orchestrations/
│   ├── dispatcher.py         # Dispatcher: try_acquire → sub-orch → task_done
│   ├── pipeline.py           # Pipeline: agent_a → agent_b → agent_c (with custom_status)
│   └── pipeline_bug_test.py  # Bug #497 test variants (signal_entity + call_entity workaround)
│
├── activities/
│   └── agents.py             # agent_a, agent_b, agent_c (print + sleep)
│
└── triggers/
    └── http_triggers.py      # Phase A: GET /api/health, GET /api/personas,
                              #          POST /api/entity/{name}/signal/{op}
                              # Phase B: POST /api/run-pipeline, GET /api/status/{id},
                              #          GET /api/pipeline-status/{id}
                              # Phase C: POST /api/submit
                              # Phase D: POST /api/submit-bug-test,
                              #          POST /api/submit-workaround-test
```

---

## Configuration Files

### host.json
```json
{
  "version": "2.0",
  "extensions": {
    "durableTask": {
      "storageProvider": {
        "connectionStringName": "AzureWebJobsStorage"
      }
    }
  },
  "extensionBundle": {
    "id": "Microsoft.Azure.Functions.ExtensionBundle",
    "version": "[4.*, 5.0.0)"
  }
}
```

### local.settings.json
```json
{
  "IsEncrypted": false,
  "Values": {
    "FUNCTIONS_WORKER_RUNTIME": "python",
    "AzureWebJobsStorage": "UseDevelopmentStorage=true"
  }
}
```

### requirements.txt
```
azure-functions
azure-functions-durable>=1.2.9
```

---

## Hardcoded Constants

Put these directly in the code, no config file:

```python
PERSONA_NAMES = ["Alice", "Bob", "Carol"]
MAX_QUEUE_DEPTH = 2
```

---

## Build Phases

Build and test in 4 phases. Each phase produces a working, testable system — do not move to the next phase until all tests in the current phase pass.

### Phase A: Scaffolding + Entity + Direct Entity Testing

**What to build:**
- `host.json`, `local.settings.json`, `requirements.txt`
- `function_app.py` — DFApp entry point with health check
- `entities/persona_entity.py` — entity with all 3 operations (`handle_task`, `task_done`, `get_queue_depth`)
- `triggers/http_triggers.py` — only these endpoints for now:
  - `GET /api/health` — health check
  - `GET /api/personas` — reads all 3 persona entity states
  - `POST /api/entity/{name}/signal/{operation}` — directly signal any entity (test helper)
- Register entity blueprint + triggers in `function_app.py`
- Empty `__init__.py` files for all packages

**What to test:**
```bash
# 1. Health check
curl http://localhost:7071/api/health
# → {"status": "healthy"}

# 2. Signal Alice with handle_task 3 times
curl -X POST http://localhost:7071/api/entity/Alice/signal/handle_task
curl -X POST http://localhost:7071/api/entity/Alice/signal/handle_task
curl -X POST http://localhost:7071/api/entity/Alice/signal/handle_task

# 3. Check personas — Alice should be at 3
curl http://localhost:7071/api/personas
# → Alice: queue_depth=3, Bob: queue_depth=0, Carol: queue_depth=0

# 4. Signal Alice with task_done twice
curl -X POST http://localhost:7071/api/entity/Alice/signal/task_done
curl -X POST http://localhost:7071/api/entity/Alice/signal/task_done

# 5. Check again — Alice at 1, total_processed=2
curl http://localhost:7071/api/personas
# → Alice: queue_depth=1, total_processed=2

# 6. Signal Bob (never used) — verify auto-creation
curl -X POST http://localhost:7071/api/entity/Bob/signal/handle_task
curl http://localhost:7071/api/personas
# → Bob: queue_depth=1 (auto-created on first signal)
```

**What this proves:** Entities work. State persists. Auto-creation works. `max(0, ...)` guard works. The entity test helper (`/api/entity/...`) lets us exercise entities independently of the dispatcher — useful for debugging later phases.

**Exit criteria:** All 6 test steps above produce expected results.

---

### Phase B: Activities + Pipeline Sub-Orchestration

**What to build:**
- `activities/agents.py` — `agent_a`, `agent_b`, `agent_c` (print + 5s sleep)
- `orchestrations/pipeline.py` — pipeline sub-orchestration with `set_custom_status()` before each step
- Add to `triggers/http_triggers.py`:
  - `POST /api/run-pipeline` — starts `pipeline_orchestration` directly (bypasses dispatcher). Body: `{"task": "Invoice #101", "persona": "TestPersona"}`
  - `GET /api/status/{instance_id}` — check any orchestration status
  - `GET /api/pipeline-status/{instance_id}` — check status of pipeline sub-orchestration (same as `/api/status` but named distinctly for clarity in later phases)
- Register activity + pipeline blueprints in `function_app.py`

**What to test:**
```bash
# 1. Start pipeline directly (no dispatcher, no entity)
RESULT=$(curl -s -X POST http://localhost:7071/api/run-pipeline \
  -H "Content-Type: application/json" \
  -d '{"task": "Invoice #301", "persona": "TestPersona"}')
INSTANCE_ID=$(echo $RESULT | jq -r '.id')

# 2. Poll status — should see custom_status progressing
#    Poll every 3 seconds during the ~15s execution
curl http://localhost:7071/api/pipeline-status/$INSTANCE_ID
# → custom_status: {"step": "agent_a", "status": "running", "persona": "TestPersona"}
#    (wait 5s)
curl http://localhost:7071/api/pipeline-status/$INSTANCE_ID
# → custom_status: {"step": "agent_b", "status": "running", ...}
#    (wait 5s)
curl http://localhost:7071/api/pipeline-status/$INSTANCE_ID
# → custom_status: {"step": "agent_c", "status": "running", ...}
#    (wait 5s)
curl http://localhost:7071/api/pipeline-status/$INSTANCE_ID
# → runtimeStatus: "Completed", custom_status: {"step": "done", "status": "completed", ...}

# 3. Verify final output contains all 3 agent results
#    output should have agent_a: "done", agent_b: "done", agent_c: "done"
```

**What this proves:** Activities chain correctly. `set_custom_status()` provides live step progress. The pipeline runs as an independent orchestration — no dependency on the dispatcher or entities.

**Exit criteria:** Pipeline completes in ~15s. Custom status shows each step in sequence. Final output contains all 3 agent results.

---

### Phase C: Dispatcher — Full End-to-End Flow

**What to build:**
- `orchestrations/dispatcher.py` — full dispatcher orchestration (atomic try_acquire → sub-orchestration → signal task_done)
- Add to `triggers/http_triggers.py`:
  - `POST /api/submit` — starts dispatcher orchestration. Body: `{"task": "Invoice #101"}`
- Register dispatcher blueprint in `function_app.py`

**What to test:** Run Tests 1 through 5 from the "How to Test" section below.

- **Test 1** — single task end-to-end, entity counter returns to 0
- **Test 2** — persona status readout
- **Test 3** — fill Alice (depth 2), overflow to Bob
- **Test 4** — all 3 personas full, 7th task rejected
- **Test 5** — custom status: confirm parent dispatcher does NOT expose child pipeline's `custom_status`. Confirm pipeline queried directly DOES show step progress.

**What this proves:** Fill-first routing. Auto-creation of persona entities. Queue depth increment/decrement lifecycle across the full dispatcher → entity → pipeline → entity flow. Concurrent pipelines on different personas. Capacity enforcement. Monitoring pattern for sub-orchestrations.

**Exit criteria:** All 5 tests pass. After all tasks complete, all persona `queue_depth` values return to 0 and `total_processed` counts match.

---

### Phase D: Bug #497 Validation

**What to build:**
- `orchestrations/pipeline_bug_test.py` — two variant orchestrations + two dispatcher variants:
  - `pipeline_with_signal` — uses `signal_entity` at the end (originally expected to hang)
  - `pipeline_with_call_entity` — uses `call_entity` at the end (expected to work)
  - `dispatcher_bug_test` — routes via `try_acquire`, calls `pipeline_with_signal`, does NOT signal `task_done` from parent
  - `dispatcher_workaround_test` — routes via `try_acquire`, calls `pipeline_with_call_entity`, does NOT signal `task_done` from parent
- Add to `triggers/http_triggers.py`:
  - `POST /api/submit-bug-test` — starts `dispatcher_bug_test`
  - `POST /api/submit-workaround-test` — starts `dispatcher_workaround_test`
- Register bug test blueprints in `function_app.py`

**What to test:** Run Tests 6 and 7 from the "How to Test" section below.

- **Test 6** — submit via `/api/submit-bug-test`. Originally expected to hang, but see results below.
- **Test 7** — submit via `/api/submit-workaround-test`. Expected to complete normally.

**PoC Result (azure-functions-durable v1.5.0):**

Both Test 6 and Test 7 **completed normally**. `signal_entity` in a sub-orchestration did NOT hang. Entity `queue_depth` decremented correctly in both variants.

**Bug #497 is fixed in practice**, though the [GitHub issue](https://github.com/Azure/azure-functions-durable-python/issues/497) remains open (P2, last activity June 2025). The fix was likely a side-effect of other SDK changes and was never explicitly documented.

**Decision: Keep V2 architecture (all signals in parent dispatcher) as default.** Rationale:
1. The fix is undocumented — could silently regress in a future SDK release
2. Parent-signals-entity is a cleaner separation of concerns
3. If we ever *need* to signal from a sub-orchestration, we now know it works

---

### Phase Summary

| Phase | Builds | Tests | Key Proof |
|-------|--------|-------|-----------|
| **A** | Entity + health + test helpers | Signal entity directly, check state | Entities work, auto-create, state persists |
| **B** | Activities + pipeline sub-orchestration | Run pipeline directly (no dispatcher) | Activity chaining, `set_custom_status()` |
| **C** | Dispatcher + full wiring | Tests 1-5 (single, concurrent, capacity, monitoring) | End-to-end flow, load balancing, monitoring pattern |
| **D** | Bug #497 test variants | Tests 6-7 (signal_entity vs call_entity) | De-risk the V2 architecture's biggest assumption |

Each phase adds one layer. If any phase fails, you can debug it in isolation without the complexity of later layers.

---

## How to Test

### Test 1: Single task
```bash
curl -X POST http://localhost:7071/api/submit \
  -H "Content-Type: application/json" \
  -d '{"task": "Invoice #101"}'
```
Expected: Returns instance ID. After ~15 seconds (3 activities × 5s sleep), status shows Completed. Alice queue_depth returns to 0.

### Test 2: Check personas
```bash
curl http://localhost:7071/api/personas
```
Expected: Shows Alice, Bob, Carol with their current queue depths.

### Test 3: Fill Alice then spawn Bob
Send 3 tasks rapidly (within 1 second):
```bash
curl -X POST http://localhost:7071/api/submit -d '{"task": "Invoice #101"}' &
curl -X POST http://localhost:7071/api/submit -d '{"task": "Invoice #102"}' &
curl -X POST http://localhost:7071/api/submit -d '{"task": "Invoice #103"}' &
```
Expected: 
- Check `/api/personas` immediately
- Alice: queue_depth = 2 (full, got first two tasks)
- Bob: queue_depth = 1 (got third task, just born)
- Carol: queue_depth = 0 (not needed)

### Test 4: Capacity full
Send 7 tasks rapidly (3 personas × 2 depth = 6 max):
```bash
for i in {1..7}; do
  curl -X POST http://localhost:7071/api/submit -d "{\"task\": \"Invoice #$i\"}" &
done
```
Expected: First 6 succeed. 7th returns error (all personas full).

### Test 5: Custom status visibility through sub-orchestrations
Submit a task and immediately poll the pipeline sub-orchestration's status:
```bash
# Submit and capture the dispatcher instance ID
DISPATCHER_ID=$(curl -s -X POST http://localhost:7071/api/submit \
  -H "Content-Type: application/json" \
  -d '{"task": "Invoice #201"}' | jq -r '.id')

# The pipeline sub-orchestration instance ID follows the pattern set by the dispatcher.
# Check the dispatcher status first to find the sub-orchestration ID:
curl http://localhost:7071/api/status/$DISPATCHER_ID

# Then poll the pipeline sub-orchestration directly (every 2 seconds):
# Replace PIPELINE_ID with the sub-orchestration instance ID from above
curl http://localhost:7071/api/pipeline-status/$PIPELINE_ID
```
Expected:
- The **dispatcher's** `custom_status` is `null` or its own status — it does NOT contain the pipeline's step progress
- The **pipeline's** `custom_status` shows `{"step": "agent_a", "status": "running"}`, then changes to `agent_b`, `agent_c`, then `done`
- This confirms: the full build's monitoring UI must query pipeline instances directly by their instance ID, not the parent dispatcher

### Test 6: signal_entity in sub-orchestration (bug #497)
```bash
curl -X POST http://localhost:7071/api/submit-bug-test \
  -H "Content-Type: application/json" \
  -d '{"task": "Bug test #1"}'
```
Original expectation: pipeline hangs. **Actual result (SDK v1.5.0): completes normally.**

### Test 7: call_entity in sub-orchestration (workaround)
```bash
curl -X POST http://localhost:7071/api/submit-workaround-test \
  -H "Content-Type: application/json" \
  -d '{"task": "Workaround test #1"}'
```
Expected and actual: completes normally. `call_entity` always worked in sub-orchestrations.

> **Result:** Both variants complete. Bug #497 is fixed in SDK v1.5.0 (though the GitHub issue remains open). See the "PoC Findings" section below for the full analysis and architectural recommendation.

---

## What This PoC Proves

1. **Fill-first routing** — Alice fills before Bob is created
2. **Auto-creation** — Bob entity springs into existence on first signal
3. **Persona counters** — increment/decrement lifecycle works correctly
4. **Sub-orchestration** — dispatcher waits for pipeline, resumes on completion
5. **Sequential activities** — agent_a → agent_b → agent_c chain works
6. **Concurrent pipelines** — multiple tasks run simultaneously on different personas
7. **Capacity limit (hard lock)** — system correctly rejects when all personas are full. Atomic `try_acquire` guarantees no persona exceeds max_queue_depth even under concurrent load
8. **Custom status for monitoring** — `set_custom_status()` in sub-orchestrations provides live step progress, and the monitoring pattern (query sub-orchestration directly, not parent) is validated
9. **Bug #497 fixed (SDK v1.5.0)** — `signal_entity` in sub-orchestrations works. V2 architecture still recommended but no longer strictly required.

---

## PoC Findings

### Finding 1: Atomic try_acquire — Race Condition Fix

**Problem:** The original dispatcher design used two separate steps — `call_entity("get_queue_depth")` to read the count, then `signal_entity("handle_task")` to increment. Under concurrent load, all dispatchers read the same stale depth (e.g., 0) before any `signal_entity` was processed, routing all tasks to the same persona and exceeding `max_queue_depth`.

**Fix:** Combined check-and-increment into a single `call_entity("try_acquire")`. The entity checks `depth < max`, increments if there's room, and returns `True/False`. Because entities are single-threaded (mailbox pattern), this is atomic — no two dispatchers can claim the same slot.

**Test result:** 3 concurrent submits → Alice=2 (capped at max), Bob=1 (overflow). Hard limit enforced.

### Finding 2: Bug #497 — signal_entity in Sub-Orchestrations

**Background:** [GitHub issue #497](https://github.com/Azure/azure-functions-durable-python/issues/497) reported that `signal_entity` inside a sub-orchestration hangs indefinitely, preventing the sub-orchestration from completing. The issue was filed against an older SDK version and remains open (P2 priority, last activity June 2025).

**PoC test result (SDK v1.5.0):** Both `signal_entity` and `call_entity` complete normally inside sub-orchestrations. The bug is fixed in practice but not officially documented.

**Why this matters — orchestration vs sub-orchestration signaling:**

In our architecture, there are two places where entity signals could happen:

```
Orchestration (dispatcher)          Sub-orchestration (pipeline)
┌──────────────────────┐            ┌──────────────────────┐
│ try_acquire (entity)  │            │ agent_a (activity)   │
│ start pipeline ──────────────────→│ agent_b (activity)   │
│                       │            │ agent_c (activity)   │
│ ← wait ──────────────────────────←│                      │
│ task_done (entity)    │            │                      │
└──────────────────────┘            └──────────────────────┘
         Option A:                           Option B:
   Signal from parent               Signal from child
   (current V2 design)              (was blocked by bug)
```

**Option A (parent signals — current design):** The dispatcher owns the full lifecycle. It acquires the slot via `try_acquire`, starts the pipeline, waits for completion, then signals `task_done`. The pipeline is a pure processing unit — it runs activities and returns results, knowing nothing about entities or load balancing.

**Option B (child signals — now possible):** The pipeline itself signals `task_done` at the end. The dispatcher just fires-and-forgets. This is simpler — fewer moving parts in the parent — but the pipeline now has knowledge of the entity layer.

**When you might want Option B:**
- **Self-contained pipelines** that manage their own cleanup, especially if the same pipeline can be triggered by different parents (dispatcher, manual trigger, scheduled trigger). Each parent would otherwise need to duplicate the `task_done` logic.
- **Early release** — a pipeline could signal `task_done` after the core work is done but before cleanup steps (logging, archival), freeing the persona slot sooner.
- **Error-aware cleanup** — the pipeline can conditionally signal different operations based on whether the work succeeded or failed (e.g., `task_done` on success, `task_failed` on error), while the parent would only know "it completed."

**Recommendation for full build:** Keep Option A (parent signals). The pipeline stays a pure processor with no entity coupling. If the undocumented fix regresses in a future SDK version, Option A is unaffected. Use Option B only if a concrete use case demands it.

### Finding 4: Error Handling — try/finally Does Not Work, Pipeline Must Own Errors

**Problem:** If a pipeline sub-orchestration throws an exception (e.g., an activity fails), the parent dispatcher fails too. The code after `call_sub_orchestrator` never runs, so `signal_entity("task_done")` never fires. This leaks the persona slot permanently — `queue_depth` stays incremented forever.

**Failed fix — try/finally:** The natural Python approach is `try/finally` around the `yield call_sub_orchestrator(...)`:

```python
try:
    result = yield context.call_sub_orchestrator("pipeline_orchestration", ...)
except Exception:
    ...
finally:
    context.signal_entity(entity_id, "task_done")  # Always decrement
```

This **does not work** in Durable Functions Python. The replay engine detects the `signal_entity` in the `finally` block as a non-deterministic task — it was scheduled during the exception path but not during normal replay. The orchestration fails with: *"Non-Deterministic workflow detected: A previous execution scheduled a send event task... but the current replay execution hasn't (yet?) scheduled this task."*

This is a fundamental limitation of `yield`-based generator orchestrations. The replay mechanism requires deterministic task scheduling, and exception handling changes the execution path.

**Correct pattern — pipeline owns error handling:**

```python
# PIPELINE (catches its own errors, never throws)
try:
    result = yield context.call_activity("agent_a", task)
    result = yield context.call_activity("agent_b", result)
    return {"status": "success", "result": result}
except Exception as e:
    return {"status": "failed", "error": str(e), "failed_step": current_step}

# DISPATCHER (always gets a result, never an exception)
result = yield context.call_sub_orchestrator("pipeline_orchestration", ...)
context.signal_entity(entity_id, "task_done")  # ALWAYS runs
```

The pipeline catches activity failures internally and returns a structured error result. The dispatcher always receives a result (never an exception), so `task_done` always fires. No slot leak.

**Test results:**

| Approach | Dispatcher status | task_done fires | Slot leak |
|---|---|---|---|
| No error handling (pipeline throws) | Failed | No | **Yes** |
| try/finally in dispatcher | Failed (non-determinism) | No | **Yes** |
| **Pipeline catches own errors** | **Completed** | **Yes** | **No** |

**Confirmed test trace** (pipeline with agent_a → agent_fail → agent_c):

```
t=0s   Dispatcher: try_acquire(Alice) → True       Alice depth: 0 → 1
t=0s   Pipeline starts agent_a
t=5s   agent_a completes                           completed_steps: [agent_a]
t=5s   Pipeline starts agent_fail
t=7s   agent_fail THROWS RuntimeError
t=7s   Pipeline catches exception internally
       → custom_status: {step: agent_fail, status: failed, step_number: 2}
       → returns {status: failed, failed_step: agent_fail, completed_steps: [agent_a]}
t=7s   Dispatcher receives result (NOT exception)
       → signal_entity(Alice, task_done)            Alice depth: 1 → 0
       → custom_status: {status: failed, persona: Alice, failed_step: agent_fail}
       → returns with pipeline_result
t=7s   Dispatcher: Completed                       total_processed incremented
```

**What each layer sees on failure:**

| Layer | runtime_status | custom_status | output |
|---|---|---|---|
| **Dispatcher** | Completed | `{status: "failed", persona: "Alice", failed_step: "agent_fail"}` | Full result with `pipeline_result.status: "failed"` |
| **Pipeline** | Completed | `{step: "agent_fail", status: "failed", step_number: 2, total_steps: 3}` | `{status: "failed", failed_step: "agent_fail", completed_steps: ["agent_a"]}` |
| **Entity (Alice)** | N/A | N/A | queue_depth: 0 (slot released), total_processed: incremented |

The monitoring UI can show exactly which step failed and which steps completed. The persona slot is always released.

**Impact on full build:** Every pipeline orchestration in the full system must wrap its activity calls in try/except. This is not optional — without it, any activity failure permanently leaks a persona slot. The full build's Phase 4 (Pipeline Orchestration) must implement this pattern from the start.

**Test endpoints added:**
- `POST /api/submit-failure-no-handling` — proves the slot leak (pipeline throws, task_done never fires)
- `POST /api/submit-failure-with-handling` — proves the fix (pipeline catches errors, task_done always fires)

### Finding 3: Monitoring Pattern — Parent vs Child custom_status

The parent dispatcher's `get_status()` does NOT include the child pipeline's `custom_status`. To show step-by-step progress in the monitoring UI, you must query the pipeline sub-orchestration directly by its instance ID (`pipeline-{task_id}`).

This means the monitoring UI needs two-level queries:
1. Query dispatcher → get `pipeline_instance_id` from `custom_status`
2. Query pipeline → get `step`, `step_number`, `total_steps` from `custom_status`

---

## What This PoC Does NOT Include

- YAML pipeline config (hardcoded instead)
- HITL / human approval steps
- Agent/process registries
- Monitoring UI
- Application Insights telemetry
- Retry policies
- Netherite storage backend
- Real agent logic (LLM calls)

All of the above are layered on top of this foundation in the full architecture.
