# nodus-flow

> **Status:** v0.3.0. Renamed from `nodus-workflow` at v0.2.0. See [Naming](#naming).

**A standalone asyncio DAG runner with WAIT/RESUME, priority scheduling and
rehydration.** Define a graph of nodes and edges, run it one node at a time
through a priority-queued scheduler that your code drains, suspend a run on an
event, and rehydrate WAITING runs after a process restart. No required external
dependencies — pure stdlib.

## Naming

**This is not the engine behind the Nodus `workflow` keyword.** That engine
ships inside `nodus-lang` and is not separately installable:

```
workflow build {
    step compile { ... }
    step test after compile { ... }
}
```

If that is what you are looking for, `pip install nodus-lang` — nothing on this
page will run it.

`nodus-flow` is a Python library with its own vocabulary (`FlowDefinition`,
`FlowNode`, `FlowRun`, `FlowExecutor`) and its own execution model. It shares no
code with nodus-lang and does not depend on it. Its design came from
aindy-runtime rather than from Nodus, which is why it reads like a second
workflow engine — it is one, for a different host.

**Why the rename.** Published as `nodus-workflow`, the name read as "the Nodus
workflow implementation" and misled a source-level architecture audit of Nodus
into reporting that the project had "forked its own thesis" — a wrong
top-priority finding that reached the governance record and stood for months.
The name was the whole cause: the auditor never read the PyPI metadata, and an
earlier rename of the *import* name had not reached them either. Tracked as
[nodus-lang#483](https://github.com/Masterplanner25/Nodus/issues/483).

`pip install nodus-workflow` still works and now installs this package, but the
old name is deprecated and will not receive releases.

---

## Install

```bash
pip install nodus-flow
```

---

## What it provides

| Component | Purpose |
|---|---|
| `FlowDefinition` | The graph: `name`, `nodes`, `edges`, `max_retries` (default 3), `timeout_seconds`, `initial_node_id` |
| `FlowNode` | One node: `id`, `handler_id`, `config` (dict), optional `max_retries` and `timeout_seconds` |
| `FlowEdge` | Directed edge: `source_id`, `target_id`, optional `condition` (a state key; followed when `state.get(condition)` is truthy) |
| `FlowRun` / `FlowStatus` | Run state; `FlowStatus` holds the status strings (`"running"`, `"waiting"`, ...) |
| `FlowRunStore` / `InMemoryRunStore` | Store protocol (`save`, `get`, `list_waiting`, `delete`) and its thread-safe in-memory implementation, the only one shipped |
| `SchedulerEngine` | Priority queue (high/normal/low) of callables + WAIT/RESUME registrations |
| `FlowExecutor` | `register_handler()`, `start()`, `resume()`; each scheduled item runs one node |
| `FlowRehydrator` | Re-registers WAITING runs from a store after a process restart |
| `WorkflowWaitSignal` | Raise inside a handler to suspend the run |

---

## Quick start

```python
from nodus_flow import (
    FlowDefinition, FlowNode, FlowEdge, FlowExecutor,
    InMemoryRunStore, SchedulerEngine,
)

# A handler is an object with `async def execute(self, context) -> dict`.
# The returned dict is merged into the run's state.
class FetchData:
    async def execute(self, ctx):
        return {"data": "fetched"}

class ProcessData:
    async def execute(self, ctx):
        # The run's state is spread into the context, next to run_id, node_id, ...
        return {"processed": ctx["data"].upper()}

flow = FlowDefinition(
    name="my-pipeline",
    nodes=[
        FlowNode(id="fetch",   handler_id="fetch_data"),
        FlowNode(id="process", handler_id="process_data"),
    ],
    edges=[
        FlowEdge(source_id="fetch", target_id="process"),
    ],
)

store = InMemoryRunStore()
scheduler = SchedulerEngine()
executor = FlowExecutor(scheduler, run_store=store)
executor.register_handler("fetch_data",   FetchData())
executor.register_handler("process_data", ProcessData())

run_id = executor.start(flow, initial_state={}, user_id="u1")  # schedules; runs nothing

# Each scheduled item runs one node and schedules the next. Drain the queue
# from synchronous code: each item runs its node on a fresh event loop.
while (item := scheduler.pop()) is not None:
    _, step = item
    step()

run = store.get(run_id)
print(run.status, run.state)
```

```text
completed {'data': 'fetched', 'processed': 'FETCHED'}
```

How execution works, as the code stands:

- **`start()` returns the run ID and runs nothing.** Your code pops items from the
  scheduler and calls them. There is no built-in worker loop.
- **Call a popped item from synchronous code.** It runs the node in its own
  event loop. From an async worker, use `await asyncio.to_thread(step)` instead
  of calling `step()` directly. A direct call inside a running loop raises
  `RuntimeError` and records the run as `failed` before invoking the node.
- **A handler must have an `execute` method.** A bare `async def` function is not
  called as one; the executor calls `handler.execute(context)`.
- **What a handler returns:** a dict is merged into the run's state; `None` means
  no change. Anything else fails the node once, with an error naming the node and
  the type, and is not retried. Through 0.2.0 a `None` return was retried as a
  failure, so the handler ran 4 times and the run failed with `'NoneType' object
  is not iterable` (#9).
- **One path, not a fan-out, and a branch is never silently dropped.** After a
  node, exactly one outgoing edge may be enabled (no condition, or a condition key
  that is truthy in the run's state):
  - a node with **more than one unconditional** outgoing edge is refused when the
    `FlowDefinition` is built (`ValueError`);
  - if **several edges are enabled** at run time, the run fails with an error
    naming the node and the targets. This includes an unconditional edge next to a
    conditional one whose condition holds, so give a "default" branch its own
    condition;
  - **no enabled edge** ends the run (`completed`).

  The same rule applies when a node waits. Through 0.2.0 the executor followed the
  first enabled edge and dropped the rest, and the run still reported `completed`
  (#4).
- **An exception from a handler retries** by re-scheduling the node, up to the
  node's `max_retries` or else the flow's (default 3); the count is kept in
  `state["_retry_count"]`. Only the handler call is retried, never the
  executor's own bookkeeping.
- **Timeouts are enforced:**
  - **`FlowNode.timeout_seconds`** limits one call to the node's handler. Running
    over raises `TimeoutError("node 'a' timed out after 5s")`, which goes through the
    retry path above, like any handler exception.
  - **`FlowDefinition.timeout_seconds`** is the run's wall-clock budget, counted from
    `run.created_at` and **including time spent waiting for an event**. Before each
    node, a used-up budget fails the run (`flow 'x' exceeded its timeout of 60s (at
    node 'b')`). A node also gets no more than the time left, and running out of the
    flow's time there fails the run without a retry.
  - There is no background timer: a waiting run is checked only when it resumes.
  - A handler that blocks without awaiting can't be interrupted. Timeouts cancel at
    the handler's next `await`.

  Through 0.2.0 neither field was read (#6).

---

## WAIT/RESUME semantics

```python
from nodus_flow import WorkflowWaitSignal

class AskApproval:
    async def execute(self, ctx):
        raise WorkflowWaitSignal("approval.granted", correlation_id=ctx["run_id"])

class Ship:
    async def execute(self, ctx):
        return {"shipped": True}

approval_flow = FlowDefinition(
    name="approval",
    nodes=[FlowNode(id="ask", handler_id="ask"), FlowNode(id="ship", handler_id="ship")],
    edges=[FlowEdge(source_id="ask", target_id="ship")],
)
executor.register_handler("ask", AskApproval())
executor.register_handler("ship", Ship())

def drain():
    while (item := scheduler.pop()) is not None:
        item[1]()

run_id = executor.start(approval_flow, initial_state={}, user_id="u1")
drain()
run = store.get(run_id)
print(run.status, run.waiting_for, run.current_node)

# Later, when the event fires. With a correlation_id, pass the same one.
# The payload is merged into the run's state before the next node runs.
scheduler.notify_event("approval.granted", correlation_id=run_id,
                       payload={"approver": "alice"})
drain()
print(store.get(run_id).status, store.get(run_id).state)
```

```text
waiting approval.granted ship
completed {'approver': 'alice', 'shipped': True}
```

When a handler raises `WorkflowWaitSignal(event_type, correlation_id=None)`, the
run becomes `WAITING`, its `current_node` moves past the waiting node, and the
executor registers it with the scheduler. `scheduler.notify_event(event_type,
correlation_id)` fires the registered callback, which calls
`executor.resume(run_id, definition, payload)` and re-schedules the run. A wait
registered with a `correlation_id` is woken only by a `notify_event` that passes the
same `correlation_id`.

**The event can carry data:** `notify_event(..., payload={...})` takes a mapping,
and `resume()` merges it into the run's state, so the next node sees it in its
context. A payload that isn't a mapping raises `TypeError` before any run is woken.
Callbacks you register yourself with `scheduler.wait_for_event` receive the payload
if they take one argument; a callback that takes none is still called, and a warning
says the payload was dropped. Through 0.2.0 an event could carry no data (#8).

---

## SchedulerEngine

```python
from nodus_flow import SchedulerEngine

sched = SchedulerEngine()
ran = []

# schedule(run_id, handler, *, priority="normal"); priority is high / normal / low
sched.schedule("run-a", lambda: ran.append("a"), priority="low")
sched.schedule("run-b", lambda: ran.append("b"), priority="high")

run_id, handler = sched.pop()   # highest priority first; None when empty
print(run_id)
handler()

# WAIT/RESUME: the callback runs synchronously inside notify_event
sched.wait_for_event("run-c", "approval.granted", lambda: ran.append("c"))
print(sched.notify_event("approval.granted"))   # number of callbacks fired
print(sched.cancel_wait("run-c"))               # False: already woken
print(ran)
```

```text
run-b
1
False
['b', 'c']
```

---

## FlowRehydrator

```python
from nodus_flow import FlowRehydrator

# A run parks on an event, and the process restarts: the store survives
# (with a persistent FlowRunStore), the scheduler's registrations do not.
parked_id = executor.start(approval_flow, initial_state={}, user_id="u1")
drain()

scheduler = SchedulerEngine()
executor = FlowExecutor(scheduler, run_store=store)
executor.register_handler("ask", AskApproval())
executor.register_handler("ship", Ship())

# On startup: re-register every WAITING run in the store.
# resume_fn(run_id) is called when the run's event fires.
rehydrator = FlowRehydrator(
    store,
    scheduler,
    resume_fn=lambda rid, payload=None: executor.resume(rid, approval_flow, payload),
)
print(rehydrator.rehydrate())   # number of runs re-registered

scheduler.notify_event("approval.granted", correlation_id=parked_id)
drain()
print(store.get(parked_id).status)
```

```text
1
completed
```

`resume_fn` receives the event's payload as the keyword `payload` when it has a
parameter of that name (or `**kwargs`). A `resume_fn` that takes only the run ID
still works, but a payload sent to its run is dropped with a warning.

`InMemoryRunStore` does not survive a restart; rehydration needs a `FlowRunStore`
of your own that does. None ships with this package. A rehydrated wait is
re-registered exactly as it was: under its event type **and** the `correlation_id`
it was waiting with (saved on the run as `waiting_correlation_id`), so only the
matching event resumes it. A store of your own must save that field along with the
others, or rehydrated waits will match any event of the type. Through 0.2.0 the
correlation ID wasn't saved: after a restart, any event of the type resumed the
run, such as one order's approval resuming another order's run (#7).

---

## FlowStatus transitions

What `FlowExecutor` writes:

```
start() ............................ RUNNING
a node starts ...................... EXECUTING
node done, next node scheduled ..... RUNNING
node done, no next node ............ COMPLETED
handler raised WorkflowWaitSignal .. WAITING  -> resume() -> EXECUTING
handler raised, retries left ....... RUNNING  (node re-scheduled)
handler raised, no retries left .... FAILED   (also: unknown node or handler_id)
```

`PENDING` is a new `FlowRun`'s default; the executor never saves a run in it.

---

## Compatibility

What code depends on:
- **The public names**: `FlowDefinition`, `FlowNode`, `FlowEdge`, `FlowRun`,
  `FlowStatus`, `FlowExecutor`, `SchedulerEngine`, `FlowRehydrator`,
  `InMemoryRunStore`, the handler protocol (`async def execute(self, context) ->
  dict`) and their constructor keywords. The deprecated `nodus_workflow` alias
  re-exports all of them, and its submodules (`nodus_workflow.run`, ...).
- **Execution semantics**: which nodes run after which, how a returned dict
  merges into the run's state, retries, and WAIT/RESUME.
- **`FlowStatus` values and stored run state**, which a run store persists and a
  rehydrated run is read back from.

**What counts as breaking:**

| Change | Effect on existing code | Kind |
|---|---|---|
| A public name, keyword or `FlowStatus` value removed or renamed | Imports, constructors or stored runs break | Breaking |
| A submodule the alias re-exports removed | `from nodus_workflow.<sub> import ...` breaks | Breaking |
| Which nodes run, or what a handler's return does to state | Runs take a different path or end differently | Breaking (behaviour) |
| What a waiting run needs to resume | Stored waits resume differently | Breaking (behaviour) |
| A new optional keyword, field or name | None | Compatible |

Before 1.0, a compatible change takes a patch release and a breaking change a
minor release (0.x → 0.x+1). A breaking change's CHANGELOG entry opens by saying
what breaks. The alias (`packaging/nodus-workflow-shim/`) gets a release only if
its `nodus-flow` floor or its warning must change.

---

## Design

- **No required dependencies.** Pure stdlib (`asyncio`, `threading`, `heapq`,
  `dataclasses`, `datetime`, `uuid`). There is no SQL store: `InMemoryRunStore`
  is the only one shipped, and any class satisfying `FlowRunStore` works. Through
  0.2.0 a `[persistence]` extra installed `sqlalchemy` although nothing used it
  (#10); asking pip for it now warns that the extra doesn't exist and installs the
  package without it.
- **Protocol-based handlers.** Any object with
  `async def execute(self, context: dict) -> dict` satisfies `NodeHandler`.
- **Thread-safe.** `SchedulerEngine` and `InMemoryRunStore` use `threading.Lock`.
- **Separate from nodus-lang.** No nodus-lang import required — use it
  standalone or inside any Python application. See [Naming](#naming) for what
  this does *not* do.

---

## Development

```bash
pip install -e ".[dev]"
pytest tests/ -q
```

---

## License

MIT — see [LICENSE](LICENSE).
