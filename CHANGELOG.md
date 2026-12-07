# Changelog

Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
Versioning: [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

---

## [0.3.0] — 2026-12-06

**A definition or run that dropped branches now fails instead** (#4). A
`FlowDefinition` with a node that has more than one unconditional outgoing edge raises
`ValueError` when built, and a run with several enabled edges after a node fails
instead of taking the first. Such flows never ran their other branches; they now say
so. **`timeout_seconds` is now enforced** (#6): a flow that sets it on a node or the
definition can now time out where it ran to completion before. Under the README's
Compatibility rules, these changes to which nodes run make the next release a minor
(0.3.0).

### Fixed

- **#6: `timeout_seconds` was never enforced.** `FlowNode.timeout_seconds` and
  `FlowDefinition.timeout_seconds` were stored and never read, so a handler ran as long
  as it liked. Now:
  - **Node:** the handler call is wrapped in `asyncio.wait_for`. Running over raises
    `TimeoutError("node 'a' timed out after 5s")` into the normal retry path.
  - **Flow:** a wall-clock budget from `run.created_at`, including time spent
    waiting. It is checked before each node and also bounds the node's own timeout.
    Running out fails the run with `flow 'x' exceeded its timeout of 60s (at node
    'b')`, and is not retried.

  A waiting run is checked only when it resumes, and a handler that never awaits
  can't be interrupted.

- **#4: only the first enabled outgoing edge ran; other branches were dropped.**
  `FlowDefinition.next_nodes()` returned every enabled successor, and the executor took
  `[0]` in two places (the normal and the WAIT path), so a fan-out ran one branch and
  reported `completed`. A run follows one path, and now never drops a branch:
  - `FlowDefinition` refuses a node with more than one unconditional outgoing edge;
  - the new `FlowDefinition.next_node()` returns the single successor or raises when
    several edges are enabled;
  - both executor paths go through one helper, which fails the run with
    `node 'a': 2 outgoing edges are enabled (b, c); exactly one may be`.

  Real fan-out (parallel branches with joins) is not supported.

- **#7: rehydration dropped a wait's `correlation_id`.** `FlowRun` saved the event type
  (`waiting_for`) but not the correlation ID, so `FlowRehydrator` re-registered the wait
  under the bare type. After a restart, **any** event of that type resumed the run;
  for example, order 2's approval shipped order 1. `FlowRun` now has a
  `waiting_correlation_id` field (last, defaulting to `None`). The executor sets it when
  a run waits and `resume()` clears it. The executor and the rehydrator now register a
  wait through one function, `register_wait`, built from those saved fields.
  - **A `FlowRunStore` of your own must persist the new field**, or its rehydrated
    waits keep matching any event of the type.
  - Runs that were already waiting before the upgrade have no saved correlation ID,
    so they rehydrate as before.
  - The README's rehydration example passes `correlation_id` to `notify_event` now:
    it only worked without one because of this bug.

- **#9: a handler returning `None` was re-run as a failure.** The state merge
  (`run.state.update(result)`) was inside the retried `try`, so `None` raised
  `TypeError` there. The handler, which had succeeded, ran again up to `max_retries`
  (4 times by default), repeating its side effects. The run then failed with
  `'NoneType' object is not iterable`, an error that named neither the node nor the
  cause. Now only `handler.execute()` is retried:
  - `None` means no state change, and the run continues;
  - a mapping is merged as before;
  - anything else fails the node once, with no retry, and the error
    `Handler '<id>' for node '<node>' returned <type>; execute() must return a dict
    or None`.

  A handler that returned a list of key/value pairs used to work by accident, since
  `dict.update` accepts one; it now fails. The protocol always specified a dict, and
  `NodeHandler.execute` is now typed `-> Optional[dict]`.

- **#5: a scheduled step called from inside a running event loop stranded the run.**
  The step ran its node with `asyncio.new_event_loop().run_until_complete(...)`, which
  can't run inside another loop; the error was only logged, the run stayed `running`
  with nothing scheduled, and the coroutine was never awaited. Now the step checks for
  a running loop first: it marks the run `failed` with an error naming the fix, and
  raises `RuntimeError` to the caller, before creating the coroutine. From an async
  worker, run it with `await asyncio.to_thread(step)`, as the README now shows. Calling
  it from synchronous code is unchanged. Contributed by @PandaHUN777 (#11).

### Removed

- **#10: the `[persistence]` extra.** It installed `sqlalchemy`, which no module in
  `nodus_flow` imports: there is no SQL store, only `InMemoryRunStore` and your own
  `FlowRunStore`. `pip install "nodus-flow[persistence]"` now warns that the extra
  doesn't exist and installs the package without it, so no install breaks.

### Added

- **#8: the event that resumes a run can carry a payload.** Before, nothing passed
  data from the event to the run: `notify_event` took none, `resume()` took none, and
  the rehydrator called `resume_fn(run_id)`, so a run could learn *that* an approval
  fired but not who approved it. Now:
  - `SchedulerEngine.notify_event(event_type, correlation_id=None, *, payload=None)`
    takes a mapping and passes it to each callback that takes an argument. It raises
    `TypeError` for a non-mapping, before any waiter is removed;
  - `FlowExecutor.resume(run_id, definition, payload=None)` merges it into
    `run.state` before the next node runs;
  - `FlowRehydrator` passes it to `resume_fn` as the keyword `payload`, when
    `resume_fn` has one.

  Existing callbacks keep working: a `wait_for_event` callback that takes no argument,
  or a `resume_fn` that takes only the run ID, is called as before, with a warning
  when a payload had to be dropped.

- **`py.typed`.** The package already had type hints, but without this marker mypy
  and other type checkers ignored them in an installed copy.
- **PyPI metadata.** Adds classifiers (Python 3.11–3.13, `Framework :: AsyncIO`,
  `Typing :: Typed`), keywords, and Changelog and Issues links. `license` is now the
  SPDX expression `"MIT"` rather than the deprecated `{ text = ... }` table.
- **README: "Compatibility".** Lists what code relies on (the public names and the
  alias's re-exports, execution semantics, `FlowStatus` and stored state) and which
  changes break them.

### Changed

- **SECURITY: 0.1.x (the old `nodus-workflow` name) is no longer supported.** Fixes
  go into `nodus-flow`, and `pip install nodus-workflow` installs it.

---

## [0.2.0] — 2026-08-26

Renamed. No functional change: every type, signature and behaviour is identical
to 0.1.0.

### Changed

- **The distribution is now `nodus-flow`, and the Python package is
  `nodus_flow`.** Update imports: `from nodus_workflow import ...` becomes
  `from nodus_flow import ...`.

  Published as `nodus-workflow`, the name read as *"the Nodus workflow
  implementation"* — and it is not. The engine behind the Nodus `workflow`
  keyword ships inside `nodus-lang` as `nodus_lang_workflow` and is not
  separately installable; this library is an independent asyncio DAG runner
  whose design came from aindy-runtime, sharing no code with nodus-lang and not
  depending on it.

  That collision caused a documented failure, not a hypothetical one: a
  source-level architecture audit of Nodus attributed this package's
  architecture to the language core, concluded the project had *"forked its own
  thesis"*, and made resolving it its top recommendation. It entered Nodus's
  governance record as a confirmed finding and stood for months. The auditor
  never read the PyPI metadata, so better `summary` text would not have reached
  them — only the name would. Tracked as
  [nodus-lang#483](https://github.com/Masterplanner25/Nodus/issues/483).

- **`nodus-workflow` remains installable and now depends on `nodus-flow`**, so
  existing installs keep working. It receives no further releases, and its
  project page states what it is not.

- **README and CONTRIBUTING naming notes corrected.** Both said the in-tree
  package was `nodus_workflow` at `src/nodus_workflow/`. That path was renamed
  to `src/nodus_lang_workflow/` on 2026-05-31, so the only disambiguation this
  repo carried named the very collision that rename removed.

---

## [0.1.0] — 2026-05-31

Initial release.

### Added

*Corrected 2026-12-05 to match the code that shipped. The code is unchanged
since this release (0.2.0 only renamed the modules); the entry as first written
named fields, signatures and a storage option that the code does not have.*

- **`WorkflowWaitSignal(event_type, correlation_id=None)`** — raise inside a
  handler's `execute()` to suspend the run.

- **`NodeHandler`** — protocol: an object with `async execute(context: dict) -> dict`.

- **`FlowNode`** — one node. Fields: `id`, `handler_id`, `config` (dict),
  optional `max_retries`, optional `timeout_seconds`.

- **`FlowEdge`** — directed edge. Fields: `source_id`, `target_id`, optional
  `condition` (a state key; the edge is followed when `state.get(condition)` is
  truthy).

- **`FlowDefinition`** — the graph. Fields: `name`, `nodes`, `edges`,
  `max_retries` (default 3), `timeout_seconds`, `initial_node_id`.

- **`FlowStatus`** — string constants: `PENDING`, `RUNNING`, `WAITING`,
  `EXECUTING`, `COMPLETED`, `FAILED`, and `TERMINAL`.

- **`FlowRun`** — run state. Fields: `id` (UUID), `flow_name`, `user_id`,
  `status`, `state` (dict), `current_node`, `waiting_for`, `trace_id`, `error`,
  `created_at`, `updated_at`, `completed_at`. `transition()`, `is_terminal`.

- **`FlowRunStore`** — protocol: `save`, `get`, `list_waiting`, `delete`.

- **`InMemoryRunStore`** — thread-safe dict-backed `FlowRunStore`.

- **`SchedulerEngine`** — priority-queue scheduler.
  `schedule(run_id, handler, *, priority)`, `pop()`, `queue_depth()`,
  `wait_for_event(run_id, event_type, callback, *, correlation_id)`,
  `notify_event(event_type, correlation_id=None)`, `is_waiting()`,
  `cancel_wait(run_id)`, `mark_rehydration_complete()`. Thread-safe. Priority:
  `"high"` > `"normal"` > `"low"`.

- **`FlowExecutor(scheduler, *, run_store=None, handler_registry=None)`** —
  `register_handler(id, handler)`, `start(definition, initial_state, user_id)`
  -> run ID, `resume(run_id, definition)`.

- **`FlowRehydrator(run_store, scheduler, resume_fn)`** — re-registers
  `WAITING` runs from the store with the scheduler after a process restart.
  `rehydrate()` returns the count.

- **17 tests** in `tests/test_workflow.py`.

- **No required dependencies** — pure stdlib. The optional `[persistence]`
  extra installs `sqlalchemy>=2.0.0`, which no module uses; the only store
  shipped is `InMemoryRunStore`.

[0.3.0]: https://github.com/Masterplanner25/nodus-flow/releases/tag/v0.3.0
[0.2.0]: https://github.com/Masterplanner25/nodus-flow/releases/tag/v0.2.0
[0.1.0]: https://pypi.org/project/nodus-workflow/0.1.0/
