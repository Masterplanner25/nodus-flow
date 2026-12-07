# Contributing to nodus-flow

## Note on naming

`nodus-flow` is **not** the engine behind the Nodus `workflow` keyword. That
engine ships inside `nodus-lang` as `src/nodus_lang_workflow/` and is not
separately installable. This package is an independent asyncio DAG runner whose
design came from aindy-runtime; it shares no code with nodus-lang and does not
depend on it.

It was published as `nodus-workflow` until v0.2.0. The old name misled a
source-level audit of Nodus into a wrong top-priority finding — see
[nodus-lang#483](https://github.com/Masterplanner25/Nodus/issues/483) — which is
why the name changed. `pip install nodus-workflow` still resolves here, but the
old name is deprecated.

## Setup

```bash
git clone https://github.com/Masterplanner25/nodus-flow.git
cd nodus-flow
pip install -e ".[dev]"
```

## Running tests

```bash
pytest tests/ -q
```

## Code style

- Python 3.11+
- No required external dependencies (stdlib only)
- `NodeHandler` is a protocol — handlers satisfy it by structure
- `SchedulerEngine` and `InMemoryRunStore` must remain thread-safe
- `WorkflowWaitSignal` must only be raised inside `NodeHandler.execute()`
- `FlowStatus` transitions must follow: PENDING → RUNNING → WAITING/EXECUTING → COMPLETED/FAILED

## Changing the API or behaviour

Read [Compatibility](README.md#compatibility) in the README before renaming a
public name, changing which nodes run or how a handler's result merges into
state, or changing what a waiting run needs to resume. Stored runs outlive a
release, so a change to `FlowStatus` or the state a run keeps affects runs
already waiting. In the PR, say what existing flows will do differently.

## Submitting changes

`main` is protected. Every change goes through a pull request, including the
maintainer's.

1. Fork the repo, or create a branch from `main`.
2. Add tests for any new behaviour.
3. Add an entry under `## [Unreleased]` in `CHANGELOG.md`, in the same PR.
4. Open a pull request saying what changes and why.
5. CI (`.github/workflows/ci.yml`) runs one job, **`test`**:
   - pytest on Python 3.11, 3.12 and 3.13;
   - builds both distributions, `nodus-flow` and the deprecated `nodus-workflow`
     alias (`packaging/nodus-workflow-shim/`), and checks them with
     `twine check`;
   - installs both wheels and runs `.github/wheel_smoke.py`: the README quick
     start, and the alias's warning and re-exports.

   The PR can merge only when `test` passes and the branch is up to date with
   `main`. Use "Update branch" on the PR if it falls behind.
