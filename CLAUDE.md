# nodus-flow — Claude instructions

## What this is, and where it sits

A standalone asyncio DAG runner: `FlowDefinition` / `FlowNode` / `FlowEdge`, `FlowRun`
and `FlowStatus`, `SchedulerEngine` (priority queue with WAIT/RESUME), `FlowExecutor`,
`FlowRehydrator`, `InMemoryRunStore`. Python package `nodus_flow`, published to **PyPI**
as `nodus-flow`. The GitHub repo is `Masterplanner25/nodus-flow`; **this directory is
still named `nodus-workflow`**.

- **It is not the engine behind the Nodus `workflow` keyword.** That ships inside
  nodus-lang as `src/nodus_lang_workflow/` and is not separately installable. This
  library's design came from aindy-runtime; it shares no code with nodus-lang.
- It does **not** depend on nodus-lang (`dependencies = []`, stdlib only) and is not a
  registered dependent: nodus-lang's release gates do not run this suite.
- `nodus-sdk`'s `[workflow]` extra depends on `nodus-flow>=0.2.0`.
- Working notes: `docs/ecosystem/COMPANION_REPOS.md` § nodus-flow in the language repo
  (`C:\dev\Coding Language`).

## The rename (nodus-lang #483) — read before touching names

**Published as `nodus-workflow` until 0.2.0.** The old name read as "the Nodus workflow
implementation" and misled a source-level audit of Nodus into a wrong top-priority
finding that stood in the governance record for months. The auditor never read the PyPI
metadata, so only the name could fix it. The language repo's
`COMPANION_LIBRARY_CONTRACT.md` §8b now forbids naming a package after a construct it
does not implement; this rename is where that rule came from.

- `packaging/nodus-workflow-shim/` builds the **old distribution name**, `nodus-workflow`,
  as a deprecation alias: it depends on `nodus-flow>=0.2.0`, and its `nodus_workflow`
  module re-exports `nodus_flow` and warns once with `DeprecationWarning`. It registers
  each submodule in `sys.modules` so `from nodus_workflow.run import FlowStatus` (the
  old README's spelling) keeps working. It receives no further releases.
- Do not rename this directory casually: the language repo's docs and registries name
  `C:\dev\nodus-workflow`.
- Keep the "not the `workflow` keyword" disclaimer in README, CONTRIBUTING, `llms.txt`
  and the package description. It is the fix, not boilerplate.

## Running and testing

```powershell
cd C:\dev\nodus-workflow
& "C:/dev/Coding Language/.venv/Scripts/python.exe" -m pytest -q
```

Run it **from the repo root**: pytest puts the root on the path, and that is how
`nodus_flow` is found. The language repo's `.venv` still holds an **editable install of
the pre-rename `nodus-workflow` 0.1.0** pointing at this directory, which no longer
contains a `nodus_workflow` package, so `import nodus_flow` and `import nodus_workflow`
both fail outside this directory. For a real install: `pip install -e ".[dev]"`. The
shim has no tests.

Ruff is not configured and not clean (unused imports, one `E702` in the tests); it is
not a gate.

**CI** (`.github/workflows/ci.yml`, since 2026-12-06) has one job, **`test`**, the
required status check on `main` (branches up to date, applied to admins). It runs:
- pytest on Python 3.11, 3.12 and 3.13, the versions the classifiers list;
- builds **both** distributions, `nodus-flow` and the shim, into `dist/`, and runs
  `twine check` on all four files;
- `.github/wheel_smoke.py`, from `/tmp`, against both wheels installed in one venv
  (nodus-flow first, so the shim's floor is met by this build). It checks:
  - **nodus-flow:** `py.typed` and `LICENSE` ship, there are no runtime dependencies,
    and the README quick start ends `completed` with the documented state;
  - **the shim, its only check:** one `DeprecationWarning`, the re-exports, and
    `from nodus_workflow.run import FlowStatus`.

If the job is renamed, the protection rule has to change with it. There is no
`dependents` job: nodus-sdk only checks that the module imports.

CONTRIBUTING's invariants are the real constraints: `SchedulerEngine` and
`InMemoryRunStore` stay thread-safe, `WorkflowWaitSignal` is raised only inside a
`NodeHandler.execute()`, no required dependencies.

**There is no SQL store.** No module in `nodus_flow` imports SQLAlchemy; the only
store is `InMemoryRunStore`. A `[persistence]` extra that installed `sqlalchemy` anyway
was removed after 0.2.0 (#10), and `tests/test_extras.py` fails if an extra installs
something nothing imports. Do not document a SQL store that does not exist.

## Version: two packages

- `nodus-flow`: `pyproject.toml` (`version =`) only. No `__version__`, no test pins it.
  README and `llms.txt` also state the current version in prose (their status lines).
- `nodus-workflow` shim: `packaging/nodus-workflow-shim/pyproject.toml`, and its
  `nodus-flow>=` floor.

## Release

1. `CHANGELOG.md` `[Unreleased]` → `[X.Y.Z] — date`; bump `pyproject.toml` (and the
   README / `llms.txt` status lines).
2. Run the suite. PR to `main` and merge it (`main` requires a PR).
3. Clear `dist/`, then `python -m build` from a clean tree and
   `python -m twine check dist/*`.
4. `python -m twine upload dist/nodus_flow-X.Y.Z*` (account-scoped token in
   `~/.pypirc`). **Never write a token into any file in any repo.**
5. Tag `vX.Y.Z` and create the GitHub release **only after** the upload succeeds.
6. `pip install nodus-flow==X.Y.Z` in a fresh venv to confirm. PyPI's JSON API and simple
   index lag for minutes after an upload; that is not a failed upload.

The shim is built from its own directory (`packaging/nodus-workflow-shim/`) and only
needs a release if its floor or warning must change.

## Repo mechanics

- **Default branch is `main`, and it requires a PR.** Branch, PR, the user merges.
  Commit with the `Co-Authored-By: Claude <model you are running> <noreply@anthropic.com>`
  trailer.
- A commit or PR body with `fix`/`close`/`resolve` before `#N` closes issue N on merge,
  even after "not". `#483` here means nodus-lang's issue; write `nodus-lang#483`.
- `CHANGELOG.md` entries go in `[Unreleased]` in the same PR as the change.
- `Session Handoff Summary.md` at the root is gitignored: local notes on where work
  stopped, replaced each session, never committed.
- Write files containing backslashes with the editor tools, not shell heredocs.
