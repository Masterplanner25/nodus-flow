"""Smoke-test the installed wheels. Run by CI from /tmp, so the checkout can't
shadow them. Two packages are built from this repo:

- nodus-flow: py.typed and LICENSE ship, nothing is required at runtime, and
  the README quick start runs to the documented output.
- nodus-workflow, the deprecated alias (packaging/nodus-workflow-shim/), which
  has no tests of its own: `import nodus_workflow` warns once with
  DeprecationWarning and re-exports nodus_flow, and `from nodus_workflow.run
  import FlowStatus`, the old README's spelling, still works.
"""
import importlib.metadata
import importlib.resources
import sys
import warnings

import nodus_flow

assert "/tmp/wheel-venv/" in nodus_flow.__file__, nodus_flow.__file__
assert importlib.resources.files("nodus_flow").joinpath("py.typed").is_file(), "py.typed missing"
assert any(f.name == "LICENSE" for f in importlib.metadata.files("nodus-flow")), "LICENSE missing"
requires = [r for r in (importlib.metadata.requires("nodus-flow") or []) if "extra ==" not in r]
assert requires == [], f"runtime dependencies declared: {requires}"

# The README quick start.
from nodus_flow import (  # noqa: E402
    FlowDefinition, FlowEdge, FlowExecutor, FlowNode, InMemoryRunStore, SchedulerEngine,
)


class FetchData:
    async def execute(self, ctx):
        return {"data": "fetched"}


class ProcessData:
    async def execute(self, ctx):
        return {"processed": ctx["data"].upper()}


flow = FlowDefinition(
    name="my-pipeline",
    nodes=[FlowNode(id="fetch", handler_id="fetch_data"),
           FlowNode(id="process", handler_id="process_data")],
    edges=[FlowEdge(source_id="fetch", target_id="process")],
)
store = InMemoryRunStore()
scheduler = SchedulerEngine()
executor = FlowExecutor(scheduler, run_store=store)
executor.register_handler("fetch_data", FetchData())
executor.register_handler("process_data", ProcessData())
run_id = executor.start(flow, initial_state={}, user_id="u1")
while (item := scheduler.pop()) is not None:
    _, step = item
    step()
run = store.get(run_id)
assert str(run.status.value if hasattr(run.status, "value") else run.status) == "completed", run.status
assert run.state == {"data": "fetched", "processed": "FETCHED"}, run.state

# The deprecated alias.
with warnings.catch_warnings(record=True) as caught:
    warnings.simplefilter("always")
    import nodus_workflow
assert [w.category for w in caught] == [DeprecationWarning], caught
assert "nodus_flow" in str(caught[0].message)
assert nodus_workflow.FlowExecutor is nodus_flow.FlowExecutor
from nodus_workflow.run import FlowStatus  # noqa: E402
assert FlowStatus is sys.modules["nodus_flow.run"].FlowStatus
assert importlib.metadata.version("nodus-workflow")

print("ok", nodus_flow.__file__, nodus_workflow.__file__)
