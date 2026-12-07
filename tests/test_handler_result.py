"""#9: a handler's return value is checked outside the retry. None means no
state change; a non-mapping fails the node once; neither re-runs the handler."""
from nodus_flow import (
    FlowDefinition, FlowEdge, FlowExecutor, FlowNode, FlowStatus, InMemoryRunStore,
    SchedulerEngine,
)


class Counting:
    def __init__(self, result):
        self.result = result
        self.calls = 0

    async def execute(self, ctx):
        self.calls += 1
        return self.result


class Flaky:
    """Raises on the first call, then succeeds: a real failure is still retried."""

    def __init__(self):
        self.calls = 0

    async def execute(self, ctx):
        self.calls += 1
        if self.calls == 1:
            raise ConnectionError("transient")
        return {"flaky": "ok"}


def _run(first, second=None):
    nodes = [FlowNode(id="a", handler_id="first")]
    edges = []
    if second is not None:
        nodes.append(FlowNode(id="b", handler_id="second"))
        edges.append(FlowEdge(source_id="a", target_id="b"))
    store, scheduler = InMemoryRunStore(), SchedulerEngine()
    executor = FlowExecutor(scheduler, run_store=store)
    executor.register_handler("first", first)
    if second is not None:
        executor.register_handler("second", second)
    run_id = executor.start(FlowDefinition(name="f", nodes=nodes, edges=edges), {}, "u1")
    while (item := scheduler.pop()) is not None:
        item[1]()
    return store.get(run_id)


def test_a_handler_returning_none_runs_once_and_the_run_continues():
    side_effect = Counting(None)
    nxt = Counting({"after": True})
    run = _run(side_effect, nxt)
    # Through 0.2.0: called 4 times, run failed with "'NoneType' object is not iterable".
    assert side_effect.calls == 1
    assert nxt.calls == 1
    assert run.status == FlowStatus.COMPLETED
    assert run.state == {"after": True}


def test_a_non_mapping_result_fails_once_with_a_clear_error():
    bad = Counting(42)
    nxt = Counting({})
    run = _run(bad, nxt)
    assert bad.calls == 1 and nxt.calls == 0
    assert run.status == FlowStatus.FAILED
    assert run.error == "Handler 'first' for node 'a' returned int; execute() must return a dict or None"


def test_a_dict_result_is_merged_as_before():
    run = _run(Counting({"x": 1}))
    assert run.status == FlowStatus.COMPLETED and run.state == {"x": 1}


def test_a_raising_handler_is_still_retried():
    flaky = Flaky()
    run = _run(flaky)
    assert flaky.calls == 2
    assert run.status == FlowStatus.COMPLETED and run.state == {"flaky": "ok"}
