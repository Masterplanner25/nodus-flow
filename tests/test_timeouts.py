"""#6: FlowNode.timeout_seconds and FlowDefinition.timeout_seconds are
enforced. A node timeout goes through the retry path; the flow's wall-clock
budget fails the run."""
import asyncio
import time
from datetime import timedelta

from nodus_flow import (
    FlowDefinition, FlowEdge, FlowExecutor, FlowNode, FlowStatus, InMemoryRunStore,
    SchedulerEngine,
)


class Slow:
    def __init__(self, seconds, result=None):
        self.seconds, self.result, self.calls = seconds, result or {}, 0

    async def execute(self, ctx):
        self.calls += 1
        await asyncio.sleep(self.seconds)
        return dict(self.result)


def _setup(definition, handlers):
    store, scheduler = InMemoryRunStore(), SchedulerEngine()
    executor = FlowExecutor(scheduler, run_store=store, handler_registry=handlers)
    return store, scheduler, executor


def _drain(scheduler):
    while (item := scheduler.pop()) is not None:
        item[1]()


def test_a_node_over_its_timeout_fails_through_the_retry_path():
    slow = Slow(2)
    d = FlowDefinition("t", nodes=[FlowNode("a", "a", timeout_seconds=0.05, max_retries=1)])
    store, sched, ex = _setup(d, {"a": slow})
    run_id = ex.start(d, {}, "u")
    t0 = time.monotonic()
    _drain(sched)
    run = store.get(run_id)
    # Through 0.2.0: ran the full 2 s and completed.
    assert time.monotonic() - t0 < 1.5
    assert slow.calls == 2                       # first try + 1 retry
    assert run.status == FlowStatus.FAILED
    assert run.error == "node 'a' timed out after 0.05s"


def test_a_node_within_its_timeout_completes():
    d = FlowDefinition("t", nodes=[FlowNode("a", "a", timeout_seconds=5)])
    store, sched, ex = _setup(d, {"a": Slow(0, {"ok": True})})
    run_id = ex.start(d, {}, "u")
    _drain(sched)
    assert store.get(run_id).status == FlowStatus.COMPLETED


def test_an_exhausted_flow_budget_fails_before_the_next_node():
    first, second = Slow(0, {"a": 1}), Slow(0)
    d = FlowDefinition("t", timeout_seconds=60,
                       nodes=[FlowNode("a", "a"), FlowNode("b", "b")],
                       edges=[FlowEdge("a", "b")])
    store, sched, ex = _setup(d, {"a": first, "b": second})
    run_id = ex.start(d, {}, "u")
    run = store.get(run_id)
    run.created_at -= timedelta(seconds=61)       # the run started 61 s ago
    _drain(sched)
    run = store.get(run_id)
    assert first.calls == 0 and second.calls == 0
    assert run.status == FlowStatus.FAILED
    assert run.error == "flow 't' exceeded its timeout of 60s (at node 'a')"


def test_the_flow_budget_bounds_a_node_and_is_not_retried():
    slow = Slow(2)
    d = FlowDefinition("t", timeout_seconds=1, max_retries=3, nodes=[FlowNode("a", "a")])
    store, sched, ex = _setup(d, {"a": slow})
    run_id = ex.start(d, {}, "u")
    store.get(run_id).created_at -= timedelta(seconds=0.9)   # 0.1 s left
    t0 = time.monotonic()
    _drain(sched)
    run = store.get(run_id)
    assert time.monotonic() - t0 < 1.5
    assert slow.calls == 1                        # no retry: the budget is gone
    assert run.status == FlowStatus.FAILED and "exceeded its timeout of 1s" in run.error


def test_no_timeouts_means_no_limit():
    d = FlowDefinition("t", nodes=[FlowNode("a", "a")])
    store, sched, ex = _setup(d, {"a": Slow(0.2, {"done": True})})
    run_id = ex.start(d, {}, "u")
    _drain(sched)
    assert store.get(run_id).status == FlowStatus.COMPLETED
