"""#8: the event that resumes a waiting run can carry a payload, which is merged
into the run's state before the next node runs, on the live and the
rehydrated path. Callbacks written before payloads existed keep working."""
import logging

import pytest

from nodus_flow import (
    FlowDefinition, FlowEdge, FlowExecutor, FlowNode, FlowRehydrator, FlowStatus,
    InMemoryRunStore, SchedulerEngine, WorkflowWaitSignal,
)


def drain(scheduler):
    while (item := scheduler.pop()) is not None:
        item[1]()


class Ask:
    async def execute(self, ctx):
        raise WorkflowWaitSignal("approval", correlation_id=ctx["run_id"])


class Ship:
    def __init__(self):
        self.seen = None

    async def execute(self, ctx):
        self.seen = {k: ctx.get(k) for k in ("approver", "decision")}
        return {"shipped": True}


DEF = FlowDefinition("a", nodes=[FlowNode("ask", "ask"), FlowNode("ship", "ship")],
                     edges=[FlowEdge("ask", "ship")])


def _waiting(store, scheduler, ship):
    ex = FlowExecutor(scheduler, run_store=store, handler_registry={"ask": Ask(), "ship": ship})
    run_id = ex.start(DEF, {}, "u")
    drain(scheduler)
    assert store.get(run_id).status == FlowStatus.WAITING
    return ex, run_id


def test_the_payload_reaches_the_next_node_on_the_live_path():
    store, sched, ship = InMemoryRunStore(), SchedulerEngine(), Ship()
    _, run_id = _waiting(store, sched, ship)
    payload = {"approver": "alice", "decision": "yes"}
    # Through 0.2.0 notify_event took no payload at all.
    assert sched.notify_event("approval", run_id, payload=payload) == 1
    drain(sched)
    run = store.get(run_id)
    assert ship.seen == payload
    assert run.state["approver"] == "alice" and run.status == FlowStatus.COMPLETED


def test_the_payload_reaches_the_next_node_after_rehydration():
    store, ship = InMemoryRunStore(), Ship()
    _, run_id = _waiting(store, SchedulerEngine(), Ship())
    s2 = SchedulerEngine()
    ex2 = FlowExecutor(s2, run_store=store, handler_registry={"ship": ship})
    FlowRehydrator(store, s2, lambda rid, payload=None: ex2.resume(rid, DEF, payload)).rehydrate()
    assert s2.notify_event("approval", run_id, payload={"approver": "bob"}) == 1
    drain(s2)
    assert ship.seen == {"approver": "bob", "decision": None}


def test_a_run_id_only_resume_fn_still_works_and_warns_about_the_payload(caplog):
    store, ship = InMemoryRunStore(), Ship()
    _, run_id = _waiting(store, SchedulerEngine(), Ship())
    s2 = SchedulerEngine()
    ex2 = FlowExecutor(s2, run_store=store, handler_registry={"ship": ship})
    FlowRehydrator(store, s2, lambda rid: ex2.resume(rid, DEF)).rehydrate()
    with caplog.at_level(logging.WARNING, logger="nodus_flow"):
        assert s2.notify_event("approval", run_id, payload={"approver": "x"}) == 1
    drain(s2)
    assert store.get(run_id).status == FlowStatus.COMPLETED
    assert ship.seen == {"approver": None, "decision": None}
    assert "payload for run=" in caplog.text and "was dropped" in caplog.text


def test_no_payload_resumes_as_before():
    store, sched, ship = InMemoryRunStore(), SchedulerEngine(), Ship()
    _, run_id = _waiting(store, sched, ship)
    assert sched.notify_event("approval", run_id) == 1
    drain(sched)
    assert store.get(run_id).status == FlowStatus.COMPLETED


def test_zero_argument_callbacks_keep_working(caplog):
    sched, fired = SchedulerEngine(), []
    sched.wait_for_event("r", "ev", lambda: fired.append("no-arg"))
    sched.wait_for_event("s", "ev", lambda payload: fired.append(payload))
    with caplog.at_level(logging.WARNING, logger="nodus_flow"):
        assert sched.notify_event("ev", payload={"k": 1}) == 2
    assert sorted(map(str, fired)) == sorted(["no-arg", "{'k': 1}"])
    assert "takes no payload" in caplog.text


def test_a_non_mapping_payload_is_refused_before_anyone_is_woken():
    sched, fired = SchedulerEngine(), []
    sched.wait_for_event("r", "ev", lambda payload=None: fired.append(payload))
    with pytest.raises(TypeError, match="payload must be a mapping or None, not list"):
        sched.notify_event("ev", payload=[1, 2])
    assert fired == [] and sched.is_waiting("r")
