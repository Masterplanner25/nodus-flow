"""FlowRehydrator — re-register waiting runs after process restart."""
from __future__ import annotations

import inspect
import logging
from typing import Callable, Optional

from .run import FlowRun, FlowRunStore, FlowStatus
from .scheduler import SchedulerEngine

logger = logging.getLogger(__name__)


def register_wait(
    scheduler: SchedulerEngine, run: FlowRun, on_event: Callable[..., None]
) -> None:
    """Register *run*'s wait on *scheduler* from the run's saved fields
    (``waiting_for`` and ``waiting_correlation_id``).

    The executor (when a handler raises ``WorkflowWaitSignal``) and
    :class:`FlowRehydrator` (after a restart) both use this, so a rehydrated
    wait matches exactly the events the original did (#7).
    """
    scheduler.wait_for_event(
        run.id,
        run.waiting_for,
        on_event,
        correlation_id=run.waiting_correlation_id,
    )


def _takes_payload_keyword(fn: Callable[..., None]) -> bool:
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        p.kind is inspect.Parameter.VAR_KEYWORD
        or (p.name == "payload" and p.kind is not inspect.Parameter.POSITIONAL_ONLY)
        for p in params
    )


class FlowRehydrator:
    """Re-register WAITING flows with the scheduler after a restart.

    On startup, load all ``FlowRun`` rows with ``status == "waiting"`` from
    the store and re-register their WAIT callbacks with the scheduler.

    Args:
        run_store:        The persistent FlowRun store.
        scheduler:        The SchedulerEngine to register WAITs on.
        resume_fn:        ``(run_id, payload=None) → None`` — called when the
                          event fires. The event's payload is passed as the
                          keyword ``payload`` when *resume_fn* has a parameter of
                          that name (or ``**kwargs``). A ``(run_id)``-only
                          function still works, but a payload sent to it is
                          dropped with a warning. Pass e.g.
                          ``lambda rid, payload=None: executor.resume(rid, d, payload)``.
    """

    def __init__(
        self,
        run_store: FlowRunStore,
        scheduler: SchedulerEngine,
        resume_fn: Callable[[str], None],
    ) -> None:
        self._store = run_store
        self._scheduler = scheduler
        self._resume_fn = resume_fn

    def _resume(self, run_id: str, payload) -> None:
        if _takes_payload_keyword(self._resume_fn):
            self._resume_fn(run_id, payload=payload)
            return
        if payload is not None:
            logger.warning(
                "[FlowRehydrator] resume_fn takes only run_id; the payload for run=%s "
                "was dropped. Accept (run_id, payload=None) to receive it.", run_id,
            )
        self._resume_fn(run_id)

    def rehydrate(self, run_ids: Optional[list[str]] = None) -> int:
        """Re-register waiting runs.

        Args:
            run_ids: Optional subset of run IDs.  When None, all WAITING runs
                     from the store are rehydrated.

        Returns:
            Number of runs successfully rehydrated.
        """
        if run_ids is not None:
            runs = [self._store.get(rid) for rid in run_ids]
            runs = [r for r in runs if r is not None and r.status == FlowStatus.WAITING]
        else:
            runs = self._store.list_waiting()

        rehydrated = 0
        for run in runs:
            if not run.waiting_for:
                continue
            try:
                rid = run.id
                register_wait(self._scheduler, run, lambda payload=None, r=rid: self._resume(r, payload))
                rehydrated += 1
                logger.debug(
                    "[FlowRehydrator] re-registered run=%s event=%s correlation_id=%s",
                    rid, run.waiting_for, run.waiting_correlation_id,
                )
            except Exception as exc:
                logger.warning("[FlowRehydrator] failed to rehydrate run=%s: %s", run.id, exc)

        self._scheduler.mark_rehydration_complete()
        logger.info("[FlowRehydrator] rehydrated %d runs", rehydrated)
        return rehydrated
