"""Background loop that dispatches eligible durable queued runs.

Thread- or organization-blocked runs stay ``pending`` instead of being lost.
This loop wakes on local queue transitions and periodically scans PostgreSQL
for eligible thread heads, including work whose transport delivery was lost.

It also reports runs held by the org limit for longer than
``ORG_RUN_QUEUE_WAIT_ALERT_SECONDS``: a warning per run and an
``OrgRunQueueOverdue`` metric for an alarm. Those runs are never failed; they
start as soon as their org has a free slot.

PostgreSQL eligibility is authoritative; dispatch is only a delivery hint and
the executor admission gate rechecks every decision under advisory locks.
"""

import asyncio
import contextlib

import structlog
from observability.cloudwatch_emf import emit_metric

from aegra_api.core.orm import _get_session_maker
from aegra_api.services import run_limits
from aegra_api.services.executor import executor
from aegra_api.services.run_admission import find_promotable_runs
from aegra_api.services.run_queue_signal import run_queue_signal
from aegra_api.settings import settings

logger = structlog.getLogger(__name__)


class RunPromoter:
    """Dispatches queued runs as org capacity frees, and reports long waits."""

    def __init__(self) -> None:
        self._task: asyncio.Task[None] | None = None
        self._running = False
        # Overdue runs already logged, so each gets one warning rather than one per tick.
        self._reported_overdue: set[str] = set()

    async def start(self) -> None:
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="run_promoter")
        logger.info(
            "Run promoter started",
            interval_seconds=settings.run_limits.ORG_RUN_PROMOTER_INTERVAL_SECONDS,
            limit=settings.run_limits.ORG_MAX_CONCURRENT_RUNS,
            queue_wait_alert_seconds=settings.run_limits.ORG_RUN_QUEUE_WAIT_ALERT_SECONDS,
        )

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        logger.info("Run promoter stopped")

    async def _loop(self) -> None:
        interval = settings.run_limits.ORG_RUN_PROMOTER_INTERVAL_SECONDS
        while self._running:
            try:
                await run_queue_signal.wait(interval)
            except asyncio.CancelledError:
                break
            if not self._running:
                break
            run_queue_signal.clear()
            try:
                await self.tick()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in run promoter")

    async def tick(self) -> None:
        """Dispatch what capacity allows, then report runs still waiting too long.

        Promotion goes first so a run that starts on this tick is not reported.
        """
        await self._promote_ready()
        await self._report_overdue()

    @staticmethod
    async def _promote_ready() -> None:
        """Dispatch queued runs whose org now has a free slot."""
        maker = _get_session_maker()
        async with maker() as session:
            run_ids = await find_promotable_runs(
                session,
                batch_size=settings.run_limits.ORG_RUN_PROMOTER_BATCH_SIZE,
            )

        if not run_ids:
            return

        logger.info("Promoting queued runs", count=len(run_ids))
        for run_id in run_ids:
            try:
                await executor.promote(run_id)
            except Exception:
                # One bad dispatch must not stop the rest of the batch; the
                # run stays pending and the next tick retries it.
                logger.exception("Failed to promote queued run", run_id=run_id)
                continue
            emit_metric("OrgRunPromoted", 1, properties={"run_id": run_id})

    async def _report_overdue(self) -> None:
        """Warn once per run held past the alert threshold, and count them every tick.

        The metric is emitted only while such runs exist, so the alarm clears on
        its own once they start.
        """
        maker = _get_session_maker()
        async with maker() as session:
            overdue = await run_limits.find_overdue_queued_runs(
                session,
                batch_size=settings.run_limits.ORG_RUN_PROMOTER_BATCH_SIZE,
            )

        if not overdue:
            self._reported_overdue.clear()
            return

        emit_metric(
            "OrgRunQueueOverdue",
            len(overdue),
            properties={"oldest_wait_seconds": overdue[0].waited_seconds},
        )
        for run in overdue:
            if run.run_id in self._reported_overdue:
                continue
            logger.warning(
                "Queued run has waited past the alert threshold",
                run_id=run.run_id,
                thread_id=run.thread_id,
                org_id=run.org_id,
                waited_minutes=run.waited_seconds // 60,
                limit=run_limits.limit_for(run.org_id) if run.org_id else None,
            )
        self._reported_overdue = {run.run_id for run in overdue}


run_promoter = RunPromoter()
