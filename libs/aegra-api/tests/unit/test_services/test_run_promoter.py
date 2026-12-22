"""Unit tests for the queued-run promoter."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest

from aegra_api.services import run_promoter as mod
from aegra_api.services.run_limits import OverdueRun
from aegra_api.services.run_promoter import RunPromoter
from aegra_api.services.run_queue_signal import RunQueueSignal


@pytest.fixture(autouse=True)
def _session_maker(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Give the promoter a mock session for its lookups."""
    session = AsyncMock()
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=session)
    ctx.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr(mod, "_get_session_maker", lambda: MagicMock(return_value=ctx))
    return session


@pytest.fixture
def promote_calls(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Capture executor.promote calls."""
    promote = AsyncMock()
    monkeypatch.setattr(mod.executor, "promote", promote)
    return promote


@pytest.fixture
def metrics(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Capture emitted CloudWatch metrics."""
    emit = MagicMock()
    monkeypatch.setattr(mod, "emit_metric", emit)
    return emit


@pytest.fixture
def warnings(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Capture the promoter's warning log lines."""
    warning = MagicMock()
    monkeypatch.setattr(mod.logger, "warning", warning)
    return warning


def _patch_lookups(
    monkeypatch: pytest.MonkeyPatch,
    *,
    promotable: list[str] | None = None,
    overdue: list[OverdueRun] | None = None,
) -> AsyncMock:
    monkeypatch.setattr(mod, "find_promotable_runs", AsyncMock(return_value=promotable or []))
    find_overdue = AsyncMock(return_value=overdue or [])
    monkeypatch.setattr(mod.run_limits, "find_overdue_queued_runs", find_overdue)
    return find_overdue


def _overdue(*, run_id: str = "run-1", waited_seconds: int = 9600) -> OverdueRun:
    return OverdueRun(run_id=run_id, thread_id="thread-1", org_id="7-z360", waited_seconds=waited_seconds)


def _overdue_counts(metrics: MagicMock) -> list[int]:
    return [c.args[1] for c in metrics.call_args_list if c.args[0] == "OrgRunQueueOverdue"]


class TestPromotion:
    async def test_dispatches_every_promotable_run(
        self, monkeypatch: pytest.MonkeyPatch, promote_calls: AsyncMock, metrics: MagicMock
    ) -> None:
        _patch_lookups(monkeypatch, promotable=["run-1", "run-2"])

        await RunPromoter().tick()

        assert [call.args[0] for call in promote_calls.await_args_list] == ["run-1", "run-2"]

    async def test_does_nothing_when_queue_is_empty(
        self, monkeypatch: pytest.MonkeyPatch, promote_calls: AsyncMock, metrics: MagicMock
    ) -> None:
        _patch_lookups(monkeypatch)

        await RunPromoter().tick()

        promote_calls.assert_not_awaited()

    async def test_one_failed_dispatch_does_not_abort_the_batch(
        self, monkeypatch: pytest.MonkeyPatch, metrics: MagicMock
    ) -> None:
        """A run that fails to dispatch stays queued; the rest still go."""
        promote = AsyncMock(side_effect=[RuntimeError("redis down"), None])
        monkeypatch.setattr(mod.executor, "promote", promote)
        _patch_lookups(monkeypatch, promotable=["run-1", "run-2"])

        await RunPromoter().tick()

        assert promote.await_count == 2

    async def test_later_scan_retries_failed_delivery(
        self,
        monkeypatch: pytest.MonkeyPatch,
        metrics: MagicMock,
    ) -> None:
        promote = AsyncMock(side_effect=[RuntimeError("redis down"), None])
        monkeypatch.setattr(mod.executor, "promote", promote)
        _patch_lookups(monkeypatch, promotable=["run-1"])
        promoter = RunPromoter()

        await promoter.tick()
        await promoter.tick()

        assert promote.await_count == 2


class TestOverdueQueuedRuns:
    async def test_overdue_runs_are_counted_and_warned_about_but_not_touched(
        self,
        monkeypatch: pytest.MonkeyPatch,
        promote_calls: AsyncMock,
        metrics: MagicMock,
        warnings: MagicMock,
        _session_maker: AsyncMock,
    ) -> None:
        """A long wait raises the alarm; the run itself stays queued."""
        _patch_lookups(monkeypatch, overdue=[_overdue(run_id="a"), _overdue(run_id="b")])

        await RunPromoter().tick()

        assert _overdue_counts(metrics) == [2]
        assert sorted(c.kwargs["run_id"] for c in warnings.call_args_list) == ["a", "b"]
        _session_maker.commit.assert_not_awaited()
        promote_calls.assert_not_awaited()

    async def test_each_run_is_warned_about_once_while_the_count_repeats(
        self,
        monkeypatch: pytest.MonkeyPatch,
        promote_calls: AsyncMock,
        metrics: MagicMock,
        warnings: MagicMock,
    ) -> None:
        promoter = RunPromoter()
        _patch_lookups(monkeypatch, overdue=[_overdue(run_id="a")])
        await promoter.tick()
        _patch_lookups(monkeypatch, overdue=[_overdue(run_id="a"), _overdue(run_id="b")])
        await promoter.tick()

        assert _overdue_counts(metrics) == [1, 2]
        assert [c.kwargs["run_id"] for c in warnings.call_args_list] == ["a", "b"]

    async def test_a_run_that_waits_again_is_warned_about_again(
        self,
        monkeypatch: pytest.MonkeyPatch,
        promote_calls: AsyncMock,
        metrics: MagicMock,
        warnings: MagicMock,
    ) -> None:
        promoter = RunPromoter()
        _patch_lookups(monkeypatch, overdue=[_overdue(run_id="a")])
        await promoter.tick()
        _patch_lookups(monkeypatch, overdue=[])
        await promoter.tick()
        _patch_lookups(monkeypatch, overdue=[_overdue(run_id="a")])
        await promoter.tick()

        assert warnings.call_count == 2

    async def test_no_metric_while_nothing_is_overdue(
        self,
        monkeypatch: pytest.MonkeyPatch,
        promote_calls: AsyncMock,
        metrics: MagicMock,
        warnings: MagicMock,
    ) -> None:
        """No data lets the alarm return to OK once the queue drains."""
        _patch_lookups(monkeypatch, overdue=[])

        await RunPromoter().tick()

        assert _overdue_counts(metrics) == []
        warnings.assert_not_called()

    async def test_runs_promoted_this_tick_are_not_reported(
        self, monkeypatch: pytest.MonkeyPatch, promote_calls: AsyncMock, metrics: MagicMock
    ) -> None:
        """Promotion runs first, so the overdue scan sees what is still queued after it."""
        order: list[str] = []
        monkeypatch.setattr(
            mod,
            "find_promotable_runs",
            AsyncMock(side_effect=lambda *a, **k: order.append("promote") or []),
        )
        monkeypatch.setattr(
            mod.run_limits,
            "find_overdue_queued_runs",
            AsyncMock(side_effect=lambda *a, **k: order.append("overdue") or []),
        )

        await RunPromoter().tick()

        assert order == ["promote", "overdue"]


class TestLifecycle:
    async def test_stop_is_safe_before_start(self) -> None:
        await RunPromoter().stop()

    async def test_start_then_stop_cancels_the_loop(self, monkeypatch: pytest.MonkeyPatch) -> None:
        _patch_lookups(monkeypatch)
        promoter = RunPromoter()

        await promoter.start()
        await promoter.stop()

        assert promoter._task is None

    async def test_signal_wakes_loop_for_immediate_second_tick(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        promoter = RunPromoter()
        promoter._running = True
        tick = AsyncMock()

        async def stop_after_second_tick() -> None:
            if tick.await_count == 2:
                promoter._running = False

        tick.side_effect = stop_after_second_tick
        monkeypatch.setattr(promoter, "tick", tick)
        signal = MagicMock()
        signal.clear = MagicMock()
        signal.wait = AsyncMock(return_value=True)
        monkeypatch.setattr(mod, "run_queue_signal", signal)

        await promoter._loop()

        assert tick.await_count == 2
        assert signal.wait.await_count == 2
        assert signal.clear.call_count == 2

    async def test_periodic_timeout_runs_another_tick(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        promoter = RunPromoter()
        promoter._running = True
        tick = AsyncMock()

        async def stop_after_second_tick() -> None:
            if tick.await_count == 2:
                promoter._running = False

        tick.side_effect = stop_after_second_tick
        monkeypatch.setattr(promoter, "tick", tick)
        signal = MagicMock()
        signal.clear = MagicMock()
        signal.wait = AsyncMock(return_value=False)
        monkeypatch.setattr(mod, "run_queue_signal", signal)

        await promoter._loop()

        assert tick.await_count == 2
        assert signal.wait.await_count == 2

    async def test_signal_arriving_during_tick_survives_until_wait(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        promoter = RunPromoter()
        promoter._running = True
        signal = RunQueueSignal()
        ticks = 0

        async def tick() -> None:
            nonlocal ticks
            ticks += 1
            if ticks == 1:
                signal.notify()
            else:
                promoter._running = False

        monkeypatch.setattr(promoter, "tick", tick)
        monkeypatch.setattr(mod, "run_queue_signal", signal)
        signal.notify()

        await asyncio.wait_for(promoter._loop(), timeout=0.1)

        assert ticks == 2


class TestRunQueueSignal:
    async def test_notify_wakes_waiter_and_clear_rearms_it(self) -> None:
        signal = RunQueueSignal()
        signal.notify()

        assert await signal.wait(0.01)
        signal.clear()
        assert not await signal.wait(0.001)
