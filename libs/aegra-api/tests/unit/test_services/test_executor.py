"""Tests for executor abstraction (local and worker)."""

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import get_current_span

from aegra_api.core.active_runs import active_runs
from aegra_api.models.auth import User
from aegra_api.models.run_job import RunExecution, RunIdentity, RunJob
from aegra_api.observability.sampling import is_trace_id_from_run_id_enabled
from aegra_api.observability.span_enrichment import RunIdAwareIdGenerator, _run_trace_id
from aegra_api.services import local_executor as local_executor_module
from aegra_api.services.local_executor import LocalExecutor
from aegra_api.services.run_admission import AdmissionOutcome
from aegra_api.settings import settings


async def _empty_async_gen():
    return
    yield  # noqa: RET504 — makes this an async generator


def _make_job(run_id: str = "run-1") -> RunJob:
    return RunJob(
        identity=RunIdentity(run_id=run_id, thread_id="thread-1", graph_id="graph-1"),
        user=User(identity="user-1"),
        execution=RunExecution(input_data={"msg": "hello"}),
    )


class TestLocalExecutor:
    @pytest.mark.asyncio
    async def test_submit_creates_task(self) -> None:
        executor = LocalExecutor()
        mock_execute = AsyncMock()

        with (
            patch.object(
                executor,
                "_claim",
                new_callable=AsyncMock,
                return_value=AdmissionOutcome.CLAIMED,
            ),
            patch("aegra_api.services.run_executor.execute_run", mock_execute),
            patch("aegra_api.services.local_executor.make_run_trace_context", return_value=None),
        ):
            job = _make_job()
            await executor.submit(job)

            assert "run-1" in active_runs
            task = active_runs.pop("run-1")
            task.cancel()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "outcome",
        [AdmissionOutcome.THREAD_BLOCKED, AdmissionOutcome.ORG_AT_CAPACITY],
    )
    async def test_submit_leaves_blocked_run_queued(
        self,
        monkeypatch: pytest.MonkeyPatch,
        outcome: AdmissionOutcome,
    ) -> None:
        """Thread- and org-blocked runs stay pending for the promoter."""
        monkeypatch.setattr(
            LocalExecutor,
            "_claim",
            AsyncMock(return_value=outcome),
        )
        executor = LocalExecutor()

        with patch("aegra_api.services.run_executor.execute_run", AsyncMock()):
            await executor.submit(_make_job("run-queued"))

        from aegra_api.core.active_runs import active_runs

        assert "run-queued" not in active_runs

    @pytest.mark.asyncio
    async def test_submit_starts_run_when_capacity_is_available(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            LocalExecutor,
            "_claim",
            AsyncMock(return_value=AdmissionOutcome.CLAIMED),
        )
        executor = LocalExecutor()

        with (
            patch("aegra_api.services.run_executor.execute_run", AsyncMock()),
            patch("aegra_api.services.local_executor.make_run_trace_context", return_value=None),
        ):
            await executor.submit(_make_job("run-admitted"))

        from aegra_api.core.active_runs import active_runs

        assert "run-admitted" in active_runs
        active_runs.pop("run-admitted").cancel()

    @pytest.mark.asyncio
    async def test_claim_takes_a_lease_so_a_killed_run_frees_its_slot(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Regression: a local run with no lease looks alive forever.

        Without an expiry, a run killed by a restart stays 'running', keeps
        counting against its org, and wedges the whole tenant rather than
        losing a single run.
        """
        session = AsyncMock()
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=session)
        ctx.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(local_executor_module, "_get_session_maker", lambda: MagicMock(return_value=ctx))
        try_start = AsyncMock(return_value=AdmissionOutcome.CLAIMED)
        monkeypatch.setattr(local_executor_module, "try_start_run", try_start)

        assert await LocalExecutor()._claim("run-1") is AdmissionOutcome.CLAIMED

        kwargs = try_start.await_args.kwargs
        assert kwargs["claimed_by"], "a local run must record an owner"
        assert kwargs["lease_expires_at"] is not None, "a local run must record a lease expiry"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("outcome", "commits", "rolls_back"),
        [
            (AdmissionOutcome.THREAD_BLOCKED, True, False),
            (AdmissionOutcome.ORG_AT_CAPACITY, True, False),
            (AdmissionOutcome.ALREADY_TAKEN, False, True),
        ],
    )
    async def test_claim_finishes_admission_transaction(
        self,
        monkeypatch: pytest.MonkeyPatch,
        outcome: AdmissionOutcome,
        commits: bool,
        rolls_back: bool,
    ) -> None:
        session = AsyncMock()
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=session)
        ctx.__aexit__ = AsyncMock(return_value=False)
        monkeypatch.setattr(
            local_executor_module,
            "_get_session_maker",
            lambda: MagicMock(return_value=ctx),
        )
        monkeypatch.setattr(
            local_executor_module,
            "try_start_run",
            AsyncMock(return_value=outcome),
        )

        assert await LocalExecutor()._claim("run-1") is outcome
        assert bool(session.commit.await_count) is commits
        assert bool(session.rollback.await_count) is rolls_back

    @pytest.mark.asyncio
    async def test_spawn_keeps_lease_when_org_limits_are_off(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_MODE", "off")
        executor = LocalExecutor()
        keep_lease = AsyncMock()
        monkeypatch.setattr(executor, "_keep_lease", keep_lease)

        with (
            patch("aegra_api.services.run_executor.execute_run", AsyncMock()),
            patch(
                "aegra_api.services.local_executor.make_run_trace_context",
                return_value=None,
            ),
        ):
            executor._spawn(_make_job("run-leased"))
            await asyncio.sleep(0)

        keep_lease.assert_awaited_once()
        from aegra_api.core.active_runs import active_runs

        active_runs.pop("run-leased").cancel()

    @pytest.mark.asyncio
    async def test_promote_skips_run_without_execution_params(self, monkeypatch: pytest.MonkeyPatch) -> None:
        acquire = AsyncMock(return_value=None)
        monkeypatch.setattr(local_executor_module, "_acquire_and_load", acquire)
        spawn = MagicMock()
        monkeypatch.setattr(LocalExecutor, "_spawn", spawn)

        executor = LocalExecutor()
        await executor.promote("run-missing")

        acquire.assert_awaited_once_with("run-missing", executor._owner)
        spawn.assert_not_called()

    @pytest.mark.asyncio
    async def test_wait_for_completion_returns_on_done(self) -> None:
        executor = LocalExecutor()

        # Create a task that completes immediately
        async def quick() -> None:
            pass

        task = asyncio.create_task(quick())
        active_runs["run-done"] = task
        await asyncio.sleep(0.01)

        await executor.wait_for_completion("run-done", timeout=1.0)
        active_runs.pop("run-done", None)

    @pytest.mark.asyncio
    async def test_wait_for_completion_raises_timeout_on_slow_run(self) -> None:
        """Callers distinguish a slow run from a finished one, as WorkerExecutor already allows."""
        executor = LocalExecutor()
        task = asyncio.create_task(asyncio.sleep(9999))
        active_runs["run-slow"] = task
        try:
            with pytest.raises(TimeoutError):
                await executor.wait_for_completion("run-slow", timeout=0.01)
        finally:
            task.cancel()
            active_runs.pop("run-slow", None)

    @pytest.mark.asyncio
    async def test_wait_for_completion_leaves_a_timed_out_run_running(self) -> None:
        """The wait is shielded: giving up on a run must not cancel it."""
        executor = LocalExecutor()
        task = asyncio.create_task(asyncio.sleep(9999))
        active_runs["run-shielded"] = task
        try:
            with pytest.raises(TimeoutError):
                await executor.wait_for_completion("run-shielded", timeout=0.01)
            assert not task.done()
        finally:
            task.cancel()
            active_runs.pop("run-shielded", None)

    @pytest.mark.asyncio
    async def test_wait_for_completion_returns_on_missing_terminal_run(self) -> None:
        """A run with no local task whose row is already terminal returns at once."""
        executor = LocalExecutor()
        terminal = AsyncMock(return_value=True)

        with patch("aegra_api.services.local_executor._is_run_terminal", terminal):
            await executor.wait_for_completion("nonexistent", timeout=1.0)

        terminal.assert_awaited_once_with("nonexistent")

    @pytest.mark.asyncio
    async def test_wait_for_completion_raises_timeout_on_run_still_queued(self) -> None:
        """A run waiting in its thread queue past the timeout raises like a slow one."""
        executor = LocalExecutor()

        with (
            patch("aegra_api.services.local_executor._is_run_terminal", AsyncMock(return_value=False)),
            pytest.raises(TimeoutError),
        ):
            await executor.wait_for_completion("run-queued", timeout=0.05)

    @pytest.mark.asyncio
    async def test_wait_for_completion_polls_queued_run_until_terminal(self) -> None:
        executor = LocalExecutor()
        terminal = AsyncMock(side_effect=[False, False, True])

        with (
            patch("aegra_api.services.local_executor._is_run_terminal", terminal),
            patch("aegra_api.services.local_executor.asyncio.sleep", new_callable=AsyncMock),
        ):
            await executor.wait_for_completion("run-queued", timeout=1.0)

        assert terminal.await_count == 3

    @pytest.mark.asyncio
    async def test_stop_cancels_active_tasks(self) -> None:
        executor = LocalExecutor()

        async def hang_forever() -> None:
            await asyncio.sleep(9999)

        task = asyncio.create_task(hang_forever())
        active_runs["run-hang"] = task
        executor._job_tasks["run-hang"] = task

        with (
            patch(
                "aegra_api.services.local_executor._reset_drained_runs",
                new_callable=AsyncMock,
                return_value=["run-hang"],
            ) as reset,
            patch("aegra_api.services.local_executor.run_queue_signal.notify") as notify,
        ):
            await executor.stop()
        # Give event loop a tick to process cancellation
        await asyncio.sleep(0.01)
        assert task.done()
        reset.assert_awaited_once_with(["run-hang"])
        notify.assert_called_once()
        active_runs.pop("run-hang", None)

    @pytest.mark.asyncio
    async def test_concurrent_runs_each_keep_own_seeded_trace_id(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Two LocalExecutor submits at once: each task's trace_id equals its run_id (#692)."""
        monkeypatch.delenv("OTEL_TRACES_SAMPLER", raising=False)
        monkeypatch.delenv("OTEL_TRACES_SAMPLER_ARG", raising=False)
        monkeypatch.setattr(settings.observability, "OTEL_TRACE_ID_FROM_RUN_ID", True)
        is_trace_id_from_run_id_enabled.cache_clear()
        _run_trace_id.set(None)

        run_a = "aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb"
        run_b = "bbbbbbbb-2222-3333-4444-cccccccccccc"
        captured: dict[str, int] = {}

        provider = TracerProvider(id_generator=RunIdAwareIdGenerator())
        provider.add_span_processor(SimpleSpanProcessor(InMemorySpanExporter()))
        tracer = provider.get_tracer(__name__)

        async def fake_execute_run(job: RunJob) -> None:
            await asyncio.sleep(0.02)
            with tracer.start_as_current_span(f"run-{job.identity.run_id}"):
                captured[job.identity.run_id] = get_current_span().get_span_context().trace_id

        executor = LocalExecutor()
        try:
            with (
                patch("aegra_api.services.run_executor.execute_run", new=fake_execute_run),
                patch.object(executor, "_claim", AsyncMock(return_value=AdmissionOutcome.CLAIMED)),
                patch.object(executor, "_keep_lease", AsyncMock()),
            ):
                await executor.submit(_make_job(run_a))
                await executor.submit(_make_job(run_b))
                await asyncio.gather(
                    executor.wait_for_completion(run_a, timeout=5.0),
                    executor.wait_for_completion(run_b, timeout=5.0),
                )

            assert captured[run_a] == uuid.UUID(run_a).int
            assert captured[run_b] == uuid.UUID(run_b).int
            assert captured[run_a] != captured[run_b]
        finally:
            provider.shutdown()
            active_runs.pop(run_a, None)
            active_runs.pop(run_b, None)
            _run_trace_id.set(None)
            is_trace_id_from_run_id_enabled.cache_clear()


class TestRunExecutorBoundaryConditions:
    """Boundary condition tests for run_executor edge cases."""

    @pytest.mark.asyncio
    async def test_empty_context_passed_as_dict_not_none(self) -> None:
        """Empty context {} must reach get_graph as {}, not None.

        Regression test: `context or None` evaluates to None because
        empty dict is falsy. Factory graphs that read context.model
        crash with AttributeError if context is None.
        """
        job = RunJob(
            identity=RunIdentity(run_id="r1", thread_id="t1", graph_id="g1"),
            user=User(identity="u1"),
            execution=RunExecution(context={}),
        )

        mock_graph = MagicMock()
        mock_graph.__aenter__ = AsyncMock(return_value=mock_graph)
        mock_graph.__aexit__ = AsyncMock(return_value=False)

        mock_service = MagicMock()
        mock_service.get_graph = MagicMock(return_value=mock_graph)

        with (
            patch("aegra_api.services.run_executor.get_langgraph_service", return_value=mock_service),
            patch("aegra_api.services.run_executor.start_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.finalize_run", new_callable=AsyncMock, return_value=True),
            patch("aegra_api.services.run_executor.streaming_service") as mock_streaming,
            patch("aegra_api.services.run_executor.stream_graph_events", return_value=_empty_async_gen()),
        ):
            mock_streaming.cleanup_run = AsyncMock()
            mock_streaming.signal_run_error = AsyncMock()

            from aegra_api.services.run_executor import execute_run

            await execute_run(job)

            # Verify context was passed as {} not None
            call_kwargs = mock_service.get_graph.call_args
            assert call_kwargs.kwargs["context"] == {}, (
                f"Expected context={{}}, got context={call_kwargs.kwargs['context']}"
            )


class TestExecutorFactory:
    def test_creates_local_when_redis_disabled(self) -> None:
        with patch("aegra_api.services.executor.settings") as mock_settings:
            mock_settings.redis.REDIS_BROKER_ENABLED = False
            from aegra_api.services.executor import _create_executor

            result = _create_executor()
            assert isinstance(result, LocalExecutor)

    def test_creates_worker_when_redis_enabled(self) -> None:
        with patch("aegra_api.services.executor.settings") as mock_settings:
            mock_settings.redis.REDIS_BROKER_ENABLED = True
            from aegra_api.services.executor import _create_executor
            from aegra_api.services.worker_executor import WorkerExecutor

            result = _create_executor()
            assert isinstance(result, WorkerExecutor)
