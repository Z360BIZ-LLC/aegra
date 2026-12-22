"""Unit tests for per-organization run limits."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest

from aegra_api.services import run_limits
from aegra_api.services.run_limits import (
    LimitDecision,
    limit_for,
    limited_org_id,
    max_limit,
    resolve_org_id,
)
from aegra_api.settings import settings

ORG = "7-z360"


@pytest.fixture
def limits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enforce limits with a ceiling of 2 and no overrides."""
    monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_MODE", "enforce")
    monkeypatch.setattr(settings.run_limits, "ORG_MAX_CONCURRENT_RUNS", 2)
    monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_OVERRIDES", "")


def _result(*, first: object = None, rowcount: int = 1, rows: list | None = None) -> MagicMock:
    """Build a mock SQLAlchemy result."""
    result = MagicMock()
    result.first.return_value = first
    result.rowcount = rowcount
    result.all.return_value = rows or []
    return result


def _session(*, execute: list, scalar: object = 0) -> AsyncMock:
    """Build a mock session whose execute() returns the given results in order."""
    session = AsyncMock()
    session.execute = AsyncMock(side_effect=execute)
    session.scalar = AsyncMock(return_value=scalar)
    return session


class TestResolveOrgId:
    def test_reads_org_id_from_configurable(self) -> None:
        assert resolve_org_id({"configurable": {"org_id": ORG}}) == ORG

    def test_falls_back_to_run_metadata(self) -> None:
        assert resolve_org_id({"configurable": {}}, {"org_id": ORG}) == ORG

    def test_configurable_wins_over_metadata(self) -> None:
        assert resolve_org_id({"configurable": {"org_id": ORG}}, {"org_id": "other"}) == ORG

    def test_returns_none_when_absent(self) -> None:
        assert resolve_org_id({"configurable": {}}, {}) is None

    def test_returns_none_for_missing_config(self) -> None:
        assert resolve_org_id(None, None) is None

    def test_returns_none_for_blank_value(self) -> None:
        assert resolve_org_id({"configurable": {"org_id": "   "}}) is None

    def test_strips_surrounding_whitespace(self) -> None:
        assert resolve_org_id({"configurable": {"org_id": f"  {ORG} "}}) == ORG

    def test_coerces_integer_org_id(self) -> None:
        assert resolve_org_id({"configurable": {"org_id": 7}}) == "7"

    def test_ignores_boolean_org_id(self) -> None:
        """bool is an int subclass — True must not become the org "1"."""
        assert resolve_org_id({"configurable": {"org_id": True}}) is None

    def test_ignores_non_mapping_configurable(self) -> None:
        assert resolve_org_id({"configurable": "nope"}) is None

    def test_honours_configured_key_name(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_ID_CONFIG_KEY", "tenant")
        assert resolve_org_id({"configurable": {"tenant": ORG}}) == ORG


class TestLimitedOrgId:
    CONFIG = {"configurable": {"org_id": ORG}}

    @pytest.fixture(autouse=True)
    def exempt_frontend(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_EXEMPT_TRIGGERS", "user_message, user_resume")
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_TRIGGER_METADATA_KEY", "trigger")

    @pytest.mark.parametrize("trigger", ["user_message", "user_resume", " user_message "])
    def test_exempt_trigger_is_not_limited(self, trigger: str) -> None:
        assert limited_org_id(self.CONFIG, {"trigger": trigger}) is None

    @pytest.mark.parametrize("trigger", ["wakeup", "agent_dispatch", "inbox_message", "User_Message", ""])
    def test_other_triggers_count_against_the_org(self, trigger: str) -> None:
        assert limited_org_id(self.CONFIG, {"trigger": trigger}) == ORG

    def test_run_without_a_trigger_counts_against_the_org(self) -> None:
        assert limited_org_id(self.CONFIG, {}) == ORG
        assert limited_org_id(self.CONFIG, None) == ORG

    def test_non_string_trigger_counts_against_the_org(self) -> None:
        assert limited_org_id(self.CONFIG, {"trigger": ["user_message"]}) == ORG

    def test_nothing_is_exempt_when_the_list_is_empty(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_EXEMPT_TRIGGERS", " , ")
        assert limited_org_id(self.CONFIG, {"trigger": "user_message"}) == ORG

    def test_honours_configured_metadata_key(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_TRIGGER_METADATA_KEY", "source")
        assert limited_org_id(self.CONFIG, {"source": "user_message"}) is None
        assert limited_org_id(self.CONFIG, {"trigger": "user_message"}) == ORG

    def test_exempt_run_still_resolves_its_tenant(self) -> None:
        """The completion webhook names the tenant through resolve_org_id, exempt or not."""
        assert resolve_org_id(self.CONFIG, {"trigger": "user_message"}) == ORG


class TestLimitLookup:
    def test_uses_default_when_no_override(self, limits: None) -> None:
        assert limit_for(ORG) == 2

    def test_override_wins(self, monkeypatch: pytest.MonkeyPatch, limits: None) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_OVERRIDES", f'{{"{ORG}": 40}}')
        assert limit_for(ORG) == 40
        assert limit_for("other-org") == 2

    def test_max_limit_spans_default_and_overrides(self, monkeypatch: pytest.MonkeyPatch, limits: None) -> None:
        monkeypatch.setattr(settings.run_limits, "ORG_RUN_LIMIT_OVERRIDES", f'{{"{ORG}": 40}}')
        assert max_limit() == 40

    def test_max_limit_without_overrides_is_the_default(self, limits: None) -> None:
        assert max_limit() == 2


class TestLimitDecision:
    def test_at_capacity_when_active_reaches_limit(self) -> None:
        assert LimitDecision(org_id=ORG, active=2, limit=2).at_capacity

    def test_not_at_capacity_below_limit(self) -> None:
        assert not LimitDecision(org_id=ORG, active=1, limit=2).at_capacity


class TestStaleRunsAreNotCounted:
    async def test_count_query_excludes_expired_leases_and_old_rows(self, limits: None) -> None:
        """The count must filter on lease expiry and age, not just status."""
        session = _session(execute=[], scalar=0)

        await run_limits.count_active_runs(session, ORG)

        rendered = str(session.scalar.await_args.args[0])
        assert "lease_expires_at" in rendered
        assert "created_at" in rendered


class TestOverdueQueuedRuns:
    async def test_only_org_blocked_runs_count_from_reason_timestamp(
        self,
        limits: None,
    ) -> None:
        session = _session(execute=[_result(rows=[])])

        await run_limits.find_overdue_queued_runs(session, batch_size=10)

        statement = str(session.execute.await_args.args[0])
        assert "pending_reason" in statement
        assert "pending_reason_at" in statement
        assert "created_at" not in statement

    async def test_reports_how_long_each_run_has_waited(self, limits: None) -> None:
        held_since = datetime.now(UTC) - timedelta(hours=3)
        session = _session(execute=[_result(rows=[("run-1", "thread-1", ORG, held_since)])])

        [run] = await run_limits.find_overdue_queued_runs(session, batch_size=10)

        assert run.run_id == "run-1"
        assert run.org_id == ORG
        assert 3 * 3600 <= run.waited_seconds < 3 * 3600 + 60
