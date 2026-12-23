"""Unit tests for the rules deciding when a background run folds into a waiting one."""

from typing import Any

import pytest

from aegra_api.models import User
from aegra_api.models.run_job import RunBehavior, RunExecution, RunIdentity, RunJob
from aegra_api.observability.span_enrichment import merge_run_metadata
from aegra_api.services.run_coalescing import is_coalescable, merge_key, merged_execution_params, run_triggers
from aegra_api.settings import settings

BACKGROUND = "inbox_call"
FRONTEND = "user_message"


@pytest.fixture(autouse=True)
def _coalesce_background_triggers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings.run_coalesce, "RUN_COALESCE_TRIGGERS", f"{BACKGROUND},agent_dispatch")


def _message(content: str) -> dict[str, Any]:
    return {"type": "human", "content": content}


def _params(
    *contents: str,
    trigger: str | None = BACKGROUND,
    configurable: dict[str, Any] | None = None,
    extra_input: dict[str, Any] | None = None,
    command: dict[str, Any] | None = None,
    webhook: str | None = "https://app.test/webhook/7",
    strategy: str = "enqueue",
    user: User | None = None,
    correlation_id: str = "req-1",
) -> dict[str, Any]:
    """Execution params exactly as run creation stores them."""
    input_data = None if command else {"messages": [_message(c) for c in contents], **(extra_input or {})}
    job = RunJob(
        identity=RunIdentity(run_id="r", thread_id="t", graph_id="deep_agent"),
        user=user or User(identity="7-z360"),
        execution=RunExecution(
            input_data=input_data,
            config={"configurable": configurable or {"org_id": "7-z360", "z360_user_id": 3}},
            command=command,
        ),
        behavior=RunBehavior(multitask_strategy=strategy, webhook_url=webhook),
        run_metadata={"trigger": trigger} if trigger else {},
    )
    params = job.to_execution_params()
    params["trace"] = {"correlation_id": correlation_id}
    return params


class TestIsCoalescable:
    def test_a_listed_background_trigger_with_new_messages_takes_part(self) -> None:
        assert is_coalescable(_params("call ended"))

    def test_a_trigger_that_is_not_listed_never_takes_part(self) -> None:
        assert not is_coalescable(_params("hi", trigger=FRONTEND))
        assert not is_coalescable(_params("hi", trigger=None))

    def test_nothing_takes_part_when_no_trigger_is_listed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings.run_coalesce, "RUN_COALESCE_TRIGGERS", "")
        assert not is_coalescable(_params("call ended"))

    def test_a_resume_never_takes_part(self) -> None:
        assert not is_coalescable(_params(command={"resume": True}))

    def test_a_run_without_an_input_message_list_never_takes_part(self) -> None:
        params = _params("x")
        params["execution"]["input_data"] = {"value": "x"}
        assert not is_coalescable(params)

    def test_a_run_that_does_not_queue_never_takes_part(self) -> None:
        assert not is_coalescable(_params("x", strategy="reject"))


class TestMergeKey:
    def test_runs_differing_only_in_messages_trigger_and_request_match(self) -> None:
        waiting = _params("first", correlation_id="req-1")
        new = _params("second", "third", trigger="agent_dispatch", correlation_id="req-2")
        assert merge_key(waiting) == merge_key(new)

    def test_a_run_that_already_merged_another_trigger_still_matches(self) -> None:
        waiting = merged_execution_params(_params("first"), _params("second", trigger="agent_dispatch"))
        assert merge_key(waiting) == merge_key(_params("third"))

    def test_auth_claims_beyond_the_identity_do_not_block_a_merge(self) -> None:
        new = _params("second", user=User(identity="7-z360", permissions=["runs:create"]))
        assert merge_key(_params("first")) == merge_key(new)

    @pytest.mark.parametrize(
        "difference",
        [
            {"configurable": {"org_id": "7-z360", "z360_user_id": 4}},
            {"webhook": "https://app.test/webhook/other"},
            {"extra_input": {"surface": "inbox"}},
            {"user": User(identity="8-other")},
        ],
        ids=["another-user", "another-webhook", "other-input-state", "another-tenant"],
    )
    def test_runs_that_would_run_differently_do_not_match(self, difference: dict[str, Any]) -> None:
        assert merge_key(_params("first")) != merge_key(_params("second", **difference))


class TestMergedExecutionParams:
    def test_new_messages_follow_the_waiting_ones_in_order(self) -> None:
        merged = merged_execution_params(_params("e1"), _params("e2", "e3"))
        merged = merged_execution_params(merged, _params("e4"))

        contents = [m["content"] for m in merged["execution"]["input_data"]["messages"]]
        assert contents == ["e1", "e2", "e3", "e4"]

    def test_the_merge_count_includes_the_waiting_run(self) -> None:
        merged = merged_execution_params(_params("e1"), _params("e2"))
        assert merged["run_metadata"]["coalesced_runs"] == 2
        merged = merged_execution_params(merged, _params("e3"))
        assert merged["run_metadata"]["coalesced_runs"] == 3

    def test_the_waiting_run_keeps_its_own_trigger(self) -> None:
        merged = merged_execution_params(_params("e1"), _params("e2", trigger="agent_dispatch"))
        assert merged["run_metadata"]["trigger"] == BACKGROUND

    def test_every_merged_trigger_is_recorded_once_in_order(self) -> None:
        merged = merged_execution_params(_params("e1"), _params("e2", trigger="agent_dispatch"))
        merged = merged_execution_params(merged, _params("e3"))
        merged = merged_execution_params(merged, _params("e4", trigger="agent_dispatch"))
        assert run_triggers(merged["run_metadata"]) == [BACKGROUND, "agent_dispatch"]

    def test_tracing_keeps_the_merged_triggers(self) -> None:
        merged = merged_execution_params(_params("e1"), _params("e2", trigger="agent_dispatch"))
        traced = merge_run_metadata(merged["run_metadata"], {"run_id": "r"})
        assert run_triggers(traced) == [BACKGROUND, "agent_dispatch"]

    def test_a_run_that_never_merged_has_only_its_own_trigger(self) -> None:
        assert run_triggers(_params("e1")["run_metadata"]) == [BACKGROUND]
        assert run_triggers(_params("e1", trigger=None)["run_metadata"]) == []
