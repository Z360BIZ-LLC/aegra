"""Fakes for tests that follow a run to its completion webhook."""

from typing import Any

from aegra_api.models.run_job import RunJob
from aegra_api.services.webhook_delivery import RunOutcome, report_run


async def finalize_and_report(
    run_id: str,
    _thread_id: str,
    *,
    status: str,
    webhook_job: RunJob | None,
    error: str | None = None,
    error_type: str = "Error",
    cancelled: bool = False,
    **_: Any,
) -> bool:
    """``finalize_run`` when its update wins: it commits the terminal status and reports the run."""
    error_info = {"error": error_type, "message": error} if error is not None else None
    report_run(webhook_job, RunOutcome(status=status, error=error_info, cancelled=cancelled), run_id=run_id)
    return True
