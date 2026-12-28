"""add run webhook outbox

Revision ID: e7c2a9d41f53
Revises: d4e8f2a1b6c9
Create Date: 2026-12-28 00:00:00.000000

"""

import sqlalchemy as sa

from alembic import op

# revision identifiers, used by Alembic.
revision = "e7c2a9d41f53"
down_revision = "d4e8f2a1b6c9"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # One row per run whose completion webhook is not delivered yet; deleted on delivery.
    # No foreign key to runs: stateless runs delete their row before the webhook lands.
    op.create_table(
        "run_webhook_outbox",
        sa.Column("run_id", sa.Text(), primary_key=True),
        sa.Column("thread_id", sa.Text(), nullable=False),
        sa.Column("webhook_url", sa.Text(), nullable=False),
        sa.Column("org_id", sa.Text(), nullable=True),
        sa.Column("run_status", sa.Text(), nullable=False),
        # JSON text, not JSONB: JSONB rejects the \u0000 escape a run's text can carry.
        sa.Column("payload", sa.Text(), nullable=False),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("next_attempt_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("claimed_until", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), server_default=sa.text("now()"), nullable=False),
    )
    op.create_index("idx_run_webhook_outbox_next_attempt", "run_webhook_outbox", ["next_attempt_at"])


def downgrade() -> None:
    op.drop_index("idx_run_webhook_outbox_next_attempt", table_name="run_webhook_outbox")
    op.drop_table("run_webhook_outbox")
