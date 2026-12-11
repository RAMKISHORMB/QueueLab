"""Add processing_started_at and last_heartbeat_at for orphaned job recovery."""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "0002_add_recovery_timestamps"
down_revision = "0001_initial_jobs_table"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("processing_started_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("jobs", sa.Column("last_heartbeat_at", sa.DateTime(timezone=True), nullable=True))


def downgrade() -> None:
    op.drop_column("jobs", "last_heartbeat_at")
    op.drop_column("jobs", "processing_started_at")
