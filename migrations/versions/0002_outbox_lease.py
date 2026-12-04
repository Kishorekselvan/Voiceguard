"""Add outbox lease columns for durable failure recovery.

Revision ID: 0002_outbox_lease
Revises: 0001_initial
Create Date: 2026-12-04
"""

import sqlalchemy as sa
from alembic import op

revision = "0002_outbox_lease"
down_revision = "0001_initial"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("outbox_events", sa.Column("locked_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("outbox_events", sa.Column("locked_by", sa.String(length=128), nullable=True))
    op.create_index("ix_outbox_status_locked_at", "outbox_events", ["status", "locked_at"])


def downgrade() -> None:
    op.drop_index("ix_outbox_status_locked_at", table_name="outbox_events")
    op.drop_column("outbox_events", "locked_by")
    op.drop_column("outbox_events", "locked_at")
