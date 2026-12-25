"""Record why a rider was chosen, and allow dispatch jobs to be parked as EXHAUSTED

Revision ID: 0005_dispatch_reason
Revises: 0004_create_dispatch_tables
Create Date: 2026-12-25
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0005_dispatch_reason"
down_revision: str | None = "0004_create_dispatch_tables"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "dispatch_offers",
        sa.Column("assignment_reason", sa.String(length=20), nullable=False, server_default="NEAREST"),
    )
    op.create_check_constraint(
        "ck_dispatch_offers_reason",
        "dispatch_offers",
        "assignment_reason IN ('NEAREST', 'BATCHED', 'SURGE')",
    )
    op.drop_constraint("ck_dispatch_jobs_status", "dispatch_jobs", type_="check")
    op.create_check_constraint(
        "ck_dispatch_jobs_status",
        "dispatch_jobs",
        "status IN ('PENDING', 'WAITING_OFFER', 'DONE', 'CANCELLED', 'EXHAUSTED')",
    )


def downgrade() -> None:
    op.execute("UPDATE dispatch_jobs SET status = 'PENDING' WHERE status = 'EXHAUSTED'")
    op.drop_constraint("ck_dispatch_jobs_status", "dispatch_jobs", type_="check")
    op.create_check_constraint(
        "ck_dispatch_jobs_status",
        "dispatch_jobs",
        "status IN ('PENDING', 'WAITING_OFFER', 'DONE', 'CANCELLED')",
    )
    op.drop_constraint("ck_dispatch_offers_reason", "dispatch_offers", type_="check")
    op.drop_column("dispatch_offers", "assignment_reason")
