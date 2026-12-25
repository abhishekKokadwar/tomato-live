"""Create actors table

Revision ID: 0001_create_actors
Revises:
Create Date: 2026-12-21
"""

from collections.abc import Sequence

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision: str = "0001_create_actors"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "actors",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("role", sa.String(length=20), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("email", sa.String(length=255), nullable=True),
        sa.Column("password_hash", sa.String(length=255), nullable=True),
        sa.Column("capacity", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("active_load", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("lat", sa.Float(), nullable=True),
        sa.Column("lng", sa.Float(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(
            "role IN ('customer', 'restaurant', 'rider', 'admin')",
            name="ck_actors_role",
        ),
        sa.CheckConstraint("capacity >= 1", name="ck_actors_capacity_positive"),
        sa.CheckConstraint(
            "active_load >= 0 AND active_load <= capacity",
            name="ck_actors_active_load_bounds",
        ),
    )
    op.create_index("ix_actors_role", "actors", ["role"])
    op.create_index("ix_actors_email", "actors", ["email"], unique=True)


def downgrade() -> None:
    op.drop_index("ix_actors_email", table_name="actors")
    op.drop_index("ix_actors_role", table_name="actors")
    op.drop_table("actors")
