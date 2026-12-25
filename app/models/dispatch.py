"""Database models for durable dispatch jobs and rider offers (M4).

Two tables work together:
1. `dispatch_jobs` (one row per READY order):
   Acts as our durable queue inside PostgreSQL. It is inserted in the exact same
   transaction that marks an order READY, so an order can never get stuck READY
   without a dispatch job.
2. `dispatch_offers` (one row per offer sent to a rider):
   Tracks every 30-second offer attempt. A partial UNIQUE index guarantees an
   order can have at most ONE PENDING offer at any moment.
"""

import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base


class DispatchJobStatus(str, Enum):
    PENDING = "PENDING"
    WAITING_OFFER = "WAITING_OFFER"
    DONE = "DONE"
    CANCELLED = "CANCELLED"
    EXHAUSTED = "EXHAUSTED"  # Nobody took it in time; waiting for ops to requeue.


class AssignmentReason(str, Enum):
    NEAREST = "NEAREST"
    BATCHED = "BATCHED"
    SURGE = "SURGE"


class OfferStatus(str, Enum):
    PENDING = "PENDING"
    ACCEPTED = "ACCEPTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


class DispatchJob(Base):
    __tablename__ = "dispatch_jobs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'WAITING_OFFER', 'DONE', 'CANCELLED', 'EXHAUSTED')",
            name="ck_dispatch_jobs_status",
        ),
        Index("ix_dispatch_jobs_status_next_run_at", "status", "next_run_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    # UNIQUE ensures one order can never accidentally get two dispatch jobs.
    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="RESTRICT"),
        nullable=False,
        unique=True,
    )
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=DispatchJobStatus.PENDING.value,
    )
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_run_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class DispatchOffer(Base):
    __tablename__ = "dispatch_offers"
    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'ACCEPTED', 'EXPIRED', 'CANCELLED')",
            name="ck_dispatch_offers_status",
        ),
        CheckConstraint(
            "assignment_reason IN ('NEAREST', 'BATCHED', 'SURGE')",
            name="ck_dispatch_offers_reason",
        ),
        # Partial UNIQUE index: Postgres itself forbids two active PENDING offers
        # for the same order at the same time, while allowing past EXPIRED rows.
        Index(
            "uq_dispatch_offers_one_pending_per_order",
            "order_id",
            unique=True,
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index("ix_dispatch_offers_rider_status", "rider_id", "status"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    order_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    rider_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("actors.id", ondelete="RESTRICT"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=OfferStatus.PENDING.value,
    )
    assignment_reason: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default=AssignmentReason.NEAREST.value,
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    responded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
