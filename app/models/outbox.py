"""Transactional Outbox model — guaranteed event delivery via DB atomicity."""
import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import Boolean, DateTime, Index, JSON, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class OutboxEvent(Base):
    """
    One row per domain event, written in the same transaction as the state change.
    The outbox worker drains this table into SNS and flips published=True.
    payload is JSON (works with both Postgres and SQLite in tests).
    """

    __tablename__ = "outbox_events"
    __table_args__ = (
        # Efficient polling: only unpublished, oldest-first
        Index("ix_outbox_published_created", "published", "created_at"),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    aggregate_type: Mapped[str] = mapped_column(String(32), nullable=False)
    aggregate_id: Mapped[uuid.UUID] = mapped_column(nullable=False, index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    published: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
