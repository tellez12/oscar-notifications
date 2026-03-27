"""NotificationLog model — full audit trail of consumer actions."""
import uuid
from datetime import datetime
from enum import Enum
from typing import Any

from sqlalchemy import DateTime, Integer, JSON, String, Text, func
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


class NotificationStatus(str, Enum):
    SENT = "SENT"
    FAILED = "FAILED"
    DLQ = "DLQ"


class NotificationLog(Base):
    """
    Audit trail for every consumer action — SENT, FAILED, or DLQ.
    The main thing this table answers: "did booking X actually reach consumer Y?"
    """

    __tablename__ = "notification_logs"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    booking_id: Mapped[uuid.UUID] = mapped_column(nullable=False, index=True)
    consumer_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    status: Mapped[NotificationStatus] = mapped_column(String(8), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    attempt_count: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
