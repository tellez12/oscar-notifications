"""Booking model and status enum."""
import uuid
from datetime import datetime
from enum import Enum

from sqlalchemy import DateTime, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base
from app.models.mixins import TimestampMixin


class BookingStatus(str, Enum):
    PENDING = "PENDING"
    CONFIRMED = "CONFIRMED"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"


class Booking(Base, TimestampMixin):
    """
    A mobility booking. Transitions go through the state machine in app/state_machine/,
    which also writes the outbox event before you commit.
    """

    __tablename__ = "bookings"

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    reference_code: Mapped[str] = mapped_column(String(32), unique=True, nullable=False, index=True)
    customer_id: Mapped[uuid.UUID] = mapped_column(nullable=False, index=True)
    dealer_id: Mapped[uuid.UUID] = mapped_column(nullable=False, index=True)
    vehicle_type: Mapped[str] = mapped_column(String(32), nullable=False)
    pickup_location: Mapped[str] = mapped_column(String(255), nullable=False)
    dropoff_location: Mapped[str] = mapped_column(String(255), nullable=False)
    scheduled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[BookingStatus] = mapped_column(String(16), nullable=False, default=BookingStatus.PENDING)
    cancellation_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
