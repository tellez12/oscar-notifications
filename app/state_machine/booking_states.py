"""
Booking state machine.

Enforces valid transitions and writes an outbox event inside the caller's
transaction. If the commit fails, neither the status change nor the event
persists — they live and die together.
"""
import logging
import uuid
from datetime import datetime, timezone

from sqlalchemy.ext.asyncio import AsyncSession

from app.events.event_types import BookingEventType
from app.events.publisher import write_to_outbox
from app.models.booking import Booking, BookingStatus
from app.schemas.events import BookingEvent, BookingEventData

logger = logging.getLogger(__name__)


class InvalidStateTransition(Exception):
    """Raised when a requested booking state transition is not permitted."""

    def __init__(self, from_status: BookingStatus, to_status: BookingStatus) -> None:
        self.from_status = from_status
        self.to_status = to_status
        super().__init__(
            f"Cannot transition booking from {str(from_status)} to {str(to_status)}. "
            f"Allowed from {str(from_status)}: {[s.value for s in TRANSITIONS.get(BookingStatus(str(from_status)), [])]}"
        )


# Authoritative transition table — anything not listed here raises InvalidStateTransition
TRANSITIONS: dict[BookingStatus, list[BookingStatus]] = {
    BookingStatus.PENDING: [BookingStatus.CONFIRMED, BookingStatus.CANCELLED],
    BookingStatus.CONFIRMED: [BookingStatus.IN_PROGRESS, BookingStatus.CANCELLED],
    BookingStatus.IN_PROGRESS: [BookingStatus.COMPLETED, BookingStatus.CANCELLED],
    BookingStatus.COMPLETED: [],
    BookingStatus.CANCELLED: [],
}


def validate_transition(current: BookingStatus, target: BookingStatus) -> None:
    """Raise InvalidStateTransition if the move isn't in the table."""
    allowed = TRANSITIONS.get(current, [])
    if target not in allowed:
        raise InvalidStateTransition(current, target)


def _build_event(
    booking: Booking,
    event_type: str,
    previous_status: BookingStatus,
) -> BookingEvent:
    return BookingEvent(
        event_id=uuid.uuid4(),
        event_type=event_type,
        timestamp=datetime.now(timezone.utc),
        aggregate_type="booking",
        aggregate_id=booking.id,
        data=BookingEventData(
            booking_reference=booking.reference_code,
            customer_id=booking.customer_id,
            dealer_id=booking.dealer_id,
            vehicle_type=booking.vehicle_type,
            pickup_location=booking.pickup_location,
            dropoff_location=booking.dropoff_location,
            scheduled_at=booking.scheduled_at,
            previous_status=previous_status.value,
            new_status=booking.status.value,
            cancellation_reason=booking.cancellation_reason,
        ),
    )


async def transition_booking(
    session: AsyncSession,
    booking: Booking,
    new_status: BookingStatus,
    cancellation_reason: str | None = None,
) -> BookingEvent:
    """
    Transition a booking to new_status and write the outbox event in the same transaction.

    Caller is responsible for committing. On rollback, neither the status change
    nor the outbox row persists.
    """
    current_status = BookingStatus(booking.status)
    validate_transition(current_status, new_status)

    previous_status = current_status
    event_type = BookingEventType.STATUS_TO_EVENT[new_status.value]

    booking.status = new_status
    booking.updated_at = datetime.now(timezone.utc)
    if cancellation_reason is not None:
        booking.cancellation_reason = cancellation_reason

    event = _build_event(booking, event_type, previous_status)

    await write_to_outbox(session, event)

    logger.info(
        "Booking %s transitioned %s → %s (event: %s)",
        booking.id, previous_status.value, new_status.value, event_type,
    )
    return event


async def create_booking_event(session: AsyncSession, booking: Booking) -> BookingEvent:
    """Write the booking.created outbox event. Call this after INSERT, before commit."""
    event = BookingEvent(
        event_id=uuid.uuid4(),
        event_type=BookingEventType.CREATED,
        timestamp=datetime.now(timezone.utc),
        aggregate_type="booking",
        aggregate_id=booking.id,
        data=BookingEventData(
            booking_reference=booking.reference_code,
            customer_id=booking.customer_id,
            dealer_id=booking.dealer_id,
            vehicle_type=booking.vehicle_type,
            pickup_location=booking.pickup_location,
            dropoff_location=booking.dropoff_location,
            scheduled_at=booking.scheduled_at,
            previous_status="",
            new_status=BookingStatus.PENDING.value,
        ),
    )
    await write_to_outbox(session, event)
    logger.info("Booking %s created event written to outbox", booking.id)
    return event
