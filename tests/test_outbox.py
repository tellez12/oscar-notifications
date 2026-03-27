"""Tests for the transactional outbox pattern."""
import uuid
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.events.outbox_worker import _publish_batch
from app.models.booking import Booking, BookingStatus
from app.models.outbox import OutboxEvent
from app.state_machine.booking_states import transition_booking


@pytest.mark.asyncio
async def test_state_change_writes_outbox_in_same_transaction(
    db_session: AsyncSession, pending_booking: Booking
) -> None:
    """State change and outbox event must be committed atomically."""
    await transition_booking(db_session, pending_booking, BookingStatus.CONFIRMED)
    await db_session.commit()

    # Verify outbox entry exists
    result = await db_session.execute(
        select(OutboxEvent).where(
            OutboxEvent.aggregate_id == pending_booking.id,
            OutboxEvent.event_type == "booking.confirmed",
        )
    )
    outbox_event = result.scalar_one_or_none()
    assert outbox_event is not None
    assert outbox_event.published is False
    assert outbox_event.aggregate_type == "booking"
    assert outbox_event.payload["event_type"] == "booking.confirmed"


@pytest.mark.asyncio
async def test_outbox_worker_marks_event_as_published(db_session: AsyncSession, pending_booking: Booking) -> None:
    """Outbox worker should publish to SNS and mark outbox row as published."""
    await transition_booking(db_session, pending_booking, BookingStatus.CONFIRMED)
    await db_session.commit()

    published_calls = []

    async def mock_publish(event_type: str, payload: dict, **kwargs) -> str:
        published_calls.append({"event_type": event_type, "payload": payload})
        return str(uuid.uuid4())

    with patch("app.events.outbox_worker.publish_to_sns", side_effect=mock_publish):
        count = await _publish_batch(db_session)

    assert count == 1
    assert len(published_calls) == 1
    assert published_calls[0]["event_type"] == "booking.confirmed"

    # Verify marked published
    result = await db_session.execute(
        select(OutboxEvent).where(
            OutboxEvent.aggregate_id == pending_booking.id,
            OutboxEvent.event_type == "booking.confirmed",
        )
    )
    outbox_event = result.scalar_one_or_none()
    assert outbox_event is not None
    assert outbox_event.published is True
    assert outbox_event.published_at is not None


@pytest.mark.asyncio
async def test_outbox_worker_skips_already_published(db_session: AsyncSession, pending_booking: Booking) -> None:
    """Worker should not re-publish already-published events."""
    outbox_event = OutboxEvent(
        id=uuid.uuid4(),
        event_type="booking.confirmed",
        aggregate_type="booking",
        aggregate_id=pending_booking.id,
        payload={"event_type": "booking.confirmed"},
        published=True,
    )
    db_session.add(outbox_event)
    await db_session.commit()

    publish_calls = []

    async def mock_publish(event_type: str, payload: dict, **kwargs) -> str:
        publish_calls.append(event_type)
        return str(uuid.uuid4())

    with patch("app.events.outbox_worker.publish_to_sns", side_effect=mock_publish):
        count = await _publish_batch(db_session)

    assert count == 0
    assert len(publish_calls) == 0


@pytest.mark.asyncio
async def test_outbox_worker_leaves_event_unpublished_on_sns_failure(
    db_session: AsyncSession, pending_booking: Booking
) -> None:
    """If SNS publish fails, the outbox event must remain unpublished for retry."""
    await transition_booking(db_session, pending_booking, BookingStatus.CONFIRMED)
    await db_session.commit()

    async def failing_publish(event_type: str, payload: dict, **kwargs) -> str:
        raise Exception("SNS unavailable")

    with patch("app.events.outbox_worker.publish_to_sns", side_effect=failing_publish):
        count = await _publish_batch(db_session)

    assert count == 0

    result = await db_session.execute(
        select(OutboxEvent).where(
            OutboxEvent.aggregate_id == pending_booking.id,
            OutboxEvent.published == False,  # noqa: E712
        )
    )
    unpublished = result.scalar_one_or_none()
    assert unpublished is not None
