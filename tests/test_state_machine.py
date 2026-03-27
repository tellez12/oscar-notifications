"""Tests for the booking state machine."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.booking import Booking, BookingStatus
from app.state_machine.booking_states import (
    TRANSITIONS,
    InvalidStateTransition,
    transition_booking,
    validate_transition,
)


@pytest.mark.asyncio
async def test_valid_pending_to_confirmed(db_session: AsyncSession, pending_booking: Booking) -> None:
    event = await transition_booking(db_session, pending_booking, BookingStatus.CONFIRMED)
    assert pending_booking.status == BookingStatus.CONFIRMED
    assert event.event_type == "booking.confirmed"
    assert event.data.previous_status == "PENDING"
    assert event.data.new_status == "CONFIRMED"


@pytest.mark.asyncio
async def test_valid_confirmed_to_in_progress(db_session: AsyncSession, confirmed_booking: Booking) -> None:
    event = await transition_booking(db_session, confirmed_booking, BookingStatus.IN_PROGRESS)
    assert confirmed_booking.status == BookingStatus.IN_PROGRESS
    assert event.event_type == "booking.in_progress"


@pytest.mark.asyncio
async def test_valid_in_progress_to_completed(db_session: AsyncSession, in_progress_booking: Booking) -> None:
    event = await transition_booking(db_session, in_progress_booking, BookingStatus.COMPLETED)
    assert in_progress_booking.status == BookingStatus.COMPLETED
    assert event.event_type == "booking.completed"


@pytest.mark.asyncio
async def test_valid_pending_to_cancelled(db_session: AsyncSession, pending_booking: Booking) -> None:
    event = await transition_booking(db_session, pending_booking, BookingStatus.CANCELLED, "Changed mind")
    assert pending_booking.status == BookingStatus.CANCELLED
    assert pending_booking.cancellation_reason == "Changed mind"
    assert event.event_type == "booking.cancelled"
    assert event.data.cancellation_reason == "Changed mind"


@pytest.mark.asyncio
async def test_invalid_pending_to_completed(db_session: AsyncSession, pending_booking: Booking) -> None:
    with pytest.raises(InvalidStateTransition):
        await transition_booking(db_session, pending_booking, BookingStatus.COMPLETED)


@pytest.mark.asyncio
async def test_invalid_completed_to_any(db_session: AsyncSession, in_progress_booking: Booking) -> None:
    # First complete it
    await transition_booking(db_session, in_progress_booking, BookingStatus.COMPLETED)
    # Then try any transition
    with pytest.raises(InvalidStateTransition):
        await transition_booking(db_session, in_progress_booking, BookingStatus.CONFIRMED)


@pytest.mark.asyncio
async def test_invalid_cancelled_to_any(db_session: AsyncSession, pending_booking: Booking) -> None:
    await transition_booking(db_session, pending_booking, BookingStatus.CANCELLED, "test")
    with pytest.raises(InvalidStateTransition):
        await transition_booking(db_session, pending_booking, BookingStatus.CONFIRMED)


def test_all_terminal_states_have_no_transitions() -> None:
    assert TRANSITIONS[BookingStatus.COMPLETED] == []
    assert TRANSITIONS[BookingStatus.CANCELLED] == []


def test_validate_transition_raises_correct_error() -> None:
    exc = None
    try:
        validate_transition(BookingStatus.COMPLETED, BookingStatus.PENDING)
    except InvalidStateTransition as e:
        exc = e
    assert exc is not None
    assert exc.from_status == BookingStatus.COMPLETED
    assert exc.to_status == BookingStatus.PENDING
