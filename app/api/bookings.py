"""Booking CRUD and state transition endpoints."""
import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.models.booking import Booking, BookingStatus
from app.schemas.booking import BookingCreate, BookingListResponse, BookingResponse, CancelRequest
from app.state_machine.booking_states import (
    InvalidStateTransition,
    create_booking_event,
    transition_booking,
)

router = APIRouter(prefix="/bookings", tags=["Bookings"])
logger = logging.getLogger(__name__)


def _generate_reference_code() -> str:
    date_part = datetime.now(timezone.utc).strftime("%Y%m%d")
    suffix = uuid.uuid4().hex[:4].upper()
    return f"BK-{date_part}-{suffix}"


async def _get_booking_or_404(session: AsyncSession, booking_id: uuid.UUID) -> Booking:
    result = await session.execute(select(Booking).where(Booking.id == booking_id))
    booking = result.scalar_one_or_none()
    if booking is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"Booking {booking_id} not found")
    return booking


@router.post("", response_model=BookingResponse, status_code=status.HTTP_201_CREATED, summary="Create a booking")
async def create_booking(
    data: BookingCreate,
    session: AsyncSession = Depends(get_db),
) -> BookingResponse:
    """Create a new booking in PENDING status and emit booking.created event."""
    booking = Booking(
        id=uuid.uuid4(),
        reference_code=_generate_reference_code(),
        customer_id=data.customer_id,
        dealer_id=data.dealer_id,
        vehicle_type=data.vehicle_type,
        pickup_location=data.pickup_location,
        dropoff_location=data.dropoff_location,
        scheduled_at=data.scheduled_at,
        status=BookingStatus.PENDING,
    )
    session.add(booking)
    await session.flush()

    await create_booking_event(session, booking)
    await session.commit()
    await session.refresh(booking)

    logger.info("Created booking %s (ref=%s)", booking.id, booking.reference_code)
    return BookingResponse.model_validate(booking)


@router.get("", response_model=list[BookingListResponse], summary="List bookings")
async def list_bookings(
    booking_status: BookingStatus | None = Query(None, alias="status"),
    customer_id: uuid.UUID | None = Query(None),
    dealer_id: uuid.UUID | None = Query(None),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_db),
) -> list[BookingListResponse]:
    """List bookings with optional filters."""
    stmt = select(Booking).order_by(Booking.created_at.desc()).limit(limit).offset(offset)
    if booking_status:
        stmt = stmt.where(Booking.status == booking_status.value)
    if customer_id:
        stmt = stmt.where(Booking.customer_id == customer_id)
    if dealer_id:
        stmt = stmt.where(Booking.dealer_id == dealer_id)
    result = await session.execute(stmt)
    return [BookingListResponse.model_validate(b) for b in result.scalars().all()]


@router.get("/{booking_id}", response_model=BookingResponse, summary="Get booking details")
async def get_booking(
    booking_id: uuid.UUID,
    session: AsyncSession = Depends(get_db),
) -> BookingResponse:
    booking = await _get_booking_or_404(session, booking_id)
    return BookingResponse.model_validate(booking)


async def _transition_endpoint(
    booking_id: uuid.UUID,
    new_status: BookingStatus,
    session: AsyncSession,
    cancellation_reason: str | None = None,
) -> BookingResponse:
    """Shared logic for all state transition endpoints."""
    booking = await _get_booking_or_404(session, booking_id)
    try:
        await transition_booking(session, booking, new_status, cancellation_reason)
        await session.commit()
        await session.refresh(booking)
        return BookingResponse.model_validate(booking)
    except InvalidStateTransition as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc


@router.post("/{booking_id}/confirm", response_model=BookingResponse, summary="Confirm a booking")
async def confirm_booking(
    booking_id: uuid.UUID,
    session: AsyncSession = Depends(get_db),
) -> BookingResponse:
    """Transition booking PENDING → CONFIRMED. Emits booking.confirmed."""
    return await _transition_endpoint(booking_id, BookingStatus.CONFIRMED, session)


@router.post("/{booking_id}/start", response_model=BookingResponse, summary="Start a booking")
async def start_booking(
    booking_id: uuid.UUID,
    session: AsyncSession = Depends(get_db),
) -> BookingResponse:
    """Transition booking CONFIRMED → IN_PROGRESS. Emits booking.in_progress."""
    return await _transition_endpoint(booking_id, BookingStatus.IN_PROGRESS, session)


@router.post("/{booking_id}/complete", response_model=BookingResponse, summary="Complete a booking")
async def complete_booking(
    booking_id: uuid.UUID,
    session: AsyncSession = Depends(get_db),
) -> BookingResponse:
    """Transition booking IN_PROGRESS → COMPLETED. Emits booking.completed."""
    return await _transition_endpoint(booking_id, BookingStatus.COMPLETED, session)


@router.post("/{booking_id}/cancel", response_model=BookingResponse, summary="Cancel a booking")
async def cancel_booking(
    booking_id: uuid.UUID,
    body: CancelRequest,
    session: AsyncSession = Depends(get_db),
) -> BookingResponse:
    """Transition booking to CANCELLED from any non-terminal state. Emits booking.cancelled."""
    return await _transition_endpoint(booking_id, BookingStatus.CANCELLED, session, body.reason)
