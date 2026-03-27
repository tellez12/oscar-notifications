"""
Seed script — populates sample bookings in various states with outbox + notification log entries.

Run via: python -m app.seed
Auto-triggered by docker-compose when SEED_ON_STARTUP=true.
"""
import asyncio
import logging
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app.database import AsyncSessionLocal
from app.events.event_types import BookingEventType
from app.models.booking import Booking, BookingStatus
from app.models.notification_log import NotificationLog, NotificationStatus
from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)

CUSTOMER_IDS = [
    uuid.UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
    uuid.UUID("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"),
    uuid.UUID("cccccccc-cccc-cccc-cccc-cccccccccccc"),
]
DEALER_IDS = [
    uuid.UUID("11111111-1111-1111-1111-111111111111"),
    uuid.UUID("22222222-2222-2222-2222-222222222222"),
]

now = datetime.now(timezone.utc)


def _make_payload(booking: Booking, event_type: str, prev_status: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": now.isoformat(),
        "aggregate_type": "booking",
        "aggregate_id": str(booking.id),
        "data": {
            "booking_reference": booking.reference_code,
            "customer_id": str(booking.customer_id),
            "dealer_id": str(booking.dealer_id),
            "vehicle_type": booking.vehicle_type,
            "pickup_location": booking.pickup_location,
            "dropoff_location": booking.dropoff_location,
            "scheduled_at": booking.scheduled_at.isoformat(),
            "previous_status": prev_status,
            "new_status": booking.status.value,
            "cancellation_reason": booking.cancellation_reason,
        },
    }


async def run_seed() -> None:
    async with AsyncSessionLocal() as session:
        # Skip if already seeded
        existing = (await session.execute(select(Booking).limit(1))).scalar_one_or_none()
        if existing:
            logger.info("Seed data already present, skipping.")
            return

        bookings_data = [
            # PENDING
            dict(
                id=uuid.uuid4(), reference_code="BK-20240101-SEED1",
                customer_id=CUSTOMER_IDS[0], dealer_id=DEALER_IDS[0],
                vehicle_type="sedan", pickup_location="Airport Terminal 1",
                dropoff_location="Hotel Downtown", scheduled_at=now + timedelta(days=2),
                status=BookingStatus.PENDING,
            ),
            # CONFIRMED
            dict(
                id=uuid.uuid4(), reference_code="BK-20240101-SEED2",
                customer_id=CUSTOMER_IDS[1], dealer_id=DEALER_IDS[1],
                vehicle_type="suv", pickup_location="Train Station",
                dropoff_location="Business Park", scheduled_at=now + timedelta(days=1),
                status=BookingStatus.CONFIRMED,
            ),
            # IN_PROGRESS
            dict(
                id=uuid.uuid4(), reference_code="BK-20240101-SEED3",
                customer_id=CUSTOMER_IDS[2], dealer_id=DEALER_IDS[0],
                vehicle_type="van", pickup_location="City Center",
                dropoff_location="Airport Terminal 2", scheduled_at=now - timedelta(hours=1),
                status=BookingStatus.IN_PROGRESS,
            ),
            # COMPLETED
            dict(
                id=uuid.uuid4(), reference_code="BK-20240101-SEED4",
                customer_id=CUSTOMER_IDS[0], dealer_id=DEALER_IDS[1],
                vehicle_type="sedan", pickup_location="Hotel Central",
                dropoff_location="Exhibition Center", scheduled_at=now - timedelta(days=1),
                status=BookingStatus.COMPLETED,
            ),
            # CANCELLED
            dict(
                id=uuid.uuid4(), reference_code="BK-20240101-SEED5",
                customer_id=CUSTOMER_IDS[1], dealer_id=DEALER_IDS[0],
                vehicle_type="suv", pickup_location="Marina Bay",
                dropoff_location="Old Town", scheduled_at=now + timedelta(days=3),
                status=BookingStatus.CANCELLED, cancellation_reason="Customer changed plans",
            ),
        ]

        for b_data in bookings_data:
            b = Booking(**b_data)
            session.add(b)

        await session.flush()

        # Seed outbox entries (all published) and notification logs for historical bookings
        for b_data in bookings_data:
            b_id = b_data["id"]
            b_status = b_data["status"]
            b_ref = b_data["reference_code"]

            # created event
            booking_obj = Booking(**{k: v for k, v in b_data.items()})
            # Build a minimal payload dict
            payload = {
                "event_id": str(uuid.uuid4()),
                "event_type": BookingEventType.CREATED,
                "timestamp": now.isoformat(),
                "aggregate_type": "booking",
                "aggregate_id": str(b_id),
                "data": {
                    "booking_reference": b_ref,
                    "customer_id": str(b_data["customer_id"]),
                    "dealer_id": str(b_data["dealer_id"]),
                    "vehicle_type": b_data["vehicle_type"],
                    "pickup_location": b_data["pickup_location"],
                    "dropoff_location": b_data["dropoff_location"],
                    "scheduled_at": b_data["scheduled_at"].isoformat(),
                    "previous_status": "",
                    "new_status": "PENDING",
                    "cancellation_reason": None,
                },
            }

            session.add(OutboxEvent(
                id=uuid.uuid4(),
                event_type=BookingEventType.CREATED,
                aggregate_type="booking",
                aggregate_id=b_id,
                payload=payload,
                published=True,
                published_at=now,
            ))

            # Notification log for metrics (receives all events)
            session.add(NotificationLog(
                id=uuid.uuid4(),
                event_type=BookingEventType.CREATED,
                booking_id=b_id,
                consumer_name="metrics_collector",
                status=NotificationStatus.SENT,
                payload=payload,
                attempt_count=1,
            ))

            # For non-PENDING bookings, add transition event outbox entries
            if b_status in (BookingStatus.CONFIRMED, BookingStatus.COMPLETED,
                             BookingStatus.CANCELLED, BookingStatus.IN_PROGRESS):
                evt = BookingEventType.STATUS_TO_EVENT.get(b_status.value, "")
                if evt:
                    tr_payload = {**payload, "event_type": evt,
                                  "data": {**payload["data"], "previous_status": "PENDING", "new_status": b_status.value}}
                    session.add(OutboxEvent(
                        id=uuid.uuid4(),
                        event_type=evt,
                        aggregate_type="booking",
                        aggregate_id=b_id,
                        payload=tr_payload,
                        published=True,
                        published_at=now,
                    ))
                    session.add(NotificationLog(
                        id=uuid.uuid4(),
                        event_type=evt,
                        booking_id=b_id,
                        consumer_name="customer_notifier",
                        status=NotificationStatus.SENT,
                        payload=tr_payload,
                        attempt_count=1,
                    ))
                    session.add(NotificationLog(
                        id=uuid.uuid4(),
                        event_type=evt,
                        booking_id=b_id,
                        consumer_name="metrics_collector",
                        status=NotificationStatus.SENT,
                        payload=tr_payload,
                        attempt_count=1,
                    ))

        await session.commit()
        logger.info("Seeded 5 sample bookings with outbox + notification log entries.")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(message)s")
    asyncio.run(run_seed())
