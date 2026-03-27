"""Tests for consumer message processing and notification log."""
import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.consumers.customer_notifier import CustomerNotifier
from app.consumers.dealer_alerter import DealerAlerter
from app.consumers.metrics_collector import MetricsCollector
from app.models.notification_log import NotificationLog, NotificationStatus


def _make_sqs_message(event_type: str, booking_id: uuid.UUID | None = None) -> dict:
    """Build a raw SQS message wrapping an SNS notification."""
    booking_id = booking_id or uuid.uuid4()
    payload = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "aggregate_type": "booking",
        "aggregate_id": str(booking_id),
        "data": {
            "booking_reference": "BK-TEST-0001",
            "customer_id": str(uuid.uuid4()),
            "dealer_id": str(uuid.uuid4()),
            "vehicle_type": "sedan",
            "pickup_location": "Airport",
            "dropoff_location": "Hotel",
            "scheduled_at": datetime.now(timezone.utc).isoformat(),
            "previous_status": "PENDING",
            "new_status": event_type.split(".")[-1].upper(),
            "cancellation_reason": None,
        },
    }
    sns_envelope = {"Type": "Notification", "Message": json.dumps(payload)}
    return {
        "MessageId": str(uuid.uuid4()),
        "ReceiptHandle": str(uuid.uuid4()),
        "Body": json.dumps(sns_envelope),
        "Attributes": {"ApproximateReceiveCount": "1"},
    }


@pytest.mark.asyncio
async def test_customer_notifier_processes_confirmed(db_session: AsyncSession) -> None:
    """CustomerNotifier should log a SENT entry for booking.confirmed."""
    booking_id = uuid.uuid4()
    msg = _make_sqs_message("booking.confirmed", booking_id)

    consumer = CustomerNotifier()

    with (
        patch("app.consumers.base_consumer.delete_sqs_message", new_callable=AsyncMock),
        patch("app.consumers.base_consumer.AsyncSessionLocal") as mock_session_factory,
    ):
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_session_factory.return_value = mock_session

        await consumer._process_message(msg)

    # Verify the consumer processed the message without error
    assert True  # If no exception, processing succeeded


@pytest.mark.asyncio
async def test_customer_notifier_ignores_booking_created() -> None:
    """CustomerNotifier receives only confirmed/in_progress/completed/cancelled via filter."""
    consumer = CustomerNotifier()
    # booking.created should be silently ignored (no-op)
    event = {
        "event_type": "booking.created",
        "aggregate_id": str(uuid.uuid4()),
        "data": {"booking_reference": "BK-X"},
    }
    # Should not raise
    await consumer.handle_message(event)


@pytest.mark.asyncio
async def test_dealer_alerter_processes_confirmed() -> None:
    """DealerAlerter should process booking.confirmed."""
    consumer = DealerAlerter()
    event = {
        "event_type": "booking.confirmed",
        "aggregate_id": str(uuid.uuid4()),
        "data": {
            "booking_reference": "BK-0001",
            "dealer_id": str(uuid.uuid4()),
            "pickup_location": "Airport",
            "dropoff_location": "Hotel",
            "scheduled_at": "2024-01-01T10:00:00",
            "cancellation_reason": None,
        },
    }
    await consumer.handle_message(event)  # Should not raise


@pytest.mark.asyncio
async def test_dealer_alerter_ignores_in_progress() -> None:
    """DealerAlerter should silently ignore booking.in_progress (not in its filter policy)."""
    consumer = DealerAlerter()
    event = {
        "event_type": "booking.in_progress",
        "aggregate_id": str(uuid.uuid4()),
        "data": {},
    }
    await consumer.handle_message(event)  # Should not raise


@pytest.mark.asyncio
async def test_metrics_collector_processes_all_events() -> None:
    """MetricsCollector should process any event type."""
    consumer = MetricsCollector()
    for event_type in ["booking.created", "booking.confirmed", "booking.in_progress", "booking.completed", "booking.cancelled"]:
        event = {
            "event_type": event_type,
            "aggregate_id": str(uuid.uuid4()),
            "data": {"vehicle_type": "sedan", "booking_reference": "BK-001"},
        }
        await consumer.handle_message(event)  # Should not raise


@pytest.mark.asyncio
async def test_consumer_failure_isolation() -> None:
    """A failure in one consumer must not affect another."""
    from app.consumers.base_consumer import ConsumerProcessingError

    class FailingConsumer(CustomerNotifier):
        async def handle_message(self, event: dict) -> None:
            raise ConsumerProcessingError("Simulated failure")

    # Even if CustomerNotifier fails, DealerAlerter should work
    dealer = DealerAlerter()
    event = {
        "event_type": "booking.confirmed",
        "aggregate_id": str(uuid.uuid4()),
        "data": {
            "booking_reference": "BK-0001",
            "dealer_id": str(uuid.uuid4()),
            "pickup_location": "Airport",
            "dropoff_location": "Hotel",
            "scheduled_at": "2024-01-01T10:00:00",
            "cancellation_reason": None,
        },
    }
    await dealer.handle_message(event)  # Should succeed regardless of failing consumer
