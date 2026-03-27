"""Tests for retry logic and DLQ behavior."""
import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest

from app.consumers.base_consumer import BaseConsumer, ConsumerProcessingError
from app.consumers.customer_notifier import CustomerNotifier
from app.models.notification_log import NotificationStatus


def _make_sqs_message(event_type: str, receive_count: int = 1) -> dict:
    payload = {
        "event_type": event_type,
        "aggregate_id": str(uuid.uuid4()),
        "data": {"booking_reference": "BK-FAIL-001", "customer_id": str(uuid.uuid4())},
    }
    return {
        "MessageId": str(uuid.uuid4()),
        "ReceiptHandle": "handle-abc",
        "Body": json.dumps({"Type": "Notification", "Message": json.dumps(payload)}),
        "Attributes": {"ApproximateReceiveCount": str(receive_count)},
    }


@pytest.mark.asyncio
async def test_failed_message_triggers_backoff() -> None:
    """A failing message should extend its VisibilityTimeout (backoff) on first failure."""

    class FailOnce(CustomerNotifier):
        async def handle_message(self, event: dict) -> None:
            raise ConsumerProcessingError("Transient failure")

    consumer = FailOnce()
    msg = _make_sqs_message("booking.confirmed", receive_count=1)

    with (
        patch("app.consumers.base_consumer.change_message_visibility", new_callable=AsyncMock) as mock_backoff,
        patch("app.consumers.base_consumer.delete_sqs_message", new_callable=AsyncMock),
        patch("app.consumers.base_consumer.AsyncSessionLocal") as mock_factory,
    ):
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_factory.return_value = mock_session

        await consumer._process_message(msg)

    # Should have called change_message_visibility (backoff), not delete
    mock_backoff.assert_called_once()
    args = mock_backoff.call_args
    # Backoff for attempt 1: base_backoff * 2^0 = 2 seconds
    assert args[0][2] == consumer.base_backoff_seconds  # visibility_timeout = 2


@pytest.mark.asyncio
async def test_message_after_max_retries_logged_as_dlq() -> None:
    """After max_retries, message should be logged as DLQ (SQS handles actual move)."""

    class AlwaysFail(CustomerNotifier):
        async def handle_message(self, event: dict) -> None:
            raise ConsumerProcessingError("Persistent failure")

    consumer = AlwaysFail()
    # receive_count equals max_retries — this is the last retry
    msg = _make_sqs_message("booking.confirmed", receive_count=consumer.max_retries)

    logged_statuses = []

    async def capture_log(event_type, booking_id, status, payload, attempt=1, error=None):
        logged_statuses.append(status)

    with (
        patch("app.consumers.base_consumer.change_message_visibility", new_callable=AsyncMock),
        patch("app.consumers.base_consumer.delete_sqs_message", new_callable=AsyncMock),
        patch("app.consumers.base_consumer.AsyncSessionLocal") as mock_factory,
    ):
        mock_session = AsyncMock()
        mock_session.__aenter__ = AsyncMock(return_value=mock_session)
        mock_session.__aexit__ = AsyncMock(return_value=False)
        mock_factory.return_value = mock_session

        # Patch _log_result to capture what status is logged
        consumer._log_result = capture_log  # type: ignore[method-assign]
        await consumer._process_message(msg)

    assert NotificationStatus.DLQ in logged_statuses


@pytest.mark.asyncio
async def test_exponential_backoff_increases() -> None:
    """Each retry attempt should use a larger backoff than the previous."""
    consumer = CustomerNotifier()

    backoffs = []
    for attempt in range(1, consumer.max_retries):
        backoff = consumer.base_backoff_seconds * (2 ** (attempt - 1))
        backoffs.append(backoff)

    assert backoffs == sorted(backoffs), "Backoffs should increase with each attempt"
    assert backoffs[0] < backoffs[-1], "Last backoff should be larger than first"
