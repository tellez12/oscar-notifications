"""
Fan-out tests — verifies SNS filter policies route events to the correct queues.

Unit tests use the InMemoryMessageBus fixture.
Integration tests (marked @pytest.mark.integration) require LocalStack running.
"""
import uuid

import pytest

from tests.conftest import InMemoryMessageBus


def _sample_payload(event_type: str) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "aggregate_id": str(uuid.uuid4()),
        "data": {
            "booking_reference": "BK-FAN-001",
            "vehicle_type": "sedan",
        },
    }


def test_confirmed_event_reaches_all_three_queues(message_bus: InMemoryMessageBus) -> None:
    """booking.confirmed → customer + dealer + metrics."""
    message_bus.publish_to_sns("booking.confirmed", _sample_payload("booking.confirmed"))

    assert len(message_bus.queues["customer"].messages) == 1
    assert len(message_bus.queues["dealer"].messages) == 1
    assert len(message_bus.queues["metrics"].messages) == 1


def test_created_event_only_reaches_metrics(message_bus: InMemoryMessageBus) -> None:
    """booking.created → only metrics (customer + dealer have filter policies excluding it)."""
    message_bus.publish_to_sns("booking.created", _sample_payload("booking.created"))

    assert len(message_bus.queues["customer"].messages) == 0
    assert len(message_bus.queues["dealer"].messages) == 0
    assert len(message_bus.queues["metrics"].messages) == 1


def test_in_progress_event_reaches_customer_and_metrics(message_bus: InMemoryMessageBus) -> None:
    """booking.in_progress → customer + metrics (dealer filter excludes it)."""
    message_bus.publish_to_sns("booking.in_progress", _sample_payload("booking.in_progress"))

    assert len(message_bus.queues["customer"].messages) == 1
    assert len(message_bus.queues["dealer"].messages) == 0
    assert len(message_bus.queues["metrics"].messages) == 1


def test_cancelled_event_reaches_all_three_queues(message_bus: InMemoryMessageBus) -> None:
    """booking.cancelled → customer + dealer + metrics."""
    message_bus.publish_to_sns("booking.cancelled", _sample_payload("booking.cancelled"))

    assert len(message_bus.queues["customer"].messages) == 1
    assert len(message_bus.queues["dealer"].messages) == 1
    assert len(message_bus.queues["metrics"].messages) == 1


def test_completed_event_reaches_customer_and_metrics_not_dealer(message_bus: InMemoryMessageBus) -> None:
    """booking.completed → customer + metrics (dealer filter excludes it)."""
    message_bus.publish_to_sns("booking.completed", _sample_payload("booking.completed"))

    assert len(message_bus.queues["customer"].messages) == 1
    assert len(message_bus.queues["dealer"].messages) == 0
    assert len(message_bus.queues["metrics"].messages) == 1


def test_multiple_events_accumulate_in_queues(message_bus: InMemoryMessageBus) -> None:
    """Multiple events should accumulate independently in each queue."""
    for event_type in ["booking.confirmed", "booking.in_progress", "booking.completed"]:
        message_bus.publish_to_sns(event_type, _sample_payload(event_type))

    # All 3 went to customer (confirmed + in_progress + completed)
    assert len(message_bus.queues["customer"].messages) == 3
    # Only 1 went to dealer (confirmed only — in_progress and completed are filtered)
    assert len(message_bus.queues["dealer"].messages) == 1
    # All 3 went to metrics
    assert len(message_bus.queues["metrics"].messages) == 3
