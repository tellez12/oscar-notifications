"""
Dealer alert consumer.

Receives: booking.confirmed, booking.cancelled
Logs what would be sent — wire up a real push/SMS provider when needed.
"""
import logging
from typing import Any

from app.consumers.base_consumer import BaseConsumer, ConsumerProcessingError
from app.config import settings

logger = logging.getLogger(__name__)

_TEMPLATES: dict[str, str] = {
    "booking.confirmed": (
        "New booking {ref} assigned to you. "
        "Pickup: {pickup} → {dropoff} at {date}."
    ),
    "booking.cancelled": (
        "Booking {ref} has been cancelled. {reason} Your slot is now freed."
    ),
}


class DealerAlerter(BaseConsumer):
    """Dealer push alerts. Logs for now; replace with real notification channel."""

    queue_url: str = settings.SQS_DEALER_URL
    consumer_name: str = "dealer_alerter"

    async def handle_message(self, event: dict[str, Any]) -> None:
        event_type = event.get("event_type", "")
        data = event.get("data", {})

        template = _TEMPLATES.get(event_type)
        if template is None:
            logger.debug("DealerAlerter: ignoring event_type=%s", event_type)
            return

        ref = data.get("booking_reference", "?")
        dealer_id = data.get("dealer_id", "?")
        pickup = data.get("pickup_location", "?")
        dropoff = data.get("dropoff_location", "?")
        scheduled_at = data.get("scheduled_at", "?")
        reason = data.get("cancellation_reason") or "No reason given."

        message = template.format(ref=ref, pickup=pickup, dropoff=dropoff, date=scheduled_at, reason=reason)

        logger.info(
            "[DealerAlerter] ALERT dealer=%s | event=%s | message: %s",
            dealer_id, event_type, message,
        )
