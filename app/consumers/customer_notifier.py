"""
Customer notification consumer.

Receives: booking.confirmed, booking.in_progress, booking.completed, booking.cancelled
Logs what would be sent — swap the logger calls for real SendGrid/Twilio in production.
"""
import logging
from typing import Any

from app.consumers.base_consumer import BaseConsumer, ConsumerProcessingError
from app.config import settings

logger = logging.getLogger(__name__)

# Templates for each event type (simulated, would use a real email/SMS provider)
_TEMPLATES: dict[str, str] = {
    "booking.confirmed": "Your booking {ref} is confirmed! Pickup at {pickup} → {dropoff} on {date}.",
    "booking.in_progress": "Your ride for booking {ref} is now in progress. Driver is on the way!",
    "booking.completed": "Your booking {ref} is complete. Thank you for riding with OscarMobility!",
    "booking.cancelled": "Your booking {ref} has been cancelled. {reason}",
}


class CustomerNotifier(BaseConsumer):
    """Customer-facing notifications (email/SMS). Currently logs; replace with real provider."""

    queue_url: str = settings.SQS_CUSTOMER_URL
    consumer_name: str = "customer_notifier"

    async def handle_message(self, event: dict[str, Any]) -> None:
        event_type = event.get("event_type", "")
        data = event.get("data", {})

        template = _TEMPLATES.get(event_type)
        if template is None:
            # SNS filter policy should prevent this, but be defensive
            logger.debug("CustomerNotifier: ignoring event_type=%s", event_type)
            return

        ref = data.get("booking_reference", "?")
        customer_id = data.get("customer_id", "?")
        pickup = data.get("pickup_location", "?")
        dropoff = data.get("dropoff_location", "?")
        scheduled_at = data.get("scheduled_at", "?")
        reason = data.get("cancellation_reason") or "No reason provided."

        message = template.format(ref=ref, pickup=pickup, dropoff=dropoff, date=scheduled_at, reason=reason)

        # Simulate: log the notification that would be sent via email/SMS
        logger.info(
            "[CustomerNotifier] NOTIFY customer=%s | event=%s | message: %s",
            customer_id, event_type, message,
        )

        # In production this would be a real API call (SendGrid, Twilio, etc.)
