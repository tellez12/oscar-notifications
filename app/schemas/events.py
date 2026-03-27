"""Event payload schemas — written to outbox and published to SNS."""
import uuid
from datetime import datetime

from pydantic import BaseModel, Field


class BookingEventData(BaseModel):
    """The 'data' block inside a booking event payload."""
    booking_reference: str
    customer_id: uuid.UUID
    dealer_id: uuid.UUID
    vehicle_type: str
    pickup_location: str
    dropoff_location: str
    scheduled_at: datetime
    previous_status: str
    new_status: str
    cancellation_reason: str | None = None


class BookingEvent(BaseModel):
    """Full event payload published to SNS and stored in the outbox."""
    event_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    event_type: str
    timestamp: datetime
    aggregate_type: str = "booking"
    aggregate_id: uuid.UUID
    data: BookingEventData
