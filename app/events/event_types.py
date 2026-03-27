"""Event type constants for the booking domain."""


class BookingEventType:
    CREATED = "booking.created"
    CONFIRMED = "booking.confirmed"
    IN_PROGRESS = "booking.in_progress"
    COMPLETED = "booking.completed"
    CANCELLED = "booking.cancelled"

    # Mapping from BookingStatus → event type for state transitions
    STATUS_TO_EVENT: dict[str, str] = {
        "CONFIRMED": CONFIRMED,
        "IN_PROGRESS": IN_PROGRESS,
        "COMPLETED": COMPLETED,
        "CANCELLED": CANCELLED,
    }
