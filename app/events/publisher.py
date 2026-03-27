"""
Writes events to the outbox table. Does not touch SNS.

The outbox worker is what actually publishes to SNS — this module just
inserts the row within the caller's transaction. If that transaction
rolls back, the event disappears with it. If it commits, the worker
will find it on the next poll.
"""
import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.outbox import OutboxEvent
from app.schemas.events import BookingEvent


async def write_to_outbox(session: AsyncSession, event: BookingEvent) -> OutboxEvent:
    """Insert an outbox row in the current transaction. Caller commits."""
    outbox_entry = OutboxEvent(
        id=uuid.uuid4(),
        event_type=event.event_type,
        aggregate_type=event.aggregate_type,
        aggregate_id=event.aggregate_id,
        payload=event.model_dump(mode="json"),
        published=False,
        published_at=None,
    )
    session.add(outbox_entry)
    await session.flush()
    return outbox_entry
