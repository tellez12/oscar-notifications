"""
Background worker that drains the outbox table into SNS.

Polls for unpublished rows, publishes each to SNS, marks them done.
FOR UPDATE SKIP LOCKED means you can run multiple instances without
double-publishing. If SNS is down, the row just stays unpublished and
gets picked up on the next pass — no events dropped.
"""
import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.aws import publish_to_sns
from app.config import settings
from app.database import AsyncSessionLocal
from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)


class OutboxPublishError(Exception):
    """Raised when an SNS publish fails for an outbox event."""

    def __init__(self, event_id: str, cause: Exception) -> None:
        super().__init__(f"Failed to publish outbox event {event_id}: {cause}")
        self.event_id = event_id
        self.cause = cause


async def _publish_batch(session: AsyncSession) -> int:
    """Grab the next batch of unpublished events, publish to SNS, mark done. Returns count published."""
    stmt = (
        select(OutboxEvent)
        .where(OutboxEvent.published == False)  # noqa: E712
        .order_by(OutboxEvent.created_at)
        .limit(settings.OUTBOX_BATCH_SIZE)
        .with_for_update(skip_locked=True)
    )
    result = await session.execute(stmt)
    events = result.scalars().all()

    if not events:
        return 0

    published_count = 0
    for event in events:
        try:
            await publish_to_sns(
                event_type=event.event_type,
                payload=event.payload,
            )
            event.published = True
            event.published_at = datetime.now(timezone.utc)
            published_count += 1
            logger.info(
                "Outbox event %s published to SNS (event_type=%s, aggregate_id=%s)",
                event.id, event.event_type, event.aggregate_id,
            )
        except Exception as exc:
            logger.error(
                "Failed to publish outbox event %s (event_type=%s): %s",
                event.id, event.event_type, exc,
            )
            # Leave published=False so the next poll picks it up.
            # Don't raise — let the rest of the batch through.

    await session.commit()
    return published_count


async def run_outbox_worker(stop_event: asyncio.Event | None = None) -> None:
    """Main loop. Polls until stop_event fires or the task is cancelled."""
    logger.info("Outbox worker started (poll_interval=%.1fs)", settings.OUTBOX_POLL_INTERVAL)
    while True:
        if stop_event and stop_event.is_set():
            logger.info("Outbox worker stopping.")
            break
        try:
            async with AsyncSessionLocal() as session:
                count = await _publish_batch(session)
            if count > 0:
                logger.info("Outbox worker published %d event(s).", count)
        except asyncio.CancelledError:
            logger.info("Outbox worker cancelled.")
            break
        except Exception as exc:
            logger.error("Outbox worker error: %s", exc, exc_info=True)

        try:
            await asyncio.sleep(settings.OUTBOX_POLL_INTERVAL)
        except asyncio.CancelledError:
            break

    logger.info("Outbox worker stopped.")
