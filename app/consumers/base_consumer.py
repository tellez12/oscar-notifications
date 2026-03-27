"""
Abstract base for SQS consumers. Subclasses implement handle_message() and that's it.

Retry works by extending SQS VisibilityTimeout on failure: base * 2^attempt seconds.
After max_retries the SQS redrive policy moves the message to the DLQ — we don't
touch that ourselves. Each consumer runs as its own asyncio.Task against its own
queue, so a crash in one doesn't ripple into the others.
"""
import asyncio
import json
import logging
import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any

from app.aws import (
    change_message_visibility,
    delete_sqs_message,
    receive_sqs_messages,
)
from app.config import settings
from app.database import AsyncSessionLocal
from app.models.notification_log import NotificationLog, NotificationStatus

logger = logging.getLogger(__name__)


class ConsumerProcessingError(Exception):
    """Raised by handle_message() implementations to indicate a retriable failure."""

    def __init__(self, message: str, cause: Exception | None = None) -> None:
        super().__init__(message)
        self.cause = cause


class BaseConsumer(ABC):
    """Set queue_url, consumer_name, implement handle_message. Everything else is handled here."""

    queue_url: str
    consumer_name: str
    max_retries: int = settings.CONSUMER_MAX_RETRIES
    base_backoff_seconds: int = settings.CONSUMER_BASE_BACKOFF

    async def start(self, stop_event: asyncio.Event | None = None) -> None:
        """Long-poll loop. Runs until stop_event fires or the task is cancelled."""
        logger.info("Consumer %s started (queue=%s)", self.consumer_name, self.queue_url)
        while True:
            if stop_event and stop_event.is_set():
                break
            try:
                messages = await receive_sqs_messages(
                    self.queue_url,
                    max_messages=settings.CONSUMER_MAX_MESSAGES,
                    wait_seconds=settings.CONSUMER_POLL_WAIT,
                )
                for msg in messages:
                    await self._process_message(msg)
            except asyncio.CancelledError:
                logger.info("Consumer %s cancelled.", self.consumer_name)
                break
            except Exception as exc:
                logger.error("Consumer %s poll error: %s", self.consumer_name, exc, exc_info=True)
                await asyncio.sleep(1)

        logger.info("Consumer %s stopped.", self.consumer_name)

    async def _process_message(self, raw_message: dict[str, Any]) -> None:
        """Unwrap the SNS envelope, dispatch, delete on success or backoff on failure."""
        receipt_handle = raw_message["ReceiptHandle"]
        message_id = raw_message.get("MessageId", "unknown")
        # ApproximateReceiveCount is 1 on first delivery
        receive_count = int(
            raw_message.get("Attributes", {}).get("ApproximateReceiveCount", "1")
        )

        try:
            body = json.loads(raw_message["Body"])
            # SNS wraps the real payload: {"Type": "Notification", "Message": "<json>", ...}
            if "Message" in body:
                event_payload = json.loads(body["Message"])
            else:
                event_payload = body
        except (json.JSONDecodeError, KeyError) as exc:
            logger.error(
                "Consumer %s: malformed message %s — %s",
                self.consumer_name, message_id, exc,
            )
            await delete_sqs_message(self.queue_url, receipt_handle)
            return

        event_type = event_payload.get("event_type", "unknown")
        booking_id_str = event_payload.get("aggregate_id", "")

        try:
            booking_id = uuid.UUID(booking_id_str) if booking_id_str else uuid.uuid4()
        except ValueError:
            booking_id = uuid.uuid4()

        logger.info(
            "Consumer %s processing %s (event=%s, attempt=%d)",
            self.consumer_name, message_id, event_type, receive_count,
        )

        try:
            await self.handle_message(event_payload)
            await delete_sqs_message(self.queue_url, receipt_handle)
            await self._log_result(event_type, booking_id, NotificationStatus.SENT, event_payload, attempt=receive_count)
            logger.info(
                "Consumer %s: message %s processed successfully.",
                self.consumer_name, message_id,
            )
        except Exception as exc:
            await self._on_failure(receipt_handle, message_id, event_type, booking_id, exc, receive_count, event_payload)

    @abstractmethod
    async def handle_message(self, event: dict[str, Any]) -> None:
        """Override this. Raise anything to signal failure; the base class handles retries."""

    async def _on_failure(
        self,
        receipt_handle: str,
        message_id: str,
        event_type: str,
        booking_id: uuid.UUID,
        error: Exception,
        attempt: int,
        event_payload: dict[str, Any],
    ) -> None:
        """Extend VisibilityTimeout for backoff, or let SQS redrive it to DLQ if exhausted."""
        backoff = self.base_backoff_seconds * (2 ** min(attempt - 1, 5))
        logger.warning(
            "Consumer %s: message %s failed (attempt %d/%d, backoff %ds): %s",
            self.consumer_name, message_id, attempt, self.max_retries, backoff, error,
        )

        if attempt < self.max_retries:
            await change_message_visibility(self.queue_url, receipt_handle, backoff)
            status = NotificationStatus.FAILED
        else:
            # Don't extend visibility — SQS redrive will move it to the DLQ on its own
            status = NotificationStatus.DLQ
            logger.error(
                "Consumer %s: message %s exceeded max retries — moving to DLQ.",
                self.consumer_name, message_id,
            )

        await self._log_result(
            event_type, booking_id, status, event_payload,
            attempt=attempt, error=str(error),
        )

    async def _log_result(
        self,
        event_type: str,
        booking_id: uuid.UUID,
        status: NotificationStatus,
        payload: dict[str, Any],
        attempt: int = 1,
        error: str | None = None,
    ) -> None:
        """Persist a notification_logs row. Best-effort — never raises."""
        try:
            async with AsyncSessionLocal() as session:
                log_entry = NotificationLog(
                    id=uuid.uuid4(),
                    event_type=event_type,
                    booking_id=booking_id,
                    consumer_name=self.consumer_name,
                    status=status,
                    payload=payload,
                    error_message=error,
                    attempt_count=attempt,
                )
                session.add(log_entry)
                await session.commit()
        except Exception as log_exc:
            logger.error(
                "Consumer %s: failed to write notification log: %s",
                self.consumer_name, log_exc,
            )
