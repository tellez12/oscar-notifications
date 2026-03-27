"""Notification log and DLQ inspection endpoints."""
import json
import logging
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.aws import get_sqs_client, receive_sqs_messages
from app.config import settings
from app.models.notification_log import NotificationLog, NotificationStatus
from app.schemas.notifications import (
    DLQMessage,
    DLQResponse,
    NotificationLogResponse,
    ReplayRequest,
)

router = APIRouter(prefix="/notifications", tags=["Notifications"])
logger = logging.getLogger(__name__)

_DLQ_MAP = {
    "customer_notifier": settings.SQS_CUSTOMER_DLQ_URL,
    "dealer_alerter": settings.SQS_DEALER_DLQ_URL,
    "metrics_collector": settings.SQS_METRICS_DLQ_URL,
}

_QUEUE_MAP = {
    "customer_notifier": settings.SQS_CUSTOMER_URL,
    "dealer_alerter": settings.SQS_DEALER_URL,
    "metrics_collector": settings.SQS_METRICS_URL,
}


@router.get("/log", response_model=list[NotificationLogResponse], summary="Query notification log")
async def get_notification_log(
    booking_id: uuid.UUID | None = Query(None),
    consumer: str | None = Query(None),
    log_status: NotificationStatus | None = Query(None, alias="status"),
    limit: int = Query(50, ge=1, le=200),
    session: AsyncSession = Depends(get_db),
) -> list[NotificationLogResponse]:
    """Query the audit trail of consumer notifications."""
    stmt = select(NotificationLog).order_by(NotificationLog.created_at.desc()).limit(limit)
    if booking_id:
        stmt = stmt.where(NotificationLog.booking_id == booking_id)
    if consumer:
        stmt = stmt.where(NotificationLog.consumer_name == consumer)
    if log_status:
        stmt = stmt.where(NotificationLog.status == log_status.value)
    result = await session.execute(stmt)
    return [NotificationLogResponse.model_validate(n) for n in result.scalars().all()]


@router.get("/dlq", response_model=list[DLQResponse], summary="Inspect all DLQs")
async def inspect_dlqs() -> list[DLQResponse]:
    """Peek at messages in all consumer DLQs without consuming them."""
    responses = []
    for consumer_name, dlq_url in _DLQ_MAP.items():
        try:
            messages = await receive_sqs_messages(dlq_url, max_messages=10, wait_seconds=1)
            dlq_messages = [
                DLQMessage(
                    message_id=m["MessageId"],
                    receipt_handle=m["ReceiptHandle"],
                    body=m["Body"],
                    approximate_receive_count=int(
                        m.get("Attributes", {}).get("ApproximateReceiveCount", "0")
                    ),
                )
                for m in messages
            ]
            responses.append(DLQResponse(
                consumer=consumer_name,
                queue_url=dlq_url,
                messages=dlq_messages,
                total_messages=len(dlq_messages),
            ))
        except Exception as exc:
            logger.error("Failed to inspect DLQ for %s: %s", consumer_name, exc)
            responses.append(DLQResponse(
                consumer=consumer_name,
                queue_url=dlq_url,
                messages=[],
                total_messages=0,
            ))
    return responses


@router.post(
    "/dlq/{consumer}/replay",
    summary="Replay DLQ messages back to the consumer queue",
    status_code=status.HTTP_200_OK,
)
async def replay_dlq(consumer: str, body: ReplayRequest) -> dict:
    """
    Move DLQ messages back to the main consumer queue for reprocessing.

    Useful after fixing a bug that caused systematic failures.
    """
    if consumer not in _DLQ_MAP:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Unknown consumer '{consumer}'. Valid: {list(_DLQ_MAP.keys())}",
        )

    dlq_url = _DLQ_MAP[consumer]
    main_queue_url = _QUEUE_MAP[consumer]
    replayed = 0

    async with get_sqs_client() as sqs:
        for _ in range(body.max_messages):
            resp = await sqs.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=1, WaitTimeSeconds=1)
            messages = resp.get("Messages", [])
            if not messages:
                break
            msg = messages[0]
            # Re-send to main queue
            await sqs.send_message(QueueUrl=main_queue_url, MessageBody=msg["Body"])
            await sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=msg["ReceiptHandle"])
            replayed += 1

    logger.info("Replayed %d DLQ messages for consumer=%s", replayed, consumer)
    return {"consumer": consumer, "replayed_count": replayed}


@router.get("/health", summary="Health check: DB + LocalStack connectivity")
async def health_check(session: AsyncSession = Depends(get_db)) -> dict:
    """Check that the DB and LocalStack are reachable."""
    db_ok = False
    sqs_ok = False

    try:
        await session.execute(select(1))  # type: ignore[arg-type]
        db_ok = True
    except Exception as exc:
        logger.error("DB health check failed: %s", exc)

    try:
        async with get_sqs_client() as sqs:
            await sqs.get_queue_attributes(
                QueueUrl=settings.SQS_METRICS_URL,
                AttributeNames=["QueueArn"],
            )
        sqs_ok = True
    except Exception as exc:
        logger.error("SQS health check failed: %s", exc)

    overall = "ok" if (db_ok and sqs_ok) else "degraded"
    return {"status": overall, "db": db_ok, "localstack_sqs": sqs_ok}
