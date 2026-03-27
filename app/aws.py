"""
AWS helpers — aioboto3 session factory and SNS/SQS utility wrappers.

All clients are configured to hit LocalStack when AWS_ENDPOINT_URL is set,
making the switch to real AWS a single environment variable change.
"""
import json
import logging
from typing import Any

import aioboto3
from botocore.config import Config

from app.config import settings

logger = logging.getLogger(__name__)

# Shared aioboto3 session — thread/event-loop safe, reuse across the app
_session = aioboto3.Session(
    aws_access_key_id=settings.AWS_ACCESS_KEY_ID,
    aws_secret_access_key=settings.AWS_SECRET_ACCESS_KEY,
    region_name=settings.AWS_DEFAULT_REGION,
)

_BOTO_CONFIG = Config(
    retries={"max_attempts": 3, "mode": "adaptive"},
)


def get_sns_client():
    """Return an async context manager for an SNS client."""
    return _session.client(
        "sns",
        endpoint_url=settings.AWS_ENDPOINT_URL,
        config=_BOTO_CONFIG,
    )


def get_sqs_client():
    """Return an async context manager for an SQS client."""
    return _session.client(
        "sqs",
        endpoint_url=settings.AWS_ENDPOINT_URL,
        config=_BOTO_CONFIG,
    )


async def publish_to_sns(
    event_type: str,
    payload: dict[str, Any],
    topic_arn: str = settings.SNS_TOPIC_ARN,
) -> str:
    """
    Publish a single event to the SNS topic.

    Uses MessageAttributes for filter policy routing. Returns the SNS MessageId.
    """
    message_body = json.dumps(payload)
    async with get_sns_client() as sns:
        response = await sns.publish(
            TopicArn=topic_arn,
            Message=message_body,
            MessageAttributes={
                "event_type": {
                    "DataType": "String",
                    "StringValue": event_type,
                }
            },
        )
    message_id = response["MessageId"]
    logger.info("Published SNS message %s for event_type=%s", message_id, event_type)
    return message_id


async def receive_sqs_messages(
    queue_url: str,
    max_messages: int = 10,
    wait_seconds: int = 10,
) -> list[dict[str, Any]]:
    """Long-poll an SQS queue and return raw message dicts."""
    async with get_sqs_client() as sqs:
        response = await sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=wait_seconds,
            AttributeNames=["ApproximateReceiveCount"],
            MessageAttributeNames=["All"],
        )
    return response.get("Messages", [])


async def delete_sqs_message(queue_url: str, receipt_handle: str) -> None:
    """Delete a successfully processed SQS message."""
    async with get_sqs_client() as sqs:
        await sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)


async def change_message_visibility(
    queue_url: str,
    receipt_handle: str,
    visibility_timeout: int,
) -> None:
    """Extend visibility timeout to implement exponential backoff on retries."""
    async with get_sqs_client() as sqs:
        await sqs.change_message_visibility(
            QueueUrl=queue_url,
            ReceiptHandle=receipt_handle,
            VisibilityTimeout=visibility_timeout,
        )


async def get_queue_attributes(queue_url: str) -> dict[str, str]:
    """Fetch all attributes for an SQS queue (used for DLQ inspection)."""
    async with get_sqs_client() as sqs:
        response = await sqs.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=["All"],
        )
    return response.get("Attributes", {})
