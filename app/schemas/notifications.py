"""Pydantic schemas for notification log and DLQ endpoints."""
import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.models.notification_log import NotificationStatus


class NotificationLogResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    event_type: str
    booking_id: uuid.UUID
    consumer_name: str
    status: NotificationStatus
    payload: dict
    error_message: str | None
    attempt_count: int
    created_at: datetime


class DLQMessage(BaseModel):
    message_id: str
    receipt_handle: str
    body: str
    approximate_receive_count: int


class DLQResponse(BaseModel):
    consumer: str
    queue_url: str
    messages: list[DLQMessage]
    total_messages: int


class ReplayRequest(BaseModel):
    max_messages: int = 10
