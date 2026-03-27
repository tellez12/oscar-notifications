"""Pydantic schemas for Booking API."""
import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.booking import BookingStatus


class BookingCreate(BaseModel):
    customer_id: uuid.UUID
    dealer_id: uuid.UUID
    vehicle_type: str = Field(..., min_length=1, max_length=32)
    pickup_location: str = Field(..., min_length=1, max_length=255)
    dropoff_location: str = Field(..., min_length=1, max_length=255)
    scheduled_at: datetime = Field(..., description="Pickup time (UTC)")

    @field_validator("vehicle_type", mode="before")
    @classmethod
    def lowercase_vehicle(cls, v: str) -> str:
        return v.lower()


class CancelRequest(BaseModel):
    reason: str = Field(..., min_length=1, max_length=500, description="Cancellation reason")


class BookingResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    reference_code: str
    customer_id: uuid.UUID
    dealer_id: uuid.UUID
    vehicle_type: str
    pickup_location: str
    dropoff_location: str
    scheduled_at: datetime
    status: BookingStatus
    cancellation_reason: str | None
    created_at: datetime
    updated_at: datetime


class BookingListResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    reference_code: str
    customer_id: uuid.UUID
    dealer_id: uuid.UUID
    vehicle_type: str
    status: BookingStatus
    scheduled_at: datetime
    created_at: datetime
