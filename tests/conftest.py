"""
Test configuration — SQLite in-memory for DB, mocked AWS for unit tests.

Two test layers:
  1. Unit tests (this conftest): mock AWS, SQLite DB. No Docker needed.
  2. Integration tests (test_fan_out.py): use InMemoryMessageBus (no Docker needed either).

Background workers (outbox, consumers) are NOT started in tests — they need real SQS.
The FastAPI app is tested in isolation from the lifespan workers.
"""
from __future__ import annotations

import asyncio
import json
import uuid
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncGenerator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.database import Base, get_db
from app.models.booking import Booking, BookingStatus

TEST_DB_URL = "sqlite+aiosqlite:///:memory:"


# --- DB fixtures ---

@pytest_asyncio.fixture()
async def engine():
    """Fresh in-memory SQLite engine per test."""
    _engine = create_async_engine(
        TEST_DB_URL,
        echo=False,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with _engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield _engine
    await _engine.dispose()


@pytest_asyncio.fixture()
async def db_session(engine) -> AsyncGenerator[AsyncSession, None]:
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)
    async with factory() as session:
        yield session


@pytest_asyncio.fixture()
async def client(db_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    """
    HTTP test client with DB overridden and lifespan workers disabled.

    Workers are disabled by providing a no-op lifespan so that real SQS
    connections are not attempted during tests.
    """
    from fastapi import FastAPI
    from app.api.router import api_router
    from app.main import app

    # Override DB dependency
    async def override_get_db():
        yield db_session

    app.dependency_overrides[get_db] = override_get_db

    # Use a test-only FastAPI app that shares the same routes but has no lifespan workers
    @asynccontextmanager
    async def no_op_lifespan(application):
        yield

    test_app = FastAPI(lifespan=no_op_lifespan)
    test_app.include_router(api_router)
    test_app.dependency_overrides[get_db] = override_get_db

    async with AsyncClient(transport=ASGITransport(app=test_app), base_url="http://test") as ac:
        yield ac

    app.dependency_overrides.clear()


# --- In-memory mock SNS/SQS ---

class InMemoryQueue:
    """Simple in-memory SQS-like queue for unit tests."""

    def __init__(self) -> None:
        self.messages: list[dict[str, Any]] = []

    def publish(self, message_body: str) -> None:
        self.messages.append({
            "MessageId": str(uuid.uuid4()),
            "ReceiptHandle": str(uuid.uuid4()),
            "Body": message_body,
            "Attributes": {"ApproximateReceiveCount": "1"},
        })

    def receive(self, max_messages: int = 10) -> list[dict[str, Any]]:
        batch = self.messages[:max_messages]
        self.messages = self.messages[max_messages:]
        return batch

    def delete(self, receipt_handle: str) -> None:
        self.messages = [m for m in self.messages if m["ReceiptHandle"] != receipt_handle]


class InMemoryMessageBus:
    """Simulates SNS → SQS fan-out with filter policies for unit tests."""

    def __init__(self) -> None:
        self.queues: dict[str, InMemoryQueue] = defaultdict(InMemoryQueue)
        self.published: list[dict[str, Any]] = []
        # Mirror the filter policies from localstack/init-aws.sh
        self._filters: dict[str, list[str] | None] = {
            "customer": ["booking.confirmed", "booking.in_progress", "booking.completed", "booking.cancelled"],
            "dealer": ["booking.confirmed", "booking.cancelled"],
            "metrics": None,  # None = receive all events
        }

    def publish_to_sns(self, event_type: str, payload: dict[str, Any]) -> str:
        """Fan out event to all matching subscriber queues."""
        message_id = str(uuid.uuid4())
        self.published.append({"event_type": event_type, "payload": payload, "message_id": message_id})
        envelope = json.dumps({"Type": "Notification", "Message": json.dumps(payload)})
        for consumer, allowed in self._filters.items():
            if allowed is None or event_type in allowed:
                self.queues[consumer].publish(envelope)
        return message_id


@pytest.fixture()
def message_bus() -> InMemoryMessageBus:
    return InMemoryMessageBus()


# --- Booking data fixtures ---

@pytest_asyncio.fixture()
async def pending_booking(db_session: AsyncSession) -> Booking:
    booking = Booking(
        id=uuid.uuid4(),
        reference_code=f"BK-TEST-{uuid.uuid4().hex[:4].upper()}",
        customer_id=uuid.uuid4(),
        dealer_id=uuid.uuid4(),
        vehicle_type="sedan",
        pickup_location="Airport",
        dropoff_location="Hotel",
        scheduled_at=datetime.now(timezone.utc) + timedelta(days=1),
        status=BookingStatus.PENDING,
    )
    db_session.add(booking)
    await db_session.commit()
    return booking


@pytest_asyncio.fixture()
async def confirmed_booking(db_session: AsyncSession) -> Booking:
    booking = Booking(
        id=uuid.uuid4(),
        reference_code=f"BK-TEST-{uuid.uuid4().hex[:4].upper()}",
        customer_id=uuid.uuid4(),
        dealer_id=uuid.uuid4(),
        vehicle_type="suv",
        pickup_location="Station",
        dropoff_location="Office",
        scheduled_at=datetime.now(timezone.utc) + timedelta(hours=3),
        status=BookingStatus.CONFIRMED,
    )
    db_session.add(booking)
    await db_session.commit()
    return booking


@pytest_asyncio.fixture()
async def in_progress_booking(db_session: AsyncSession) -> Booking:
    booking = Booking(
        id=uuid.uuid4(),
        reference_code=f"BK-TEST-{uuid.uuid4().hex[:4].upper()}",
        customer_id=uuid.uuid4(),
        dealer_id=uuid.uuid4(),
        vehicle_type="van",
        pickup_location="Mall",
        dropoff_location="Suburb",
        scheduled_at=datetime.now(timezone.utc) - timedelta(minutes=30),
        status=BookingStatus.IN_PROGRESS,
    )
    db_session.add(booking)
    await db_session.commit()
    return booking
