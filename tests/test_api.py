"""API endpoint integration tests."""
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from httpx import AsyncClient


def _booking_payload(**overrides) -> dict:
    base = {
        "customer_id": str(uuid.uuid4()),
        "dealer_id": str(uuid.uuid4()),
        "vehicle_type": "sedan",
        "pickup_location": "Airport Terminal 1",
        "dropoff_location": "Hotel Downtown",
        "scheduled_at": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
    }
    return {**base, **overrides}


@pytest.mark.asyncio
async def test_create_booking(client: AsyncClient) -> None:
    response = await client.post("/api/v1/bookings", json=_booking_payload())
    assert response.status_code == 201
    data = response.json()
    assert data["status"] == "PENDING"
    assert data["reference_code"].startswith("BK-")
    assert data["vehicle_type"] == "sedan"


@pytest.mark.asyncio
async def test_get_booking(client: AsyncClient, pending_booking) -> None:
    response = await client.get(f"/api/v1/bookings/{pending_booking.id}")
    assert response.status_code == 200
    assert response.json()["id"] == str(pending_booking.id)


@pytest.mark.asyncio
async def test_get_booking_not_found(client: AsyncClient) -> None:
    response = await client.get(f"/api/v1/bookings/{uuid.uuid4()}")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_full_lifecycle(client: AsyncClient) -> None:
    """Create → confirm → start → complete."""
    r = await client.post("/api/v1/bookings", json=_booking_payload())
    assert r.status_code == 201
    booking_id = r.json()["id"]

    r = await client.post(f"/api/v1/bookings/{booking_id}/confirm")
    assert r.status_code == 200
    assert r.json()["status"] == "CONFIRMED"

    r = await client.post(f"/api/v1/bookings/{booking_id}/start")
    assert r.status_code == 200
    assert r.json()["status"] == "IN_PROGRESS"

    r = await client.post(f"/api/v1/bookings/{booking_id}/complete")
    assert r.status_code == 200
    assert r.json()["status"] == "COMPLETED"


@pytest.mark.asyncio
async def test_invalid_transition_returns_409(client: AsyncClient, pending_booking) -> None:
    """Cannot skip PENDING → COMPLETED."""
    response = await client.post(f"/api/v1/bookings/{pending_booking.id}/complete")
    assert response.status_code == 409


@pytest.mark.asyncio
async def test_cancel_with_reason(client: AsyncClient, pending_booking) -> None:
    response = await client.post(
        f"/api/v1/bookings/{pending_booking.id}/cancel",
        json={"reason": "Customer changed plans"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "CANCELLED"
    assert data["cancellation_reason"] == "Customer changed plans"


@pytest.mark.asyncio
async def test_cannot_cancel_completed_booking(client: AsyncClient) -> None:
    """Completed bookings cannot be cancelled."""
    r = await client.post("/api/v1/bookings", json=_booking_payload())
    bid = r.json()["id"]

    await client.post(f"/api/v1/bookings/{bid}/confirm")
    await client.post(f"/api/v1/bookings/{bid}/start")
    await client.post(f"/api/v1/bookings/{bid}/complete")

    r = await client.post(f"/api/v1/bookings/{bid}/cancel", json={"reason": "too late"})
    assert r.status_code == 409


@pytest.mark.asyncio
async def test_list_bookings_filter_by_status(client: AsyncClient, pending_booking) -> None:
    response = await client.get("/api/v1/bookings?status=PENDING")
    assert response.status_code == 200
    statuses = [b["status"] for b in response.json()]
    assert all(s == "PENDING" for s in statuses)


@pytest.mark.asyncio
async def test_notification_log_endpoint(client: AsyncClient) -> None:
    response = await client.get("/api/v1/notifications/log")
    assert response.status_code == 200
    assert isinstance(response.json(), list)
