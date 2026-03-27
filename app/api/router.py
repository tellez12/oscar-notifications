"""Main API router."""
from fastapi import APIRouter

from app.api.bookings import router as bookings_router
from app.api.notifications import router as notifications_router

api_router = APIRouter(prefix="/api/v1")
api_router.include_router(bookings_router)
api_router.include_router(notifications_router)
