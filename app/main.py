"""
FastAPI entry point. Starts four background tasks on startup via lifespan:
the outbox worker and the three SQS consumers. All get cancelled on shutdown.
"""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.router import api_router
from app.config import settings
from app.consumers.customer_notifier import CustomerNotifier
from app.consumers.dealer_alerter import DealerAlerter
from app.consumers.metrics_collector import MetricsCollector
from app.events.outbox_worker import run_outbox_worker

logging.basicConfig(
    level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

_stop_event = asyncio.Event()
_tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start background workers on startup; cancel them on shutdown."""
    global _tasks
    logger.info("Starting background workers...")

    # Each worker is its own task — they share no state and can't crash each other
    _tasks = [
        asyncio.create_task(run_outbox_worker(_stop_event), name="outbox-worker"),
        asyncio.create_task(CustomerNotifier().start(_stop_event), name="customer-notifier"),
        asyncio.create_task(DealerAlerter().start(_stop_event), name="dealer-alerter"),
        asyncio.create_task(MetricsCollector().start(_stop_event), name="metrics-collector"),
    ]
    logger.info("All workers started.")
    yield

    logger.info("Stopping background workers...")
    _stop_event.set()
    for task in _tasks:
        task.cancel()
    await asyncio.gather(*_tasks, return_exceptions=True)
    logger.info("All workers stopped.")


app = FastAPI(
    title="OscarMobility Notification Service",
    version="1.0.0",
    description=(
        "Booking lifecycle management with reliable event-driven notifications. "
        "Uses the Transactional Outbox pattern → SNS → SQS fan-out → independent consumer workers. "
        "Provides full audit trail via NotificationLog and DLQ inspection endpoints."
    ),
    contact={"name": "OscarMobility Engineering"},
    openapi_tags=[
        {"name": "Bookings", "description": "Booking CRUD and state lifecycle transitions"},
        {"name": "Notifications", "description": "Notification audit log, DLQ inspection, and replay"},
    ],
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(api_router)


@app.get("/health", tags=["Health"])
async def health_check() -> dict:
    return {"status": "ok", "service": "oscar-notifications"}
