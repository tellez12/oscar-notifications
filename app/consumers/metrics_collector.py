"""
Metrics consumer — receives every event (no filter policy on its queue).

Increments in-memory counters and logs them. In production swap these
for boto3 put_metric_data / StatsD / Prometheus push.
"""
import logging
from collections import defaultdict
from typing import Any

from app.consumers.base_consumer import BaseConsumer
from app.config import settings

logger = logging.getLogger(__name__)

_counters: dict[str, int] = defaultdict(int)  # would be CloudWatch/StatsD in prod


class MetricsCollector(BaseConsumer):
    """Catch-all metrics observer. Never raises — a failure here shouldn't matter."""

    queue_url: str = settings.SQS_METRICS_URL
    consumer_name: str = "metrics_collector"

    async def handle_message(self, event: dict[str, Any]) -> None:
        event_type = event.get("event_type", "unknown")
        data = event.get("data", {})
        vehicle_type = data.get("vehicle_type", "unknown")

        metric_name = event_type.replace(".", "_") + "_total"
        _counters[metric_name] += 1
        _counters[f"bookings_by_vehicle_{vehicle_type}_total"] += 1

        logger.info(
            "[MetricsCollector] METRIC %s=%d | vehicle_type=%s | booking_ref=%s",
            metric_name,
            _counters[metric_name],
            vehicle_type,
            data.get("booking_reference", "?"),
        )
