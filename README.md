# OscarMobility Notification Service

Handles booking lifecycle events across the OscarMobility platform. When a booking changes state (confirmed, started, completed, cancelled), the system needs to fire notifications to customers, alert dealers, and update metrics — independently and reliably, even if one of those downstream targets is having a bad day.

The core idea: write the event to the database in the same transaction as the state change, then let a background worker push it to SNS. From there, filter policies route it to the right SQS queues, and each queue has its own consumer. One consumer crashing doesn't affect the others.

```
API call
  └─► booking UPDATE + outbox INSERT  ←── single DB commit
                │
                ▼
        outbox worker (polls every 2s)
                │
                ▼
        SNS: booking-events
         │            │           │
    filter:       filter:      no filter
    confirmed     confirmed    (everything)
    in_progress   cancelled
    completed
    cancelled
         │            │           │
         ▼            ▼           ▼
   customer-      dealer-      metrics
   notifications  alerts       SQS
         │            │           │
         ▼            ▼           ▼
   CustomerNotifier  DealerAlerter  MetricsCollector
         └────────────┴───────────┘
                      │
               notification_logs
```

## Running it

The only requirement is Docker with docker-compose. No AWS account, no local Python setup needed.

```bash
git clone <repo>
cd oscar-notifications
docker-compose up --build
```

That's it. Startup order is fully automated: Postgres and LocalStack come up first (healthchecks enforce this), the init script creates the SNS topic and all SQS queues, Alembic runs migrations, seed data loads, then the API starts with all four background workers running.

Once you see `Application startup complete.` in the logs, everything is ready.

**Access:**
- Swagger UI (interactive docs): http://localhost:8001/docs
- Health check: http://localhost:8001/health

> The `docker-compose.yml` includes some Traefik labels for reverse proxy routing — these are only relevant if you run Traefik in your own Docker environment. If you don't, the labels are silently ignored and the app works normally on port 8001.

## Running tests

No Docker needed — tests use SQLite in-memory and a mock message bus, so they run anywhere.

```bash
pip install -r requirements.txt
pytest tests/ -v
```

## API

| | Endpoint | |
|---|---|---|
| `POST` | `/api/v1/bookings` | Create (→ PENDING) |
| `GET` | `/api/v1/bookings/{id}` | Get details |
| `GET` | `/api/v1/bookings` | List, filterable by status/customer/dealer |
| `POST` | `/api/v1/bookings/{id}/confirm` | PENDING → CONFIRMED |
| `POST` | `/api/v1/bookings/{id}/start` | CONFIRMED → IN_PROGRESS |
| `POST` | `/api/v1/bookings/{id}/complete` | IN_PROGRESS → COMPLETED |
| `POST` | `/api/v1/bookings/{id}/cancel` | Any → CANCELLED (requires reason) |
| `GET` | `/api/v1/notifications/log` | Audit log of every consumer action |
| `GET` | `/api/v1/notifications/dlq` | What's sitting in the DLQs |
| `POST` | `/api/v1/notifications/dlq/{consumer}/replay` | Push DLQ messages back to queue |

## Trying the full booking lifecycle

Five bookings in various states are seeded on startup. To run through the full flow from scratch:

```bash
# Create a new booking
curl -X POST http://localhost:8001/api/v1/bookings \
  -H "Content-Type: application/json" \
  -d '{
    "customer_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
    "dealer_id": "11111111-1111-1111-1111-111111111111",
    "vehicle_type": "sedan",
    "pickup_location": "Airport Terminal 1",
    "dropoff_location": "Hotel Downtown",
    "scheduled_at": "2025-06-01T10:00:00Z"
  }'

# Copy the id from the response, then transition through states:

# PENDING → CONFIRMED (fires to customer + dealer + metrics)
curl -X POST http://localhost:8001/api/v1/bookings/{id}/confirm

# CONFIRMED → IN_PROGRESS (fires to customer + metrics)
curl -X POST http://localhost:8001/api/v1/bookings/{id}/start

# IN_PROGRESS → COMPLETED (fires to customer + metrics)
curl -X POST http://localhost:8001/api/v1/bookings/{id}/complete
```

After each transition, check the notification log to see what each consumer received:

```bash
curl "http://localhost:8001/api/v1/notifications/log?booking_id={id}"
```

## Checking notifications

```bash
# All logs for a specific booking
curl "http://localhost:8001/api/v1/notifications/log?booking_id=<uuid>"

# Filter by consumer
curl "http://localhost:8001/api/v1/notifications/log?consumer=customer_notifier"

# Failed deliveries only
curl "http://localhost:8001/api/v1/notifications/log?status=FAILED"

# Peek at DLQs across all consumers
curl http://localhost:8001/api/v1/notifications/dlq

# Replay from DLQ after fixing a bug
curl -X POST http://localhost:8001/api/v1/notifications/dlq/customer_notifier/replay \
  -H "Content-Type: application/json" -d '{"max_messages": 10}'
```

## Design notes

- [ARCHITECTURE.md](docs/ARCHITECTURE.md) — why transactional outbox, why SNS+SQS, why single topic with filter policies
- [STATE_MACHINES.md](docs/STATE_MACHINES.md) — valid transitions and edge cases
- [EVENT_FLOW.md](docs/EVENT_FLOW.md) — sequence diagrams and failure paths
- [SCALING.md](docs/SCALING.md) — adding consumers/events, going multi-region, LocalStack → real AWS
