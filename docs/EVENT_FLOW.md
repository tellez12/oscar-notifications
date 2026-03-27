# Event Flow

## Full path: API call → customer notification

```mermaid
sequenceDiagram
    participant Client
    participant API as FastAPI API
    participant DB as PostgreSQL
    participant Worker as Outbox Worker
    participant SNS as AWS SNS
    participant CustQ as SQS: customer-notifications
    participant DealQ as SQS: dealer-alerts
    participant MetQ as SQS: metrics
    participant CustN as CustomerNotifier
    participant DealA as DealerAlerter
    participant MetC as MetricsCollector
    participant LogDB as notification_logs

    Client->>API: POST /bookings/{id}/confirm
    API->>DB: BEGIN TRANSACTION
    API->>DB: UPDATE bookings SET status='CONFIRMED'
    API->>DB: INSERT INTO outbox_events (published=false)
    API->>DB: COMMIT
    API-->>Client: 200 OK {status: CONFIRMED}

    Note over Worker: Polls every 2s
    Worker->>DB: SELECT * FROM outbox WHERE published=false FOR UPDATE SKIP LOCKED
    Worker->>SNS: publish(event_type="booking.confirmed", payload=...)
    Worker->>DB: UPDATE outbox SET published=true

    SNS->>CustQ: Delivers (filter: booking.confirmed ✓)
    SNS->>DealQ: Delivers (filter: booking.confirmed ✓)
    SNS->>MetQ: Delivers (no filter = all events ✓)

    CustN->>CustQ: Long-poll receive
    CustN->>CustN: handle_message → log notification
    CustN->>LogDB: INSERT notification_logs (status=SENT)
    CustN->>CustQ: delete_message

    DealA->>DealQ: Long-poll receive
    DealA->>DealA: handle_message → log alert
    DealA->>LogDB: INSERT notification_logs (status=SENT)
    DealA->>DealQ: delete_message

    MetC->>MetQ: Long-poll receive
    MetC->>MetC: increment counter
    MetC->>LogDB: INSERT notification_logs (status=SENT)
    MetC->>MetQ: delete_message
```

## SNS fan-out

```mermaid
graph LR
    SNS[SNS Topic: booking-events]

    SNS -->|"confirmed, in_progress, completed, cancelled"| CQ[customer-notifications SQS]
    SNS -->|"confirmed, cancelled"| DQ[dealer-alerts SQS]
    SNS -->|"all events"| MQ[metrics SQS]

    CQ --> CN[CustomerNotifier]
    DQ --> DA[DealerAlerter]
    MQ --> MC[MetricsCollector]

    CQ --> CDLQ[customer-notifications-dlq]
    DQ --> DDLQ[dealer-alerts-dlq]
    MQ --> MDLQ[metrics-dlq]

    CN --> NL[(notification_logs)]
    DA --> NL
    MC --> NL
```

## What happens when things go wrong

**SNS is down when the worker tries to publish.**
The outbox row stays `published=false`. The worker logs the error and moves on to the next poll cycle. Nothing is lost — the event is already committed in the DB. Once SNS recovers, the worker picks it up on the next pass.

**A consumer throws an exception.**
SQS hides the message from other consumers (VisibilityTimeout). The base consumer extends that timeout using exponential backoff — 2s, 4s, 8s — giving transient failures time to resolve. After `max_retries`, SQS's redrive policy moves the message to the DLQ automatically. No application code needed for the DLQ transfer.

**The consumer process crashes mid-message.**
SQS VisibilityTimeout expires, the message becomes visible again, and it gets redelivered. Consumers must be able to handle duplicates — the `event_id` field is there for deduplication if you need strict once-only processing.

**A truly broken message (bad payload, unrecoverable bug).**
It fails every retry and ends up in the DLQ. `GET /api/v1/notifications/dlq` lets you see what's in there. After fixing the bug, `POST /api/v1/notifications/dlq/{consumer}/replay` sends it back to the main queue.

**DB goes down while the worker is polling.**
Worker logs the error and sleeps. Events already in the outbox are safe — they were committed before the crash. Nothing is published during the downtime, but everything queues up and goes out when the DB comes back.
