# Architecture Notes

## Why the transactional outbox?

The naive approach — update the booking, then call SNS — has a race condition that will bite you in production. If the process dies between the SNS publish and the DB commit, you've told the customer their booking is confirmed but your own database disagrees. If it dies the other way, the state changed but nobody was told.

The outbox sidesteps this entirely. The booking update and the outbox row go into the same `COMMIT`. Once that succeeds, the event is durable. The worker picks it up and publishes to SNS whenever it gets around to it — usually within a couple of seconds. If SNS is flaky, the row just sits there until the worker retries. You trade a bit of delivery latency for a guarantee that events and state are always consistent.

The ~1-2s async lag is fine here. Email and SMS are already slow channels; nobody notices a two-second delay.

---

## Why SNS + SQS instead of an in-process queue?

`asyncio.Queue` was tempting — it's simpler, no infra dependencies. But it has two hard problems:

First, crash isolation. With a shared in-process queue, if the customer notification handler throws and takes down its goroutine, it can corrupt the queue state for everything else. With SQS, each consumer has its own queue. The customer notifier dying literally cannot affect the dealer alerter — they don't share anything.

Second, durability. In-process queues are gone on restart. SQS retains messages for up to 14 days. If we redeploy at the exact moment a booking.confirmed is being processed, that event is not lost — it's just redelivered when the new instance comes up.

The LocalStack setup also means there's essentially zero gap between local dev and production. The only change when deploying to real AWS is the endpoint URL.

---

## One SNS topic, not one per event type

I considered per-event topics (`booking-confirmed`, `booking-cancelled`, etc.) and rejected it quickly. Every time you add an event type you'd need a new topic, new subscriptions for any consumer that cares, and updated Terraform. With a single topic and SNS filter policies on `event_type`, adding a new event type is just adding a constant to `event_types.py`. Adding a new consumer is three `awslocal` commands. The publisher never changes.

The filter policies live in `localstack/init-aws.sh` — that file is the source of truth for which consumers get which events.

---

## DLQs + the notification log

Two separate things that solve different problems.

DLQs handle the operational case: a message fails repeatedly (bad data, a bug in the consumer, downstream service down), and you need it preserved somewhere so you can look at it and decide what to do. The SQS redrive policy handles this automatically once `maxReceiveCount` is hit. The `/api/v1/notifications/dlq` endpoint lets you peek at what's in there, and the replay endpoint sends it back to the main queue after you've fixed the underlying issue.

The `notification_logs` table handles the audit case: "did this booking confirmation actually reach the customer notifier?" Queryable by booking ID, consumer name, status. This is the kind of thing support teams ask when a customer complains they never got an email. DLQ inspection won't answer that — it only shows messages that *failed*. The notification log shows everything, including successes.

---

## Workers co-located with the API process

The outbox worker and all three SQS consumers run as `asyncio.Task` inside the same FastAPI process. The alternative — separate Docker services per worker — is better for production (independent scaling, independent restarts) and is documented in SCALING.md.

For this project, a single container keeps the Docker Compose file readable and makes it easier to spin up locally. The `lifespan` context manager handles graceful shutdown: on SIGTERM, FastAPI signals all tasks to stop and waits for them to drain.

---

## What's deliberately missing

No auth — every endpoint is public. Adding JWT middleware to FastAPI is straightforward but not the interesting part of this system. Same goes for real email/SMS providers (CustomerNotifier just logs), real CloudWatch metrics (MetricsCollector uses in-memory counters), and distributed tracing. All of those are wiring, not architecture.
