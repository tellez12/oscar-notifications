# Booking State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /bookings

    PENDING --> CONFIRMED : POST /confirm (dealer accepts)
    PENDING --> CANCELLED : POST /cancel

    CONFIRMED --> IN_PROGRESS : POST /start (ride begins)
    CONFIRMED --> CANCELLED : POST /cancel

    IN_PROGRESS --> COMPLETED : POST /complete (ride ends)
    IN_PROGRESS --> CANCELLED : POST /cancel (emergency)

    COMPLETED --> [*]
    CANCELLED --> [*]
```

## States

| State | Description | Who triggers it | Event fired |
|---|---|---|---|
| `PENDING` | Just created, waiting for dealer to accept | Customer | `booking.created` |
| `CONFIRMED` | Dealer accepted, ride is scheduled | Dealer | `booking.confirmed` |
| `IN_PROGRESS` | Driver has picked up the customer | Driver/system | `booking.in_progress` |
| `COMPLETED` | Ride finished successfully | Driver/system | `booking.completed` |
| `CANCELLED` | Cancelled by any party at any non-terminal state | Customer or dealer | `booking.cancelled` |

## Valid transitions

| From | To | Endpoint | Notes |
|---|---|---|---|
| `PENDING` | `CONFIRMED` | `POST /confirm` | Normal path |
| `PENDING` | `CANCELLED` | `POST /cancel` | Before acceptance |
| `CONFIRMED` | `IN_PROGRESS` | `POST /start` | Driver picks up customer |
| `CONFIRMED` | `CANCELLED` | `POST /cancel` | Either party backs out |
| `IN_PROGRESS` | `COMPLETED` | `POST /complete` | Happy path end |
| `IN_PROGRESS` | `CANCELLED` | `POST /cancel` | Emergency only |
| `COMPLETED` | — | — | Terminal |
| `CANCELLED` | — | — | Terminal |

Any attempt to move outside this table raises `InvalidStateTransition` and the API returns 409.

## Edge cases worth knowing

**Concurrent confirm + cancel.** Two requests hit the server at the same time for the same booking. Both read `PENDING`, both think the transition is valid. One commits first; the second hits a stale read. This is where optimistic locking (a `version` column checked on `UPDATE`) would catch the conflict. It's not implemented here — worth adding before running this in production with any real concurrency.

**Transaction failure mid-transition.** The booking update and the outbox write are in a single transaction. If the DB commit fails for any reason, the booking stays in its previous state and no event is written. The API returns 500 and the client retries.

**Worker crashes after SNS publish but before marking `published=true`.** The event has already reached SNS, but on restart the worker will try to publish it again. Consumers will get a duplicate. The `event_id` field in the payload is there specifically to let consumers deduplicate if needed. Current consumers don't bother — notifications are idempotent enough that a duplicate "your booking is confirmed" email is just a nuisance, not a bug.

**`scheduled_at` in the past.** The API accepts it. Add a validator in `BookingCreate` if you want to enforce future-only scheduling.
