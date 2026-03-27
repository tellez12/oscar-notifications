# Scaling

## Adding a new consumer

This is the whole point of the fan-out design. Say you need an insurance-notifier that fires on every completed booking:

```bash
awslocal sqs create-queue --queue-name insurance-notifier-dlq
awslocal sqs create-queue --queue-name insurance-notifier \
  --attributes '{"RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:000000000000:insurance-notifier-dlq\",\"maxReceiveCount\":\"3\"}"}'

awslocal sns subscribe --topic-arn $TOPIC_ARN \
  --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:000000000000:insurance-notifier \
  --attributes '{"FilterPolicy":"{\"event_type\":[\"booking.completed\"]}"}'
```

Then add a class in `consumers/` that inherits `BaseConsumer`, set its `queue_url` and `consumer_name`, implement `handle_message`, and start it in `main.py`. The publisher doesn't change. The other consumers don't change. The SNS topic doesn't change.

## Adding a new event type

1. Add the constant to `event_types.py`
2. Add it to `TRANSITIONS` in `booking_states.py` if it corresponds to a status change
3. Add an API endpoint
4. Update filter policies for consumers that need it

The outbox worker just publishes whatever `event_type` it finds in the row — it has no opinion about what event types exist.

## Throughput

The current setup is single-instance everything, which is fine for moderate load. The two things that hit a wall first:

- **Outbox worker**: Already uses `SELECT ... FOR UPDATE SKIP LOCKED`, which means you can run multiple worker instances without them stepping on each other. Horizontal scale is just running more copies.
- **Consumers**: Same story — SQS handles concurrent consumers on the same queue naturally. Just run more instances.

For very high write volumes, the outbox table itself can become a contention point. Options: batch inserts, a separate write-optimized outbox table, or partitioning by `aggregate_type`.

SNS's `publish_batch` API accepts up to 10 messages per call. The worker currently publishes one at a time — batching is a straightforward optimization if latency becomes an issue.

## Going multi-region

SNS and SQS are regional, so each region gets its own stack. Cross-region fan-out options are SNS cross-region subscriptions or EventBridge. In dev, just point `AWS_ENDPOINT_URL` at a different LocalStack instance. The app code doesn't need to know.

## LocalStack → real AWS

Swap three environment variables:

```
AWS_ENDPOINT_URL=           # empty = use real AWS endpoints
AWS_ACCESS_KEY_ID=          # IAM role or user credentials
AWS_SECRET_ACCESS_KEY=
```

Run `localstack/init-aws.sh` with `aws` instead of `awslocal` to create the real resources. Everything else — the outbox worker, the consumers, the publisher — is identical. That's the whole reason for LocalStack in the first place.

## Things worth doing before production

- **Deduplication**: Add a `processed_events` table. Before handling a message, check if `event_id` is already there. Insert on success. This gets you exactly-once processing instead of at-least-once.
- **Separate worker processes**: Move the outbox worker and consumers out of the API process. Right now a CPU-heavy consumer loop can starve API request handling. In production they should be independent deployments.
- **CloudWatch alarms on DLQ depth**: If `ApproximateNumberOfMessagesVisible` on any DLQ goes above zero, something is consistently failing and someone needs to know.
- **Schema validation**: EventBridge Schema Registry or a simple JSON Schema check on publish/consume. Catches payload drift before it causes a production incident.
