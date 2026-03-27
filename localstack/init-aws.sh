#!/bin/bash
# LocalStack init script — creates SNS topic, SQS queues, DLQs, and subscriptions.
# This runs automatically when LocalStack starts (mounted in ready.d/).

set -e

echo "==> Creating SNS topic: booking-events"
awslocal sns create-topic --name booking-events

echo "==> Creating Dead Letter Queues"
awslocal sqs create-queue --queue-name customer-notifications-dlq
awslocal sqs create-queue --queue-name dealer-alerts-dlq
awslocal sqs create-queue --queue-name metrics-dlq

echo "==> Creating main queues with DLQ redrive policies (maxReceiveCount=3)"

awslocal sqs create-queue --queue-name customer-notifications \
  --attributes '{
    "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:000000000000:customer-notifications-dlq\",\"maxReceiveCount\":\"3\"}",
    "VisibilityTimeout": "30"
  }'

awslocal sqs create-queue --queue-name dealer-alerts \
  --attributes '{
    "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:000000000000:dealer-alerts-dlq\",\"maxReceiveCount\":\"3\"}",
    "VisibilityTimeout": "30"
  }'

awslocal sqs create-queue --queue-name metrics \
  --attributes '{
    "RedrivePolicy": "{\"deadLetterTargetArn\":\"arn:aws:sqs:us-east-1:000000000000:metrics-dlq\",\"maxReceiveCount\":\"3\"}",
    "VisibilityTimeout": "30"
  }'

TOPIC_ARN="arn:aws:sns:us-east-1:000000000000:booking-events"

echo "==> Subscribing queues to SNS topic with filter policies"

# Customer notifications: confirmed, in_progress, completed, cancelled
awslocal sns subscribe \
  --topic-arn "$TOPIC_ARN" \
  --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:000000000000:customer-notifications \
  --attributes '{"FilterPolicy":"{\"event_type\":[\"booking.confirmed\",\"booking.in_progress\",\"booking.completed\",\"booking.cancelled\"]}"}'

# Dealer alerts: confirmed, cancelled only
awslocal sns subscribe \
  --topic-arn "$TOPIC_ARN" \
  --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:000000000000:dealer-alerts \
  --attributes '{"FilterPolicy":"{\"event_type\":[\"booking.confirmed\",\"booking.cancelled\"]}"}'

# Metrics: ALL events (no filter policy)
awslocal sns subscribe \
  --topic-arn "$TOPIC_ARN" \
  --protocol sqs \
  --notification-endpoint arn:aws:sqs:us-east-1:000000000000:metrics

echo "==> LocalStack AWS infrastructure initialized successfully."
