"""Application configuration via pydantic-settings."""
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Database
    DATABASE_URL: str = "postgresql+asyncpg://oscar:oscar_secret@localhost:5433/oscar_notifications"

    # AWS / LocalStack
    AWS_ENDPOINT_URL: str = "http://localhost:4566"
    AWS_DEFAULT_REGION: str = "us-east-1"
    AWS_ACCESS_KEY_ID: str = "test"
    AWS_SECRET_ACCESS_KEY: str = "test"

    # SNS
    SNS_TOPIC_ARN: str = "arn:aws:sns:us-east-1:000000000000:booking-events"

    # SQS queue URLs
    SQS_CUSTOMER_URL: str = "http://localhost:4566/000000000000/customer-notifications"
    SQS_DEALER_URL: str = "http://localhost:4566/000000000000/dealer-alerts"
    SQS_METRICS_URL: str = "http://localhost:4566/000000000000/metrics"

    # SQS DLQ URLs
    SQS_CUSTOMER_DLQ_URL: str = "http://localhost:4566/000000000000/customer-notifications-dlq"
    SQS_DEALER_DLQ_URL: str = "http://localhost:4566/000000000000/dealer-alerts-dlq"
    SQS_METRICS_DLQ_URL: str = "http://localhost:4566/000000000000/metrics-dlq"

    # Worker tuning
    OUTBOX_POLL_INTERVAL: float = 2.0     # seconds between outbox polls
    OUTBOX_BATCH_SIZE: int = 50           # max events per poll cycle
    CONSUMER_POLL_WAIT: int = 10          # SQS long-poll wait seconds
    CONSUMER_MAX_MESSAGES: int = 10       # messages per SQS receive call
    CONSUMER_MAX_RETRIES: int = 3         # before message goes to DLQ
    CONSUMER_BASE_BACKOFF: int = 2        # base backoff seconds (doubles each retry)

    LOG_LEVEL: str = "INFO"
    SEED_ON_STARTUP: bool = False


settings = Settings()
