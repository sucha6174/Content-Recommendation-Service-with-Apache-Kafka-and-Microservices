"""Configuration for the Event Ingestion API loaded from environment variables."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field

from shared.configuration.settings import BaseServiceSettings


class IngestionSettings(BaseServiceSettings):
    """Settings for the Event Ingestion API and Kafka producer."""

    service_name: str = Field(default="event-ingestion-api")
    kafka_bootstrap_servers: str = Field(default="kafka:9092")
    kafka_topic: str = Field(default="user_interactions")
    kafka_partitions: int = Field(default=3, ge=1)
    kafka_replication_factor: int = Field(default=1, ge=1)
    kafka_producer_retries: int = Field(default=5, ge=0)
    kafka_producer_retry_backoff_ms: int = Field(default=200, ge=0)
    kafka_producer_delivery_timeout_ms: int = Field(default=15000, ge=1000)
    kafka_producer_flush_timeout_sec: float = Field(default=10.0, gt=0)


@lru_cache(maxsize=1)
def get_settings() -> IngestionSettings:
    """Return cached service settings instance."""
    return IngestionSettings()
