"""Configuration for the Profile Update Service loaded from environment variables."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field

from shared.configuration.settings import (
    BaseServiceSettings,
    PostgresSettingsMixin,
    RedisSettingsMixin,
)


class ProfileUpdateSettings(BaseServiceSettings, PostgresSettingsMixin, RedisSettingsMixin):
    """Settings for the Kafka consumer worker, PostgreSQL pool, and cache invalidation."""

    service_name: str = Field(default="profile-update-service")
    kafka_bootstrap_servers: str = Field(default="kafka:9092")
    kafka_topic: str = Field(default="user_interactions")
    kafka_group_id: str = Field(default="profile-update-group")
    kafka_auto_offset_reset: str = Field(default="earliest")
    db_max_retries: int = Field(default=3, ge=1)
    db_retry_backoff_sec: float = Field(default=0.5, ge=0.0)
    worker_poll_timeout_sec: float = Field(default=1.0, gt=0.0)
    worker_retry_sleep_sec: float = Field(default=2.0, ge=0.0)


@lru_cache(maxsize=1)
def get_settings() -> ProfileUpdateSettings:
    """Return cached worker settings instance."""
    return ProfileUpdateSettings()
