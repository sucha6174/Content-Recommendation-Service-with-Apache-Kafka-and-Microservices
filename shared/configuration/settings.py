"""Common Pydantic settings helpers loaded from environment variables."""

from __future__ import annotations

from urllib.parse import quote_plus

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class BaseServiceSettings(BaseSettings):
    """Base configuration shared across microservices."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    service_name: str = Field(default="recommendation-service")
    log_level: str = Field(default="INFO")


class PostgresSettingsMixin(BaseSettings):
    """PostgreSQL connection and pooling settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    postgres_db: str = Field(default="recommendation_db")
    postgres_user: str = Field(default="rec_user")
    postgres_password: str = Field(default="")
    postgres_host: str = Field(default="postgres")
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_pool_size: int = Field(default=5, ge=1)
    postgres_max_overflow: int = Field(default=10, ge=0)
    database_url: str | None = Field(default=None)

    def build_database_url(self) -> str:
        """Build a SQLAlchemy PostgreSQL URL without hardcoding credentials."""
        if self.database_url:
            return self.database_url
        user = quote_plus(self.postgres_user)
        password = quote_plus(self.postgres_password)
        return (
            f"postgresql+psycopg2://{user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


class RedisSettingsMixin(BaseSettings):
    """Redis cache and connection settings."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    redis_host: str = Field(default="redis")
    redis_port: int = Field(default=6379, ge=1, le=65535)
    redis_db: int = Field(default=0, ge=0)
    redis_cache_ttl: int = Field(default=3600, ge=1)
    redis_viewed_ttl: int = Field(default=3600, ge=1)
    redis_socket_timeout_sec: float = Field(default=2.0, gt=0)
