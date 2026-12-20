"""Configuration for the Recommendation API loaded from environment variables."""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field

from shared.configuration.settings import (
    BaseServiceSettings,
    PostgresSettingsMixin,
    RedisSettingsMixin,
)


class RecommendationSettings(BaseServiceSettings, PostgresSettingsMixin, RedisSettingsMixin):
    """Settings for the Recommendation API, PostgreSQL pool, and Redis cache."""

    service_name: str = Field(default="recommendation-api")
    max_recommendations: int = Field(default=5, ge=1, le=20)
    top_categories_limit: int = Field(default=5, ge=1, le=20)
    candidate_fetch_limit: int = Field(default=50, ge=5, le=500)


@lru_cache(maxsize=1)
def get_settings() -> RecommendationSettings:
    """Return cached Recommendation API settings instance."""
    return RecommendationSettings()
