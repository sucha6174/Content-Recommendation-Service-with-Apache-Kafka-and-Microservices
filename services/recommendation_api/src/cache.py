"""Redis cache-aside client and Redis Set viewed-item tracker."""

from __future__ import annotations

import json
import logging
from typing import Any

import redis
from redis.exceptions import RedisError

from services.recommendation_api.src.config import RecommendationSettings

logger = logging.getLogger(__name__)


def prefs_key(user_id: str) -> str:
    """Canonical Redis key for a user's preference vector."""
    return f"user:{user_id}:prefs"


def viewed_key(user_id: str) -> str:
    """Canonical Redis Set key tracking items already shown to a user."""
    return f"user:{user_id}:viewed"


class RecommendationCache:
    """Encapsulates preference caching and shared viewed-item tracking in Redis."""

    def __init__(
        self,
        settings: RecommendationSettings,
        redis_client: Any | None = None,
    ) -> None:
        self._settings = settings
        self._client = redis_client or redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            socket_timeout=settings.redis_socket_timeout_sec,
            socket_connect_timeout=settings.redis_socket_timeout_sec,
            decode_responses=True,
        )

    def ping(self) -> bool:
        """Check Redis connectivity for health endpoints."""
        try:
            return bool(self._client.ping())
        except (RedisError, OSError):
            return False

    def get_user_preferences(self, user_id: str) -> dict[str, float] | None:
        """Fetch user preferences from Redis. Returns None on miss or cache error."""
        key = prefs_key(user_id)
        try:
            raw = self._client.get(key)
        except (RedisError, OSError) as exc:
            logger.error(
                "Redis error reading user preferences; falling back to PostgreSQL",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return None

        if raw is None:
            logger.info("Redis cache miss", extra={"user_id": user_id, "cache_key": key})
            return None

        try:
            parsed = json.loads(raw)
            if not isinstance(parsed, dict):
                raise ValueError("Cached preferences payload must be a JSON object")
            logger.info("Redis cache hit", extra={"user_id": user_id, "cache_key": key})
            return {str(k): float(v) for k, v in parsed.items()}
        except (json.JSONDecodeError, TypeError, ValueError) as exc:
            logger.warning(
                "Corrupted Redis preference entry; treating as cache miss",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return None

    def set_user_preferences(self, user_id: str, preferences: dict[str, float]) -> bool:
        """Store user preferences in Redis with the configured TTL."""
        key = prefs_key(user_id)
        try:
            payload = json.dumps(preferences)
            self._client.setex(key, self._settings.redis_cache_ttl, payload)
            logger.info(
                "Populated Redis preference cache",
                extra={
                    "user_id": user_id,
                    "cache_key": key,
                    "ttl_sec": self._settings.redis_cache_ttl,
                },
            )
            return True
        except (RedisError, OSError) as exc:
            logger.warning(
                "Failed to write user preferences to Redis",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return False

    def delete_user_preferences(self, user_id: str) -> bool:
        """Invalidate cached preferences for a user."""
        key = prefs_key(user_id)
        try:
            self._client.delete(key)
            logger.info("Invalidated Redis preference cache", extra={"user_id": user_id, "cache_key": key})
            return True
        except (RedisError, OSError) as exc:
            logger.warning(
                "Failed to invalidate Redis preference cache",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return False

    def get_viewed_items(self, user_id: str) -> set[str]:
        """Return item IDs previously recommended/viewed by the user."""
        key = viewed_key(user_id)
        try:
            members = self._client.smembers(key)
            return {str(m) for m in members} if members else set()
        except (RedisError, OSError) as exc:
            logger.warning(
                "Failed to read viewed items from Redis; proceeding without filtering",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return set()

    def mark_items_viewed(self, user_id: str, item_ids: list[str]) -> bool:
        """Add recommended item IDs to the shared Redis Set with a TTL."""
        if not item_ids:
            return True
        key = viewed_key(user_id)
        try:
            self._client.sadd(key, *item_ids)
            self._client.expire(key, self._settings.redis_viewed_ttl)
            return True
        except (RedisError, OSError) as exc:
            logger.warning(
                "Failed to record viewed items in Redis",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return False

    def clear_viewed_items(self, user_id: str) -> bool:
        """Clear tracked viewed items for a user session."""
        key = viewed_key(user_id)
        try:
            self._client.delete(key)
            logger.info("Cleared viewed items set", extra={"user_id": user_id, "cache_key": key})
            return True
        except (RedisError, OSError) as exc:
            logger.warning(
                "Failed to clear viewed items in Redis",
                extra={"user_id": user_id, "cache_key": key, "error": str(exc)},
            )
            return False

    def close(self) -> None:
        """Close the Redis connection pool if supported."""
        try:
            close_fn = getattr(self._client, "close", None)
            if callable(close_fn):
                close_fn()
        except Exception as exc:
            logger.warning("Error closing Redis client", extra={"error": str(exc)})
