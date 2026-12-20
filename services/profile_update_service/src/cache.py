"""Best-effort Redis cache invalidation after user preference updates."""

from __future__ import annotations

import logging
from typing import Any

import redis
from redis.exceptions import RedisError

from services.profile_update_service.src.config import ProfileUpdateSettings

logger = logging.getLogger(__name__)


def build_prefs_cache_key(user_id: str) -> str:
    """Return the canonical Redis key storing a user's preference vector."""
    return f"user:{user_id}:prefs"


class CacheInvalidator:
    """Deletes stale user preference entries from Redis without blocking DB commits."""

    def __init__(
        self,
        settings: ProfileUpdateSettings,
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

    def invalidate_user_preferences(self, user_id: str) -> bool:
        """Delete user preference cache key. Failures are logged and safely ignored."""
        key = build_prefs_cache_key(user_id)
        try:
            self._client.delete(key)
            logger.info(
                "Invalidated cached user preferences",
                extra={"user_id": user_id, "cache_key": key},
            )
            return True
        except (RedisError, OSError) as exc:
            logger.warning(
                "Failed to invalidate Redis preference cache; relying on TTL",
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
