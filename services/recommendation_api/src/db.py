"""Indexed PostgreSQL repository for user profiles and candidate item retrieval."""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from services.recommendation_api.src.config import RecommendationSettings

logger = logging.getLogger(__name__)

_GET_USER_PREFS_SQL = text(
    """
    SELECT preferences
    FROM users
    WHERE user_id = :user_id;
    """
)

# Uses GIN index on items(categories) with TEXT[] overlap operator (&&)
# and excludes already-viewed items directly inside PostgreSQL.
_GET_CANDIDATES_BY_CATEGORIES_SQL = text(
    """
    SELECT item_id, categories, features
    FROM items
    WHERE categories && CAST(:categories AS TEXT[])
      AND NOT (item_id = ANY(CAST(:excluded_ids AS TEXT[])))
    ORDER BY item_id
    LIMIT :limit;
    """
)

_GET_FALLBACK_ITEMS_SQL = text(
    """
    SELECT item_id, categories, features
    FROM items
    WHERE NOT (item_id = ANY(CAST(:excluded_ids AS TEXT[])))
    ORDER BY item_id
    LIMIT :limit;
    """
)


class RecommendationRepository:
    """Read-optimized PostgreSQL data access layer using connection pooling."""

    def __init__(
        self,
        settings: RecommendationSettings,
        engine: Engine | None = None,
    ) -> None:
        self._settings = settings
        self._engine = engine or create_engine(
            settings.build_database_url(),
            pool_size=settings.postgres_pool_size,
            max_overflow=settings.postgres_max_overflow,
            pool_pre_ping=True,
            future=True,
        )

    def ping(self) -> bool:
        """Check PostgreSQL connectivity for health endpoints."""
        try:
            with self._engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except SQLAlchemyError:
            return False

    def get_user_preferences(self, user_id: str) -> dict[str, float] | None:
        """Return user's JSONB preferences dict, or None if the user does not exist."""
        with self._engine.connect() as conn:
            row = conn.execute(_GET_USER_PREFS_SQL, {"user_id": user_id}).mappings().first()

        if row is None:
            return None

        raw_prefs = row["preferences"] or {}
        if not isinstance(raw_prefs, dict):
            return {}
        return {str(k): float(v) for k, v in raw_prefs.items()}

    def get_candidate_items_by_categories(
        self,
        categories: list[str],
        excluded_ids: set[str] | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch bounded candidate items matching the user's top categories via GIN index."""
        if not categories:
            return []

        fetch_limit = limit or self._settings.candidate_fetch_limit
        excluded = sorted(excluded_ids) if excluded_ids else []

        with self._engine.connect() as conn:
            rows = conn.execute(
                _GET_CANDIDATES_BY_CATEGORIES_SQL,
                {
                    "categories": categories,
                    "excluded_ids": excluded,
                    "limit": fetch_limit,
                },
            ).mappings().all()

        return [
            {
                "item_id": row["item_id"],
                "categories": list(row["categories"] or []),
                "features": dict(row["features"] or {}),
            }
            for row in rows
        ]

    def get_fallback_items(
        self,
        excluded_ids: set[str] | None = None,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """Fetch bounded fallback items for cold-start users or exhausted top categories."""
        if limit <= 0:
            return []

        excluded = sorted(excluded_ids) if excluded_ids else []

        with self._engine.connect() as conn:
            rows = conn.execute(
                _GET_FALLBACK_ITEMS_SQL,
                {
                    "excluded_ids": excluded,
                    "limit": limit,
                },
            ).mappings().all()

        return [
            {
                "item_id": row["item_id"],
                "categories": list(row["categories"] or []),
                "features": dict(row["features"] or {}),
            }
            for row in rows
        ]

    def close(self) -> None:
        """Dispose SQLAlchemy connection pool."""
        try:
            self._engine.dispose()
        except Exception as exc:
            logger.warning("Error disposing database engine", extra={"error": str(exc)})
