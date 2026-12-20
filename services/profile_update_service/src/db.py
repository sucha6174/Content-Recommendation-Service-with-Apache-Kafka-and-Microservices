"""Atomic, race-condition-safe PostgreSQL JSONB preference updater."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from services.profile_update_service.src.config import ProfileUpdateSettings

logger = logging.getLogger(__name__)


class UpdateStatus(str, Enum):
    """Outcome of applying a single interaction event to PostgreSQL."""

    UPDATED = "updated"
    DUPLICATE = "duplicate"
    MISSING_USER = "missing_user"
    MISSING_ITEM = "missing_item"


@dataclass(frozen=True)
class UpdateResult:
    """Structured result returned by the preference repository."""

    status: UpdateStatus
    user_id: str
    item_id: str
    preferences: dict[str, Any] | None = None


class DatabaseUpdateError(RuntimeError):
    """Raised when a database update fails after exhausting configured retries."""


# Single atomic CTE query:
# - Counts categories for the item (handles multi-category & repeated entries)
# - Locks the target user row with FOR UPDATE to prevent lost-update race conditions
# - Increments matching category scores inside the JSONB preference vector
_ATOMIC_PREF_UPDATE_SQL = text(
    """
    WITH item_cats AS (
        SELECT cat, COUNT(*)::int AS inc
        FROM items, unnest(categories) AS cat
        WHERE item_id = :item_id
        GROUP BY cat
    ),
    locked_user AS (
        SELECT user_id, preferences
        FROM users
        WHERE user_id = :user_id
        FOR UPDATE
    ),
    merged AS (
        SELECT
            lu.user_id,
            COALESCE(lu.preferences, '{}'::jsonb) ||
            COALESCE(
                (
                    SELECT jsonb_object_agg(
                        ic.cat,
                        COALESCE((lu.preferences ->> ic.cat)::int, 0) + ic.inc
                    )
                    FROM item_cats ic
                ),
                '{}'::jsonb
            ) AS new_preferences
        FROM locked_user lu
        WHERE EXISTS (SELECT 1 FROM item_cats)
    )
    UPDATE users u
    SET preferences = m.new_preferences,
        updated_at = NOW()
    FROM merged m
    WHERE u.user_id = m.user_id
    RETURNING u.user_id, u.preferences;
    """
)

_CHECK_EVENT_INSERT_SQL = text(
    """
    INSERT INTO processed_events (event_id, user_id, item_id)
    VALUES (:event_id, :user_id, :item_id)
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id;
    """
)

_CHECK_EXISTS_SQL = text(
    """
    SELECT
        EXISTS (SELECT 1 FROM users WHERE user_id = :user_id) AS user_exists,
        EXISTS (SELECT 1 FROM items WHERE item_id = :item_id) AS item_exists;
    """
)


def increment_preference_vector(
    current_preferences: dict[str, int] | None,
    categories: list[str],
) -> dict[str, int]:
    """Pure helper incrementing category counts (useful for unit testing and documentation)."""
    updated = dict(current_preferences or {})
    for category in categories:
        if not category:
            continue
        updated[category] = int(updated.get(category, 0)) + 1
    return updated


class ProfileRepository:
    """Manages PostgreSQL transactions for atomic JSONB preference updates."""

    def __init__(
        self,
        settings: ProfileUpdateSettings,
        engine: Engine | None = None,
        sleep_fn: Any = time.sleep,
    ) -> None:
        self._settings = settings
        self._sleep = sleep_fn
        self._engine = engine or create_engine(
            settings.build_database_url(),
            pool_size=settings.postgres_pool_size,
            max_overflow=settings.postgres_max_overflow,
            pool_pre_ping=True,
            future=True,
        )

    def apply_interaction(
        self,
        user_id: str,
        item_id: str,
        event_id: str | None = None,
    ) -> UpdateResult:
        """Apply an interaction event atomically with retry/backoff on DB errors."""
        last_error: Exception | None = None

        for attempt in range(1, self._settings.db_max_retries + 1):
            try:
                return self._execute_transaction(
                    user_id=user_id,
                    item_id=item_id,
                    event_id=event_id,
                )
            except SQLAlchemyError as exc:
                last_error = exc
                logger.error(
                    "Database error while updating user preferences",
                    extra={
                        "event_id": event_id,
                        "user_id": user_id,
                        "item_id": item_id,
                        "attempt": attempt,
                        "max_retries": self._settings.db_max_retries,
                        "error": str(exc),
                    },
                )
                if attempt < self._settings.db_max_retries:
                    backoff = self._settings.db_retry_backoff_sec * (2 ** (attempt - 1))
                    if backoff > 0:
                        self._sleep(backoff)

        raise DatabaseUpdateError(
            f"Failed to update preferences after {self._settings.db_max_retries} attempts: {last_error}"
        ) from last_error

    def _execute_transaction(
        self,
        user_id: str,
        item_id: str,
        event_id: str | None,
    ) -> UpdateResult:
        """Run idempotency check and atomic preference increment in one transaction."""
        with self._engine.begin() as conn:
            # 1. Verify target user and item exist first so missing entities are never recorded
            #    as processed or silently corrupt state.
            exists_row = conn.execute(
                _CHECK_EXISTS_SQL,
                {"user_id": user_id, "item_id": item_id},
            ).mappings().one()

            if not exists_row["item_exists"]:
                logger.warning(
                    "Item not found; skipping preference update",
                    extra={"event_id": event_id, "user_id": user_id, "item_id": item_id},
                )
                return UpdateResult(status=UpdateStatus.MISSING_ITEM, user_id=user_id, item_id=item_id)

            if not exists_row["user_exists"]:
                logger.warning(
                    "User not found; skipping preference update",
                    extra={"event_id": event_id, "user_id": user_id, "item_id": item_id},
                )
                return UpdateResult(status=UpdateStatus.MISSING_USER, user_id=user_id, item_id=item_id)

            # 2. Enforce idempotency when event_id is provided.
            if event_id:
                inserted = conn.execute(
                    _CHECK_EVENT_INSERT_SQL,
                    {"event_id": event_id, "user_id": user_id, "item_id": item_id},
                ).first()
                if inserted is None:
                    logger.info(
                        "Duplicate event ignored",
                        extra={"event_id": event_id, "user_id": user_id, "item_id": item_id},
                    )
                    return UpdateResult(
                        status=UpdateStatus.DUPLICATE,
                        user_id=user_id,
                        item_id=item_id,
                    )

            # 3. Perform single atomic locked JSONB update.
            updated_row = conn.execute(
                _ATOMIC_PREF_UPDATE_SQL,
                {"user_id": user_id, "item_id": item_id},
            ).mappings().first()

            if updated_row is None:
                # Handles rare concurrent delete between check and update.
                return UpdateResult(status=UpdateStatus.MISSING_USER, user_id=user_id, item_id=item_id)

            new_prefs = dict(updated_row["preferences"] or {})
            logger.info(
                "User preferences updated atomically",
                extra={
                    "event_id": event_id,
                    "user_id": user_id,
                    "item_id": item_id,
                    "preferences": new_prefs,
                },
            )
            return UpdateResult(
                status=UpdateStatus.UPDATED,
                user_id=user_id,
                item_id=item_id,
                preferences=new_prefs,
            )

    def close(self) -> None:
        """Dispose SQLAlchemy connection pool."""
        try:
            self._engine.dispose()
        except Exception as exc:
            logger.warning("Error disposing database engine", extra={"error": str(exc)})
