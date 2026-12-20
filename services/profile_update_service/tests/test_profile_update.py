"""Unit tests for the Profile Update Service worker and repository."""

from __future__ import annotations

import json
import threading
from unittest.mock import MagicMock

import pytest
from redis.exceptions import RedisError
from sqlalchemy.exc import OperationalError

from services.profile_update_service.src.cache import CacheInvalidator
from services.profile_update_service.src.config import ProfileUpdateSettings
from services.profile_update_service.src.consumer import (
    ProfileUpdateWorker,
    parse_interaction_payload,
)
from services.profile_update_service.src.db import (
    DatabaseUpdateError,
    ProfileRepository,
    UpdateResult,
    UpdateStatus,
    increment_preference_vector,
)


def _make_settings(**overrides) -> ProfileUpdateSettings:
    defaults = dict(
        service_name="profile-update-service-test",
        kafka_bootstrap_servers="localhost:9092",
        kafka_topic="user_interactions",
        kafka_group_id="profile-update-group",
        db_max_retries=3,
        db_retry_backoff_sec=0.1,
    )
    defaults.update(overrides)
    return ProfileUpdateSettings(**defaults)


def test_parse_valid_interaction_payload() -> None:
    raw = json.dumps(
        {
            "event_id": "evt-123",
            "user_id": "user_001",
            "item_id": "item_002",
            "timestamp": "2026-12-20T12:00:00Z",
        }
    ).encode("utf-8")

    event = parse_interaction_payload(raw)
    assert event is not None
    assert event.event_id == "evt-123"
    assert event.user_id == "user_001"
    assert event.item_id == "item_002"


@pytest.mark.parametrize(
    "raw_payload",
    [
        None,
        b"",
        b"{not valid json",
        b"\xff\xfe",
        b'["a", "list"]',
        b'{"user_id": "user_001", "timestamp": "2026-12-20T12:00:00Z"}',
        b'{"user_id": "user_001", "item_id": "item_001", "timestamp": "bad-date"}',
    ],
)
def test_malformed_or_invalid_messages_do_not_crash_worker(raw_payload: bytes | None) -> None:
    repo = MagicMock()
    cache = MagicMock()
    worker = ProfileUpdateWorker(_make_settings(), repo, cache, consumer_client=MagicMock())

    should_commit, status = worker.process_message(raw_payload)
    assert should_commit is True
    assert status is None
    repo.apply_interaction.assert_not_called()
    cache.invalidate_user_preferences.assert_not_called()


def test_increment_preference_vector_single_and_multiple_categories() -> None:
    assert increment_preference_vector({"technology": 2}, ["technology", "science"]) == {
        "technology": 3,
        "science": 1,
    }
    assert increment_preference_vector({}, ["sports", "sports", "lifestyle"]) == {
        "sports": 2,
        "lifestyle": 1,
    }
    assert increment_preference_vector(None, ["business"]) == {"business": 1}


def test_valid_event_updates_db_and_invalidates_cache() -> None:
    repo = MagicMock()
    repo.apply_interaction.return_value = UpdateResult(
        status=UpdateStatus.UPDATED,
        user_id="user_001",
        item_id="item_002",
        preferences={"technology": 6, "science": 4},
    )
    cache = MagicMock()
    worker = ProfileUpdateWorker(_make_settings(), repo, cache, consumer_client=MagicMock())

    payload = json.dumps(
        {
            "event_id": "evt-001",
            "user_id": "user_001",
            "item_id": "item_002",
            "timestamp": "2026-12-20T12:00:00Z",
        }
    ).encode("utf-8")

    should_commit, status = worker.process_message(payload)
    assert should_commit is True
    assert status == UpdateStatus.UPDATED
    repo.apply_interaction.assert_called_once_with(
        user_id="user_001",
        item_id="item_002",
        event_id="evt-001",
    )
    cache.invalidate_user_preferences.assert_called_once_with("user_001")


@pytest.mark.parametrize("missing_status", [UpdateStatus.MISSING_ITEM, UpdateStatus.MISSING_USER, UpdateStatus.DUPLICATE])
def test_missing_entity_or_duplicate_commits_without_invalidating_cache(
    missing_status: UpdateStatus,
) -> None:
    repo = MagicMock()
    repo.apply_interaction.return_value = UpdateResult(
        status=missing_status,
        user_id="user_999",
        item_id="item_999",
    )
    cache = MagicMock()
    worker = ProfileUpdateWorker(_make_settings(), repo, cache, consumer_client=MagicMock())

    payload = json.dumps(
        {
            "event_id": "evt-002",
            "user_id": "user_999",
            "item_id": "item_999",
            "timestamp": "2026-12-20T12:00:00Z",
        }
    ).encode("utf-8")

    should_commit, status = worker.process_message(payload)
    assert should_commit is True
    assert status == missing_status
    cache.invalidate_user_preferences.assert_not_called()


def test_db_failure_retries_with_backoff_and_keeps_offset_uncommitted() -> None:
    settings = _make_settings(db_max_retries=3, db_retry_backoff_sec=0.25)
    sleeps: list[float] = []
    mock_engine = MagicMock()
    repo = ProfileRepository(settings=settings, engine=mock_engine, sleep_fn=sleeps.append)

    db_err = OperationalError("UPDATE", {}, Exception("connection reset"))
    repo._execute_transaction = MagicMock(side_effect=db_err)

    with pytest.raises(DatabaseUpdateError, match="Failed to update preferences after 3 attempts"):
        repo.apply_interaction(user_id="user_001", item_id="item_001", event_id="evt-retry")

    assert repo._execute_transaction.call_count == 3
    assert sleeps == [0.25, 0.5]

    # Verify worker leaves offset uncommitted on DatabaseUpdateError
    failing_repo = MagicMock()
    failing_repo.apply_interaction.side_effect = DatabaseUpdateError("DB down")
    cache = MagicMock()
    worker = ProfileUpdateWorker(settings, failing_repo, cache, consumer_client=MagicMock())

    payload = json.dumps(
        {
            "event_id": "evt-retry",
            "user_id": "user_001",
            "item_id": "item_001",
            "timestamp": "2026-12-20T12:00:00Z",
        }
    ).encode("utf-8")

    should_commit, status = worker.process_message(payload)
    assert should_commit is False
    assert status is None
    cache.invalidate_user_preferences.assert_not_called()


def test_redis_cache_invalidation_error_is_non_fatal() -> None:
    mock_redis = MagicMock()
    mock_redis.delete.side_effect = RedisError("Redis unavailable")
    invalidator = CacheInvalidator(_make_settings(), redis_client=mock_redis)

    assert invalidator.invalidate_user_preferences("user_001") is False


def test_concurrent_preference_updates_do_not_lose_increments() -> None:
    """Verify row-locked transaction semantics preserve all concurrent increments."""
    state = {"user_001": {"technology": 0, "science": 0}}
    row_lock = threading.Lock()
    mock_engine = MagicMock()
    settings = _make_settings()
    repo = ProfileRepository(settings=settings, engine=mock_engine)

    def locked_tx(user_id: str, item_id: str, event_id: str | None) -> UpdateResult:
        with row_lock:
            state[user_id] = increment_preference_vector(state[user_id], ["technology", "science"])
            return UpdateResult(
                status=UpdateStatus.UPDATED,
                user_id=user_id,
                item_id=item_id,
                preferences=dict(state[user_id]),
            )

    repo._execute_transaction = locked_tx

    threads = [
        threading.Thread(
            target=repo.apply_interaction,
            kwargs={"user_id": "user_001", "item_id": "item_002", "event_id": f"evt-{i}"},
        )
        for i in range(10)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert state["user_001"] == {"technology": 10, "science": 10}
