"""Unit tests for the Recommendation API, cache-aside logic, and ranking engine."""

from __future__ import annotations

import json
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
from redis.exceptions import RedisError

from services.recommendation_api.src.cache import RecommendationCache, prefs_key, viewed_key
from services.recommendation_api.src.config import RecommendationSettings
from services.recommendation_api.src.engine import (
    RecommendationEngine,
    get_top_categories,
    rank_candidates,
)
from services.recommendation_api.src.main import create_app


def _make_settings() -> RecommendationSettings:
    return RecommendationSettings(
        service_name="recommendation-api-test",
        redis_cache_ttl=3600,
        redis_viewed_ttl=1800,
        max_recommendations=5,
        top_categories_limit=5,
        candidate_fetch_limit=50,
    )


def _sample_items() -> list[dict]:
    return [
        {"item_id": "item_a", "categories": ["technology", "science"]},
        {"item_id": "item_b", "categories": ["technology"]},
        {"item_id": "item_c", "categories": ["science"]},
        {"item_id": "item_d", "categories": ["sports"]},
        {"item_id": "item_e", "categories": ["technology", "business"]},
        {"item_id": "item_f", "categories": ["science", "business"]},
        {"item_id": "item_g", "categories": ["entertainment"]},
    ]


def test_cache_hit_skips_db_preference_query() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.return_value = json.dumps({"technology": 5, "science": 3})
    mock_redis.smembers.return_value = set()
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.get_candidate_items_by_categories.return_value = _sample_items()
    mock_repo.get_fallback_items.return_value = []

    app = create_app(app_settings=settings, repository_override=mock_repo, cache_override=cache)
    with TestClient(app) as client:
        res = client.get("/api/recommendations/user_001")

    assert res.status_code == 200
    body = res.json()
    assert body["user_id"] == "user_001"
    assert body["cache_hit"] is True
    assert len(body["recommendations"]) == 5
    assert body["recommendations"][0] == "item_a"  # score 8 (tech 5 + science 3)
    mock_repo.get_user_preferences.assert_not_called()
    mock_redis.setex.assert_not_called()
    mock_redis.sadd.assert_called_once()


def test_cache_miss_queries_postgres_and_populates_redis_with_ttl() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.return_value = None
    mock_redis.smembers.return_value = set()
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.get_user_preferences.return_value = {"technology": 4, "science": 2}
    mock_repo.get_candidate_items_by_categories.return_value = _sample_items()
    mock_repo.get_fallback_items.return_value = []

    app = create_app(app_settings=settings, repository_override=mock_repo, cache_override=cache)
    with TestClient(app) as client:
        res = client.get("/api/recommendations/user_001")

    assert res.status_code == 200
    body = res.json()
    assert body["cache_hit"] is False
    mock_repo.get_user_preferences.assert_called_once_with("user_001")
    mock_redis.setex.assert_called_once_with(
        prefs_key("user_001"),
        3600,
        json.dumps({"technology": 4, "science": 2}),
    )


def test_missing_user_returns_404() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.return_value = None
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.get_user_preferences.return_value = None

    app = create_app(app_settings=settings, repository_override=mock_repo, cache_override=cache)
    with TestClient(app) as client:
        res = client.get("/api/recommendations/nonexistent_user")

    assert res.status_code == 404
    body = res.json()
    assert body["error"] == "User not found"
    mock_redis.setex.assert_not_called()


def test_ranking_order_deduplication_and_max_five_items() -> None:
    prefs = {"technology": 5.0, "science": 3.0, "business": 1.0}
    assert get_top_categories(prefs) == ["technology", "science", "business"]

    candidates = _sample_items() + [{"item_id": "item_a", "categories": ["technology", "science"]}]
    ranked = rank_candidates(candidates=candidates, preferences=prefs, viewed_ids=set(), limit=5)

    assert len(ranked) == 5
    assert len(set(ranked)) == 5  # no duplicates
    # item_a (8) > item_e (6) > item_b (5) > item_f (4) > item_c (3)
    assert ranked == ["item_a", "item_e", "item_b", "item_f", "item_c"]


def test_previously_viewed_items_are_excluded_and_tracked() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.return_value = json.dumps({"technology": 5, "science": 3})
    mock_redis.smembers.return_value = {"item_a", "item_b"}
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.get_candidate_items_by_categories.return_value = _sample_items()
    mock_repo.get_fallback_items.return_value = []

    engine = RecommendationEngine(settings=settings, repository=mock_repo, cache=cache)
    items, cache_hit = engine.get_recommendations("user_001")

    assert cache_hit is True
    assert "item_a" not in items
    assert "item_b" not in items
    assert len(items) == 5
    mock_redis.sadd.assert_called_once_with(viewed_key("user_001"), *items)
    mock_redis.expire.assert_called_once_with(viewed_key("user_001"), 1800)


def test_empty_preferences_uses_bounded_fallback() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.return_value = None
    mock_redis.smembers.return_value = set()
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.get_user_preferences.return_value = {}
    mock_repo.get_candidate_items_by_categories.return_value = []
    mock_repo.get_fallback_items.return_value = _sample_items()[:5]

    engine = RecommendationEngine(settings=settings, repository=mock_repo, cache=cache)
    items, cache_hit = engine.get_recommendations("user_012")

    assert cache_hit is False
    assert len(items) == 5
    mock_repo.get_candidate_items_by_categories.assert_called_once_with(
        categories=[],
        excluded_ids=set(),
        limit=50,
    )
    mock_repo.get_fallback_items.assert_called_once_with(excluded_ids=set(), limit=5)


def test_redis_failure_falls_back_safely_to_postgres() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.side_effect = RedisError("Redis down")
    mock_redis.setex.side_effect = RedisError("Redis down")
    mock_redis.smembers.side_effect = RedisError("Redis down")
    mock_redis.sadd.side_effect = RedisError("Redis down")
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.get_user_preferences.return_value = {"technology": 4}
    mock_repo.get_candidate_items_by_categories.return_value = _sample_items()
    mock_repo.get_fallback_items.return_value = []

    app = create_app(app_settings=settings, repository_override=mock_repo, cache_override=cache)
    with TestClient(app) as client:
        res = client.get("/api/recommendations/user_001")

    assert res.status_code == 200
    body = res.json()
    assert body["cache_hit"] is False
    assert len(body["recommendations"]) == 5


def test_corrupted_redis_json_treated_as_cache_miss() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.get.return_value = "{not-valid-json"
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    assert cache.get_user_preferences("user_001") is None


def test_cache_invalidation_and_viewed_reset_endpoint() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.delete.return_value = 1
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)
    mock_repo = MagicMock()

    assert cache.delete_user_preferences("user_001") is True
    mock_redis.delete.assert_called_with(prefs_key("user_001"))

    app = create_app(app_settings=settings, repository_override=mock_repo, cache_override=cache)
    with TestClient(app) as client:
        res = client.delete("/api/recommendations/user_001/viewed")

    assert res.status_code == 200
    assert res.json() == {"user_id": "user_001", "cleared": True}
    mock_redis.delete.assert_called_with(viewed_key("user_001"))


def test_health_endpoint_reports_degraded_when_redis_down() -> None:
    settings = _make_settings()
    mock_redis = MagicMock()
    mock_redis.ping.side_effect = RedisError("down")
    cache = RecommendationCache(settings=settings, redis_client=mock_redis)

    mock_repo = MagicMock()
    mock_repo.ping.return_value = True

    app = create_app(app_settings=settings, repository_override=mock_repo, cache_override=cache)
    with TestClient(app) as client:
        res = client.get("/health")

    assert res.status_code == 200
    assert res.json()["status"] == "degraded"
    assert res.json()["postgres"] == "up"
    assert res.json()["redis"] == "down"
