"""Deterministic recommendation ranking engine with cache-aside and viewed-item filtering."""

from __future__ import annotations

import logging
from typing import Any

from services.recommendation_api.src.cache import RecommendationCache
from services.recommendation_api.src.config import RecommendationSettings
from services.recommendation_api.src.db import RecommendationRepository

logger = logging.getLogger(__name__)


class UserNotFoundError(LookupError):
    """Raised when recommendations are requested for a non-existent user."""


def get_top_categories(preferences: dict[str, float], max_categories: int = 5) -> list[str]:
    """Return user's highest-scoring categories in deterministic descending order."""
    positive_entries = [
        (category, float(score))
        for category, score in preferences.items()
        if float(score) > 0
    ]
    positive_entries.sort(key=lambda item: (-item[1], item[0]))
    return [category for category, _ in positive_entries[:max_categories]]


def rank_candidates(
    candidates: list[dict[str, Any]],
    preferences: dict[str, float],
    viewed_ids: set[str],
    limit: int = 5,
) -> list[str]:
    """Deterministically rank unviewed candidate items by summed category preference scores."""
    seen: set[str] = set()
    scored: list[tuple[float, int, str]] = []

    for item in candidates:
        item_id = str(item.get("item_id", ""))
        if not item_id or item_id in viewed_ids or item_id in seen:
            continue
        seen.add(item_id)

        categories = item.get("categories") or []
        total_score = sum(float(preferences.get(cat, 0.0)) for cat in categories)
        match_count = sum(1 for cat in categories if float(preferences.get(cat, 0.0)) > 0)
        scored.append((total_score, match_count, item_id))

    scored.sort(key=lambda entry: (-entry[0], -entry[1], entry[2]))
    return [item_id for _, _, item_id in scored[:limit]]


class RecommendationEngine:
    """Coordinates cache-aside preference lookup, indexed retrieval, ranking, and tracking."""

    def __init__(
        self,
        settings: RecommendationSettings,
        repository: RecommendationRepository,
        cache: RecommendationCache,
    ) -> None:
        self._settings = settings
        self._repository = repository
        self._cache = cache

    def get_recommendations(
        self,
        user_id: str,
        limit: int | None = None,
    ) -> tuple[list[str], bool]:
        """Generate up to `limit` unviewed recommendations for `user_id`.

        Returns (recommended_item_ids, cache_hit).
        """
        effective_limit = min(limit or self._settings.max_recommendations, self._settings.max_recommendations)

        # 1. Cache-Aside preference lookup
        cached_prefs = self._cache.get_user_preferences(user_id)
        if cached_prefs is not None:
            preferences = cached_prefs
            cache_hit = True
        else:
            db_prefs = self._repository.get_user_preferences(user_id)
            if db_prefs is None:
                raise UserNotFoundError(f"User '{user_id}' not found")
            preferences = db_prefs
            cache_hit = False
            self._cache.set_user_preferences(user_id, preferences)

        # 2. Load shared viewed-item set from Redis
        viewed_ids = self._cache.get_viewed_items(user_id)

        # 3. Indexed candidate retrieval for top categories
        top_categories = get_top_categories(
            preferences=preferences,
            max_categories=self._settings.top_categories_limit,
        )

        candidates = self._repository.get_candidate_items_by_categories(
            categories=top_categories,
            excluded_ids=viewed_ids,
            limit=self._settings.candidate_fetch_limit,
        )

        recommendations = rank_candidates(
            candidates=candidates,
            preferences=preferences,
            viewed_ids=viewed_ids,
            limit=effective_limit,
        )

        # 4. Bounded fallback for cold-start users or when top categories run low
        if len(recommendations) < effective_limit:
            needed = effective_limit - len(recommendations)
            excluded = viewed_ids | set(recommendations)
            fallback_candidates = self._repository.get_fallback_items(
                excluded_ids=excluded,
                limit=needed,
            )
            fallback_ranked = rank_candidates(
                candidates=fallback_candidates,
                preferences=preferences,
                viewed_ids=excluded,
                limit=needed,
            )
            recommendations.extend(fallback_ranked)

        # 5. Record returned recommendations in Redis Set for session filtering
        self._cache.mark_items_viewed(user_id, recommendations)

        logger.info(
            "Generated recommendations",
            extra={
                "user_id": user_id,
                "cache_hit": cache_hit,
                "top_categories": top_categories,
                "recommendation_count": len(recommendations),
            },
        )
        return recommendations, cache_hit

    def clear_viewed_history(self, user_id: str) -> bool:
        """Clear tracked viewed items for a user."""
        return self._cache.clear_viewed_items(user_id)
