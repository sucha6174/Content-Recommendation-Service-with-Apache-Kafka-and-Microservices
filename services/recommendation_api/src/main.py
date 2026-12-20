"""FastAPI entrypoint for the Recommendation API."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import Depends, FastAPI, Query, Request, status
from fastapi.responses import JSONResponse

from services.recommendation_api.src.cache import RecommendationCache
from services.recommendation_api.src.config import RecommendationSettings, get_settings
from services.recommendation_api.src.db import RecommendationRepository
from services.recommendation_api.src.engine import RecommendationEngine, UserNotFoundError
from shared.schemas.events import ErrorResponse, RecommendationResponse
from shared.utilities.logging import configure_logging

settings = get_settings()
configure_logging(service_name=settings.service_name, level=settings.log_level)
logger = logging.getLogger(__name__)


def create_app(
    app_settings: RecommendationSettings | None = None,
    repository_override: RecommendationRepository | None = None,
    cache_override: RecommendationCache | None = None,
) -> FastAPI:
    """Application factory supporting dependency injection for unit testing."""
    cfg = app_settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        repository = repository_override or RecommendationRepository(settings=cfg)
        cache = cache_override or RecommendationCache(settings=cfg)
        engine = RecommendationEngine(settings=cfg, repository=repository, cache=cache)

        application.state.repository = repository
        application.state.cache = cache
        application.state.engine = engine
        application.state.settings = cfg

        logger.info("Recommendation API started", extra={"cache_ttl_sec": cfg.redis_cache_ttl})
        yield
        if repository_override is None:
            repository.close()
        if cache_override is None:
            cache.close()
        logger.info("Recommendation API shut down cleanly")

    application = FastAPI(
        title="Recommendation API",
        description="Read-optimized personalized content recommendation service using Redis Cache-Aside and PostgreSQL GIN indexing.",
        version="1.0.0",
        lifespan=lifespan,
    )

    @application.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        logger.error(
            "Unhandled exception in Recommendation API",
            extra={"path": request.url.path, "error": str(exc)},
        )
        body = ErrorResponse(
            error="Internal server error",
            detail="An unexpected error occurred while generating recommendations.",
            service=cfg.service_name,
        )
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=body.model_dump(),
        )

    def get_engine(request: Request) -> RecommendationEngine:
        return request.app.state.engine

    def get_repository(request: Request) -> RecommendationRepository:
        return request.app.state.repository

    def get_cache(request: Request) -> RecommendationCache:
        return request.app.state.cache

    @application.get("/health", tags=["Health"])
    def health_check(
        repository: RecommendationRepository = Depends(get_repository),
        cache: RecommendationCache = Depends(get_cache),
    ) -> JSONResponse:
        db_ok = repository.ping()
        redis_ok = cache.ping()
        overall = "healthy" if db_ok and redis_ok else ("degraded" if db_ok else "unhealthy")
        code = status.HTTP_200_OK if db_ok else status.HTTP_503_SERVICE_UNAVAILABLE
        return JSONResponse(
            status_code=code,
            content={
                "status": overall,
                "service": cfg.service_name,
                "postgres": "up" if db_ok else "down",
                "redis": "up" if redis_ok else "down",
            },
        )

    @application.get(
        "/api/recommendations/{user_id}",
        status_code=status.HTTP_200_OK,
        response_model=RecommendationResponse,
        responses={
            404: {"model": ErrorResponse, "description": "User not found"},
            500: {"model": ErrorResponse, "description": "Database error"},
        },
        tags=["Recommendations"],
    )
    def get_recommendations(
        user_id: str,
        limit: int = Query(default=5, ge=1, le=5, description="Maximum number of items to return (up to 5)"),
        engine: RecommendationEngine = Depends(get_engine),
    ) -> RecommendationResponse | JSONResponse:
        try:
            items, cache_hit = engine.get_recommendations(user_id=user_id, limit=limit)
        except UserNotFoundError:
            logger.info("Recommendation requested for unknown user", extra={"user_id": user_id})
            error_body = ErrorResponse(
                error="User not found",
                detail=f"User '{user_id}' does not exist.",
                service=cfg.service_name,
            )
            return JSONResponse(
                status_code=status.HTTP_404_NOT_FOUND,
                content=error_body.model_dump(),
            )

        return RecommendationResponse(
            user_id=user_id,
            recommendations=items,
            cache_hit=cache_hit,
        )

    @application.delete(
        "/api/recommendations/{user_id}/viewed",
        status_code=status.HTTP_200_OK,
        tags=["Recommendations"],
    )
    def reset_viewed_items(
        user_id: str,
        engine: RecommendationEngine = Depends(get_engine),
    ) -> dict[str, object]:
        cleared = engine.clear_viewed_history(user_id)
        return {
            "user_id": user_id,
            "cleared": cleared,
        }

    return application


app = create_app()
