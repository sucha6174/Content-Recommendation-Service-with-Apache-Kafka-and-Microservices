"""FastAPI entrypoint for the Event Ingestion API."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import Depends, FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from services.event_ingestion_api.src.config import IngestionSettings, get_settings
from services.event_ingestion_api.src.producer import EventProducer, ProducerPublishError
from shared.schemas.events import (
    ErrorResponse,
    EventAcceptedResponse,
    UserInteractionEvent,
    UserViewRequest,
)
from shared.utilities.logging import configure_logging

settings = get_settings()
configure_logging(service_name=settings.service_name, level=settings.log_level)
logger = logging.getLogger(__name__)


def create_app(
    app_settings: IngestionSettings | None = None,
    producer_override: EventProducer | None = None,
) -> FastAPI:
    """Application factory supporting dependency injection for unit testing."""
    cfg = app_settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        producer = producer_override or EventProducer(settings=cfg)
        application.state.producer = producer
        application.state.settings = cfg

        if producer_override is None:
            try:
                producer.start()
            except Exception as exc:
                logger.error(
                    "Kafka producer failed to start during lifespan startup",
                    extra={"error": str(exc)},
                )
        yield
        producer.flush_and_close()

    application = FastAPI(
        title="Event Ingestion API",
        description="Lightweight HTTP ingestion service publishing user interaction events to Apache Kafka.",
        version="1.0.0",
        lifespan=lifespan,
    )

    @application.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        errors = [
            {
                "field": ".".join(str(part) for part in err.get("loc", [])),
                "message": err.get("msg", "Invalid value"),
                "type": err.get("type", "validation_error"),
            }
            for err in exc.errors()
        ]
        logger.warning(
            "Invalid interaction payload rejected",
            extra={"path": request.url.path, "errors": errors},
        )
        body = ErrorResponse(
            error="Invalid request payload",
            detail=errors,
            service=cfg.service_name,
        )
        return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content=body.model_dump())

    @application.exception_handler(Exception)
    async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        logger.error(
            "Unhandled exception in Event Ingestion API",
            extra={"path": request.url.path, "error": str(exc)},
        )
        body = ErrorResponse(
            error="Internal server error",
            detail="An unexpected error occurred while processing the request.",
            service=cfg.service_name,
        )
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=body.model_dump(),
        )

    def get_producer(request: Request) -> EventProducer:
        return request.app.state.producer

    @application.get("/health", tags=["Health"])
    def health_check(producer: EventProducer = Depends(get_producer)) -> dict[str, object]:
        return {
            "status": "healthy" if producer.is_ready else "degraded",
            "service": cfg.service_name,
            "kafka_topic": cfg.kafka_topic,
            "producer_ready": producer.is_ready,
        }

    @application.post(
        "/api/events/view",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=EventAcceptedResponse,
        responses={
            400: {"model": ErrorResponse, "description": "Invalid or missing request fields"},
            500: {"model": ErrorResponse, "description": "Kafka broker unavailable"},
        },
        tags=["Events"],
    )
    def ingest_view_event(
        payload: UserViewRequest,
        producer: EventProducer = Depends(get_producer),
    ) -> EventAcceptedResponse | JSONResponse:
        event = UserInteractionEvent(
            user_id=payload.user_id,
            item_id=payload.item_id,
            timestamp=payload.timestamp,
        )

        try:
            producer.publish_event(event)
        except ProducerPublishError as exc:
            logger.error(
                "Event rejected due to Kafka producer failure",
                extra={
                    "event_id": event.event_id,
                    "user_id": event.user_id,
                    "item_id": event.item_id,
                    "error": str(exc),
                },
            )
            error_body = ErrorResponse(
                error="Failed to publish event to message broker",
                detail="Kafka broker is temporarily unavailable. Please retry.",
                service=cfg.service_name,
            )
            return JSONResponse(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                content=error_body.model_dump(),
            )

        logger.info(
            "Interaction event accepted for publishing",
            extra={
                "event_id": event.event_id,
                "user_id": event.user_id,
                "item_id": event.item_id,
                "topic": producer.topic,
            },
        )
        return EventAcceptedResponse(
            status="accepted",
            event_id=event.event_id,
            topic=producer.topic,
            user_id=event.user_id,
            item_id=event.item_id,
        )

    return application


app = create_app()
