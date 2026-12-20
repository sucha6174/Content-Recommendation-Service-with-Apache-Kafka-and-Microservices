"""Canonical event, API request, and response schemas."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class UserViewRequest(BaseModel):
    """Incoming HTTP payload for POST /api/events/view."""

    model_config = ConfigDict(str_strip_whitespace=True)

    user_id: str = Field(..., min_length=1, max_length=128, description="Unique user identifier")
    item_id: str = Field(..., min_length=1, max_length=128, description="Unique item identifier")
    timestamp: datetime = Field(..., description="ISO 8601 interaction timestamp")

    @field_validator("timestamp", mode="after")
    @classmethod
    def ensure_timezone(cls, value: datetime) -> datetime:
        """Normalize naive timestamps to UTC for consistent event ordering."""
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


class UserInteractionEvent(BaseModel):
    """JSON event contract published to the Kafka `user_interactions` topic."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_id: str = Field(
        default_factory=lambda: str(uuid4()),
        min_length=1,
        max_length=128,
        description="Idempotency identifier assigned at ingestion time",
    )
    user_id: str = Field(..., min_length=1, max_length=128)
    item_id: str = Field(..., min_length=1, max_length=128)
    timestamp: datetime

    @field_validator("timestamp", mode="after")
    @classmethod
    def ensure_timezone(cls, value: datetime) -> datetime:
        """Normalize timestamps to UTC."""
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def to_kafka_json(self) -> str:
        """Serialize event to a deterministic JSON string."""
        return self.model_dump_json()


class EventAcceptedResponse(BaseModel):
    """HTTP 202 response body returned by the Event Ingestion API."""

    status: str = "accepted"
    event_id: str
    topic: str
    user_id: str
    item_id: str


class RecommendationResponse(BaseModel):
    """HTTP 200 response body returned by the Recommendation API."""

    user_id: str
    recommendations: list[str]
    cache_hit: bool = False


class ErrorResponse(BaseModel):
    """Standardized error payload returned by all REST services."""

    error: str
    detail: Any = None
    service: str
