"""Unit tests for the Event Ingestion API."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from confluent_kafka import KafkaException
from fastapi.testclient import TestClient

from services.event_ingestion_api.src.config import IngestionSettings
from services.event_ingestion_api.src.main import create_app
from services.event_ingestion_api.src.producer import EventProducer, ProducerPublishError
from shared.schemas.events import UserInteractionEvent


def _make_settings() -> IngestionSettings:
    return IngestionSettings(
        service_name="event-ingestion-api-test",
        kafka_bootstrap_servers="localhost:9092",
        kafka_topic="user_interactions",
        kafka_producer_retries=3,
        kafka_producer_flush_timeout_sec=2.0,
    )


def test_ingest_valid_event_returns_202() -> None:
    settings = _make_settings()
    mock_kafka_producer = MagicMock()
    producer = EventProducer(settings=settings, producer_client=mock_kafka_producer)
    app = create_app(app_settings=settings, producer_override=producer)

    with TestClient(app) as client:
        response = client.post(
            "/api/events/view",
            json={
                "user_id": "user_001",
                "item_id": "item_002",
                "timestamp": "2026-12-20T10:15:30Z",
            },
        )

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "accepted"
    assert data["topic"] == "user_interactions"
    assert data["user_id"] == "user_001"
    assert data["item_id"] == "item_002"
    assert data["event_id"]

    mock_kafka_producer.produce.assert_called_once()
    call_kwargs = mock_kafka_producer.produce.call_args.kwargs
    assert call_kwargs["topic"] == "user_interactions"
    assert call_kwargs["key"] == b"user_001"
    mock_kafka_producer.poll.assert_called_once_with(0)
    mock_kafka_producer.flush.assert_called_once_with(timeout=2.0)


@pytest.mark.parametrize(
    "payload",
    [
        {"item_id": "item_001", "timestamp": "2026-12-20T10:15:30Z"},
        {"user_id": "user_001", "timestamp": "2026-12-20T10:15:30Z"},
        {"user_id": "user_001", "item_id": "item_001", "timestamp": "not-a-timestamp"},
        {"user_id": "   ", "item_id": "item_001", "timestamp": "2026-12-20T10:15:30Z"},
        {"user_id": "user_001", "item_id": "", "timestamp": "2026-12-20T10:15:30Z"},
        {},
    ],
)
def test_ingest_invalid_payload_returns_400(payload: dict) -> None:
    settings = _make_settings()
    mock_kafka_producer = MagicMock()
    producer = EventProducer(settings=settings, producer_client=mock_kafka_producer)
    app = create_app(app_settings=settings, producer_override=producer)

    with TestClient(app) as client:
        response = client.post("/api/events/view", json=payload)

    assert response.status_code == 400
    body = response.json()
    assert body["error"] == "Invalid request payload"
    assert body["service"] == settings.service_name
    assert isinstance(body["detail"], list)
    mock_kafka_producer.produce.assert_not_called()


def test_ingest_malformed_json_returns_400() -> None:
    settings = _make_settings()
    producer = EventProducer(settings=settings, producer_client=MagicMock())
    app = create_app(app_settings=settings, producer_override=producer)

    with TestClient(app) as client:
        response = client.post(
            "/api/events/view",
            content="{invalid-json",
            headers={"Content-Type": "application/json"},
        )

    assert response.status_code == 400


def test_kafka_publish_failure_returns_500() -> None:
    settings = _make_settings()
    mock_kafka_producer = MagicMock()
    mock_kafka_producer.produce.side_effect = KafkaException("Broker unavailable")
    producer = EventProducer(settings=settings, producer_client=mock_kafka_producer)
    app = create_app(app_settings=settings, producer_override=producer)

    with TestClient(app) as client:
        response = client.post(
            "/api/events/view",
            json={
                "user_id": "user_001",
                "item_id": "item_003",
                "timestamp": "2026-12-20T10:15:30Z",
            },
        )

    assert response.status_code == 500
    body = response.json()
    assert "message broker" in body["error"].lower()


def test_producer_buffer_error_raises_publish_error() -> None:
    settings = _make_settings()
    mock_kafka_producer = MagicMock()
    mock_kafka_producer.produce.side_effect = BufferError("Local queue full")
    producer = EventProducer(settings=settings, producer_client=mock_kafka_producer)

    event = UserInteractionEvent(
        user_id="user_001",
        item_id="item_001",
        timestamp=datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc),
    )

    with pytest.raises(ProducerPublishError, match="buffer is full"):
        producer.publish_event(event)


def test_singleton_producer_reused_and_flushed_on_shutdown() -> None:
    settings = _make_settings()
    mock_kafka_producer = MagicMock()
    mock_kafka_producer.flush.return_value = 0
    producer = EventProducer(settings=settings, producer_client=mock_kafka_producer)
    app = create_app(app_settings=settings, producer_override=producer)

    with TestClient(app) as client:
        assert client.get("/health").json()["status"] == "healthy"
        for i in range(3):
            res = client.post(
                "/api/events/view",
                json={
                    "user_id": "user_001",
                    "item_id": f"item_00{i + 1}",
                    "timestamp": "2026-12-20T10:15:30Z",
                },
            )
            assert res.status_code == 202

    assert mock_kafka_producer.produce.call_count == 3
    assert mock_kafka_producer.flush.call_count == 1
    assert not producer.is_ready


def test_uninitialized_producer_reports_degraded_and_returns_500() -> None:
    settings = _make_settings()
    producer = EventProducer(settings=settings, producer_client=None)
    app = create_app(app_settings=settings, producer_override=producer)

    with TestClient(app) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["status"] == "degraded"
        assert health.json()["producer_ready"] is False

        res = client.post(
            "/api/events/view",
            json={
                "user_id": "user_001",
                "item_id": "item_001",
                "timestamp": "2026-12-20T10:15:30Z",
            },
        )
        assert res.status_code == 500
