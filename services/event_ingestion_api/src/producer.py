"""Long-lived Kafka producer wrapper with retry, topic setup, and graceful shutdown."""

from __future__ import annotations

import logging
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from services.event_ingestion_api.src.config import IngestionSettings
from shared.schemas.events import UserInteractionEvent

logger = logging.getLogger(__name__)


class ProducerPublishError(RuntimeError):
    """Raised when an event cannot be queued into the Kafka producer buffer."""


class EventProducer:
    """Singleton Kafka producer publishing user interaction events."""

    def __init__(
        self,
        settings: IngestionSettings,
        producer_client: Any | None = None,
        admin_client: Any | None = None,
    ) -> None:
        self._settings = settings
        self._topic = settings.kafka_topic
        self._producer = producer_client
        self._admin = admin_client
        self._started = producer_client is not None

    @property
    def is_ready(self) -> bool:
        """Whether the underlying producer has been initialized."""
        return self._started and self._producer is not None

    @property
    def topic(self) -> str:
        """Target Kafka topic name."""
        return self._topic

    def start(self) -> None:
        """Initialize the Kafka producer and ensure the target topic exists."""
        if self._started and self._producer is not None:
            return

        self._ensure_topic_exists()

        producer_config = {
            "bootstrap.servers": self._settings.kafka_bootstrap_servers,
            "client.id": f"{self._settings.service_name}-producer",
            "acks": "all",
            "enable.idempotence": True,
            "retries": self._settings.kafka_producer_retries,
            "retry.backoff.ms": self._settings.kafka_producer_retry_backoff_ms,
            "delivery.timeout.ms": self._settings.kafka_producer_delivery_timeout_ms,
            "socket.timeout.ms": 5000,
            "linger.ms": 5,
        }
        self._producer = Producer(producer_config)
        self._started = True
        logger.info(
            "Kafka producer initialized",
            extra={
                "topic": self._topic,
                "bootstrap_servers": self._settings.kafka_bootstrap_servers,
            },
        )

    def _ensure_topic_exists(self) -> None:
        """Create the Kafka topic if it does not already exist (best-effort)."""
        try:
            admin = self._admin or AdminClient(
                {
                    "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                    "socket.timeout.ms": 5000,
                }
            )
            new_topic = NewTopic(
                topic=self._topic,
                num_partitions=self._settings.kafka_partitions,
                replication_factor=self._settings.kafka_replication_factor,
            )
            futures = admin.create_topics([new_topic])
            for topic_name, future in futures.items():
                try:
                    future.result(timeout=10)
                    logger.info("Created Kafka topic", extra={"topic": topic_name})
                except KafkaException as exc:
                    err = exc.args[0] if exc.args else None
                    if err is not None and err.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                        logger.info("Kafka topic already exists", extra={"topic": topic_name})
                    else:
                        logger.warning(
                            "Could not create Kafka topic; relying on broker auto-creation",
                            extra={"topic": topic_name, "error": str(exc)},
                        )
        except Exception as exc:
            logger.warning(
                "Kafka AdminClient topic check failed; proceeding with producer startup",
                extra={"topic": self._topic, "error": str(exc)},
            )

    def _delivery_callback(self, err: Any, msg: Any, event: UserInteractionEvent) -> None:
        """Handle asynchronous delivery reports from librdkafka."""
        if err is not None:
            logger.error(
                "Kafka message delivery failed",
                extra={
                    "event_id": event.event_id,
                    "user_id": event.user_id,
                    "item_id": event.item_id,
                    "topic": self._topic,
                    "error": str(err),
                },
            )
            return

        logger.info(
            "Kafka message delivered",
            extra={
                "event_id": event.event_id,
                "user_id": event.user_id,
                "item_id": event.item_id,
                "topic": msg.topic() if msg else self._topic,
                "partition": msg.partition() if msg else None,
                "offset": msg.offset() if msg else None,
            },
        )

    def publish_event(self, event: UserInteractionEvent) -> None:
        """Queue a validated user interaction event into Kafka keyed by user_id."""
        if not self.is_ready:
            raise ProducerPublishError("Kafka producer is not initialized")

        payload = event.to_kafka_json().encode("utf-8")
        key = event.user_id.encode("utf-8")

        try:
            self._producer.produce(
                topic=self._topic,
                key=key,
                value=payload,
                on_delivery=lambda err, msg: self._delivery_callback(err, msg, event),
            )
            # Trigger delivery callbacks without blocking the HTTP request thread.
            self._producer.poll(0)
        except BufferError as exc:
            logger.error(
                "Kafka producer local queue is full",
                extra={
                    "event_id": event.event_id,
                    "user_id": event.user_id,
                    "item_id": event.item_id,
                    "error": str(exc),
                },
            )
            raise ProducerPublishError("Kafka producer buffer is full") from exc
        except (KafkaException, Exception) as exc:
            logger.error(
                "Failed to publish event to Kafka",
                extra={
                    "event_id": event.event_id,
                    "user_id": event.user_id,
                    "item_id": event.item_id,
                    "topic": self._topic,
                    "error": str(exc),
                },
            )
            raise ProducerPublishError(f"Failed to enqueue event: {exc}") from exc

    def flush_and_close(self) -> None:
        """Flush buffered messages before container shutdown."""
        if self._producer is None:
            self._started = False
            return

        try:
            remaining = self._producer.flush(timeout=self._settings.kafka_producer_flush_timeout_sec)
            if remaining > 0:
                logger.warning(
                    "Kafka producer shutdown with unflushed messages",
                    extra={"unflushed_count": remaining, "topic": self._topic},
                )
            else:
                logger.info("Kafka producer flushed and closed cleanly", extra={"topic": self._topic})
        except Exception as exc:
            logger.error("Error while flushing Kafka producer", extra={"error": str(exc)})
        finally:
            self._started = False
