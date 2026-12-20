"""Headless Kafka consumer worker updating user preferences in PostgreSQL."""

from __future__ import annotations

import json
import logging
import signal
import time
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from pydantic import ValidationError

from services.profile_update_service.src.cache import CacheInvalidator
from services.profile_update_service.src.config import ProfileUpdateSettings, get_settings
from services.profile_update_service.src.db import (
    DatabaseUpdateError,
    ProfileRepository,
    UpdateStatus,
)
from shared.schemas.events import UserInteractionEvent
from shared.utilities.logging import configure_logging

logger = logging.getLogger(__name__)


def parse_interaction_payload(raw_value: bytes | str | None) -> UserInteractionEvent | None:
    """Decode and validate a raw Kafka message payload without raising on bad input."""
    if raw_value is None:
        logger.warning("Received empty Kafka message payload; skipping")
        return None

    try:
        decoded = raw_value.decode("utf-8") if isinstance(raw_value, (bytes, bytearray)) else raw_value
        data = json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
        logger.error(
            "Malformed JSON in Kafka message; skipping poison-pill message",
            extra={"error": str(exc)},
        )
        return None

    if not isinstance(data, dict):
        logger.error(
            "Kafka message JSON payload is not an object; skipping",
            extra={"payload_type": type(data).__name__},
        )
        return None

    try:
        return UserInteractionEvent.model_validate(data)
    except ValidationError as exc:
        logger.error(
            "Kafka message failed schema validation; skipping",
            extra={"errors": exc.errors(include_url=False)},
        )
        return None


class ProfileUpdateWorker:
    """Continuously polls Kafka, updates PostgreSQL atomically, and commits offsets safely."""

    def __init__(
        self,
        settings: ProfileUpdateSettings,
        repository: ProfileRepository,
        cache_invalidator: CacheInvalidator,
        consumer_client: Any | None = None,
    ) -> None:
        self._settings = settings
        self._repository = repository
        self._cache = cache_invalidator
        self._consumer = consumer_client
        self._running = False

    def _build_consumer(self) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": self._settings.kafka_bootstrap_servers,
                "group.id": self._settings.kafka_group_id,
                "auto.offset.reset": self._settings.kafka_auto_offset_reset,
                "enable.auto.commit": False,
                "session.timeout.ms": 30000,
                "max.poll.interval.ms": 300000,
            }
        )

    def stop(self) -> None:
        """Signal the polling loop to terminate gracefully."""
        logger.info("Shutdown signal received; stopping Profile Update Worker")
        self._running = False

    def process_message(self, raw_value: bytes | str | None) -> tuple[bool, UpdateStatus | None]:
        """Process a single Kafka message payload.

        Returns (should_commit_offset, update_status).
        - Malformed JSON / invalid schema -> (True, None) so poison pills do not stall the group.
        - Updated / duplicate / missing entity -> (True, status).
        - Exhausted DB outage -> (False, None) so the event will be retried safely.
        """
        event = parse_interaction_payload(raw_value)
        if event is None:
            return True, None

        try:
            result = self._repository.apply_interaction(
                user_id=event.user_id,
                item_id=event.item_id,
                event_id=event.event_id,
            )
        except DatabaseUpdateError as exc:
            logger.error(
                "Keeping Kafka offset uncommitted for retry after DB failure",
                extra={
                    "event_id": event.event_id,
                    "user_id": event.user_id,
                    "item_id": event.item_id,
                    "error": str(exc),
                },
            )
            return False, None

        if result.status == UpdateStatus.UPDATED:
            # Best-effort cache invalidation keeps Recommendation API fresh immediately.
            self._cache.invalidate_user_preferences(event.user_id)

        return True, result.status

    def _commit_offset(self, msg: Any) -> None:
        """Synchronously commit the processed Kafka message offset."""
        try:
            self._consumer.commit(message=msg, asynchronous=False)
        except KafkaException as exc:
            logger.error(
                "Failed to commit Kafka offset",
                extra={
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "error": str(exc),
                },
            )

    def _seek_for_retry(self, msg: Any) -> None:
        """Rewind the partition offset so the failed message is retried next poll."""
        try:
            tp = TopicPartition(msg.topic(), msg.partition(), msg.offset())
            self._consumer.seek(tp)
        except KafkaException as exc:
            logger.error(
                "Failed to seek Kafka partition for retry",
                extra={
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "error": str(exc),
                },
            )

    def run(self) -> None:
        """Start consuming messages until a termination signal is received."""
        if self._consumer is None:
            self._consumer = self._build_consumer()

        self._running = True
        self._consumer.subscribe([self._settings.kafka_topic])
        logger.info(
            "Profile Update Worker started",
            extra={
                "topic": self._settings.kafka_topic,
                "group_id": self._settings.kafka_group_id,
                "bootstrap_servers": self._settings.kafka_bootstrap_servers,
            },
        )

        try:
            while self._running:
                try:
                    msg = self._consumer.poll(timeout=self._settings.worker_poll_timeout_sec)
                except KafkaException as exc:
                    logger.error("Kafka poll error; retrying shortly", extra={"error": str(exc)})
                    time.sleep(self._settings.worker_retry_sleep_sec)
                    continue

                if msg is None:
                    continue

                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    logger.error(
                        "Kafka consumer error",
                        extra={"topic": msg.topic(), "partition": msg.partition(), "error": str(err)},
                    )
                    if err.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        time.sleep(self._settings.worker_retry_sleep_sec)
                    continue

                should_commit, _ = self.process_message(msg.value())
                if should_commit:
                    self._commit_offset(msg)
                else:
                    self._seek_for_retry(msg)
                    time.sleep(self._settings.worker_retry_sleep_sec)
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        """Close Kafka consumer, database pool, and Redis client gracefully."""
        if self._consumer is not None:
            try:
                self._consumer.close()
                logger.info("Kafka consumer closed cleanly")
            except Exception as exc:
                logger.warning("Error closing Kafka consumer", extra={"error": str(exc)})
            self._consumer = None
        self._repository.close()
        self._cache.close()


def main() -> None:
    """Entrypoint for running the Profile Update Service worker."""
    settings = get_settings()
    configure_logging(service_name=settings.service_name, level=settings.log_level)

    repository = ProfileRepository(settings=settings)
    cache_invalidator = CacheInvalidator(settings=settings)
    worker = ProfileUpdateWorker(
        settings=settings,
        repository=repository,
        cache_invalidator=cache_invalidator,
    )

    def _handle_signal(signum: int, _frame: Any) -> None:
        logger.info("Termination signal caught", extra={"signal": signum})
        worker.stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    worker.run()


if __name__ == "__main__":
    main()
