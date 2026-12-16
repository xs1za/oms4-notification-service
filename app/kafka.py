import hashlib
import json
import logging
import threading
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer
from prometheus_client import Counter

from app.problem_events import (
    METRICS_REGISTRY,
    EventProcessingError,
    register_problem_event,
)
from app.settings import settings

logger = logging.getLogger(__name__)

kafka_consume_failed_total = Counter(
    "oms4_kafka_consume_failed_total",
    "Kafka consumer terminal failures.",
    ["topic", "reason"],
    registry=METRICS_REGISTRY,
)


def publish_event(topic: str, payload: dict[str, Any]) -> None:
    try:
        producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
        producer.produce(topic, json.dumps(payload, default=str).encode("utf-8"))
        producer.flush(2)
    except Exception:
        logger.exception("Failed to publish Kafka event to %s", topic)


def _record_kafka_failure(
    *,
    topic: str,
    metadata: dict[str, Any],
    reason: str,
    error_type: str,
    error_code: str,
    message: str,
) -> bool:
    partition = metadata.get("source_partition")
    offset = metadata.get("source_offset")
    digest = hashlib.sha256(f"{topic}:{partition}:{offset}".encode("utf-8")).hexdigest()[:24]
    event = {
        "event_id": f"kafka-{reason}-{digest}",
        "event_type": "oms4.kafka.consume_failed",
        "schema_version": 1,
        "producer": "OMS4",
    }
    try:
        register_problem_event(
            event,
            EventProcessingError(error_type, error_code, message),
            settings.service_name,
            metadata,
        )
        return True
    except Exception:  # noqa: BLE001 - offset must stay uncommitted if error persistence failed.
        logger.exception(
            "Kafka consumer failure could not be recorded as a problem event",
            extra={"topic": topic, "reason": reason},
        )
        return False


def consume_events(
    topic: str,
    group_id: str,
    handler: Callable[..., Any],
    *,
    stop_event: threading.Event | None = None,
    auto_offset_reset: str = "earliest",
) -> None:
    """Consume a Kafka topic and commit offsets only after the handler succeeds.

    Handler exceptions are retried a bounded number of times without committing
    the offset. A terminal failure is recorded as a problem event before the
    offset is committed; if recording fails the offset stays uncommitted.
    """
    stop = stop_event or threading.Event()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    logger.info("Started Kafka consumer for %s", topic)
    try:
        while not stop.is_set():
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka consumer error: %s", message.error())
                continue
            if stop.is_set():
                break
            metadata = {
                "source_topic": message.topic(),
                "source_partition": message.partition(),
                "source_offset": message.offset(),
                "kafka_key": message.key().decode("utf-8") if message.key() else None,
            }
            try:
                payload = json.loads(message.value().decode("utf-8"))
            except Exception:
                logger.exception("Rejected malformed Kafka event from %s", topic)
                kafka_consume_failed_total.labels(topic=topic, reason="malformed").inc()
                recorded = _record_kafka_failure(
                    topic=topic,
                    metadata=metadata,
                    reason="malformed",
                    error_type="contract",
                    error_code="malformed_event",
                    message="Kafka message is not valid JSON",
                )
                if not recorded:
                    logger.error(
                        "Malformed Kafka event was not recorded; offset is left uncommitted",
                        extra={
                            "topic": topic,
                            "partition": metadata["source_partition"],
                            "offset": metadata["source_offset"],
                        },
                    )
                    break
                consumer.commit(message=message, asynchronous=False)
                continue

            max_attempts = max(1, settings.kafka_handler_max_attempts)
            handled = False
            for attempt in range(1, max_attempts + 1):
                try:
                    handler(payload, metadata)
                    handled = True
                    break
                except Exception:
                    logger.exception(
                        "Kafka event handling failed",
                        extra={
                            "topic": topic,
                            "partition": metadata["source_partition"],
                            "offset": metadata["source_offset"],
                            "attempt": attempt,
                        },
                    )
                    if stop.is_set():
                        break
                    if attempt < max_attempts:
                        stop.wait(min(0.5 * attempt, 2.0))
            if not handled:
                if stop.is_set():
                    logger.info(
                        "Kafka event left uncommitted while consumer is stopping",
                        extra={
                            "topic": topic,
                            "partition": metadata["source_partition"],
                            "offset": metadata["source_offset"],
                        },
                    )
                    break
                kafka_consume_failed_total.labels(topic=topic, reason="handler_failed").inc()
                recorded = _record_kafka_failure(
                    topic=topic,
                    metadata=metadata,
                    reason="handler-failed",
                    error_type="technical",
                    error_code="kafka_handler_failed",
                    message="Kafka event handler failed after bounded retries",
                )
                if not recorded:
                    logger.error(
                        "Kafka event was not handled; offset is left uncommitted",
                        extra={
                            "topic": topic,
                            "partition": metadata["source_partition"],
                            "offset": metadata["source_offset"],
                        },
                    )
                    break
                consumer.commit(message=message, asynchronous=False)
                continue
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
