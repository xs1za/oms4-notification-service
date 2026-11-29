import argparse
import json
import logging
import threading
import time

from confluent_kafka import Producer
from prometheus_client import CollectorRegistry, Counter, Histogram, start_http_server

from app.logging_config import configure_logging
from app.problem_event_store import ProblemEventStoreUnavailable, problem_event_store
from app.problem_events import outbox_backoff_seconds
from app.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

REGISTRY = CollectorRegistry()
audit_published_total = Counter(
    "audit_outbox_published_total",
    "Audit outbox rows published to Kafka.",
    ["service"],
    registry=REGISTRY,
)
audit_publish_failed_total = Counter(
    "audit_outbox_publish_failed_total",
    "Audit outbox publication attempts that failed.",
    ["service"],
    registry=REGISTRY,
)
audit_dead_total = Counter(
    "audit_outbox_dead_total",
    "Audit outbox rows marked dead.",
    ["service"],
    registry=REGISTRY,
)
audit_publish_duration = Histogram(
    "audit_outbox_publish_duration_seconds",
    "Duration of an audit outbox publication batch.",
    ["service"],
    registry=REGISTRY,
)


class AuditPublishError(Exception):
    pass


def create_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 20,
            "message.timeout.ms": 10000,
        }
    )


def publish_batch(producer: Producer, rows: list[dict]) -> None:
    errors: list[str] = []

    def delivery_report(error, message) -> None:
        if error is not None:
            errors.append(str(error))

    for row in rows:
        payload = row["payload"]
        producer.produce(
            topic=row["topic"],
            key=(row["message_key"] or "").encode("utf-8"),
            value=json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
            headers=[("schema_version", str(payload.get("schema_version", 1)).encode("ascii"))],
            on_delivery=delivery_report,
        )
    remaining = producer.flush(10)
    if remaining:
        errors.append(f"{remaining} audit messages were not delivered")
    if errors:
        raise AuditPublishError(errors[0])


def run_once(publish_batch_callback) -> tuple[int, int, int]:
    started = time.perf_counter()
    published, failed, dead = problem_event_store.publish_audit_outbox_batch(
        settings.audit_outbox_batch_size,
        publish_batch_callback,
        backoff=outbox_backoff_seconds,
        max_attempts=settings.audit_outbox_max_attempts,
        backoff_max_seconds=settings.audit_outbox_backoff_max_seconds,
    )
    audit_publish_duration.labels(service=settings.service_name).observe(time.perf_counter() - started)
    if published:
        audit_published_total.labels(service=settings.service_name).inc(published)
    if failed:
        audit_publish_failed_total.labels(service=settings.service_name).inc(failed)
    if dead:
        audit_dead_total.labels(service=settings.service_name).inc(dead)
    return published, failed, dead


def run_forever(stop_event: threading.Event | None = None) -> None:
    stop_event = stop_event or threading.Event()
    producer: Producer | None = None
    while not stop_event.is_set():
        try:
            producer = producer or create_producer()
            published, failed, _dead = run_once(lambda rows: publish_batch(producer, rows))
            if published == 0 and failed == 0:
                time.sleep(1)
        except (ProblemEventStoreUnavailable, OSError):
            logger.exception("Audit relay store connection failed; retrying")
            time.sleep(5)
        except Exception:  # noqa: BLE001 - relay must not exit on a single bad batch.
            logger.exception("Audit relay batch failed; retrying")
            producer = None
            time.sleep(5)


def replay(audit_id: str) -> bool:
    return problem_event_store.replay_audit_outbox(audit_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Publish OMS audit outbox rows to Kafka.")
    parser.add_argument("--replay", action="store_true", help="Reset one dead audit row for publication.")
    parser.add_argument("--audit-id", help="audit_id to reset together with --replay.")
    args = parser.parse_args()
    if args.replay:
        if not args.audit_id:
            parser.error("--audit-id is required with --replay")
        if replay(args.audit_id):
            print(f"Audit row {args.audit_id} scheduled for replay")
            return
        raise SystemExit(f"Audit row {args.audit_id} was not found")
    start_http_server(settings.problem_event_metrics_port, registry=REGISTRY)
    run_forever()


if __name__ == "__main__":
    main()
