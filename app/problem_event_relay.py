import json
import logging
import threading
import time

import pika
from prometheus_client import CollectorRegistry, Counter, Histogram, start_http_server

from app.logging_config import configure_logging
from app.problem_event_store import ProblemEventStoreUnavailable, problem_event_store
from app.problem_events import create_connection, declare_problem_events_topology, outbox_backoff_seconds
from app.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

REGISTRY = CollectorRegistry()
outbox_published_total = Counter(
    "problem_event_outbox_published_total",
    "Problem event outbox rows published to RabbitMQ.",
    ["service", "routing_key"],
    registry=REGISTRY,
)
outbox_publish_failed_total = Counter(
    "problem_event_outbox_publish_failed_total",
    "Problem event outbox publication attempts that failed.",
    ["service"],
    registry=REGISTRY,
)
outbox_dead_total = Counter(
    "problem_event_outbox_dead_total",
    "Problem event outbox rows marked dead.",
    ["service"],
    registry=REGISTRY,
)
outbox_publish_duration = Histogram(
    "problem_event_outbox_publish_duration_seconds",
    "Duration of a problem event outbox publication batch.",
    ["service"],
    registry=REGISTRY,
)


class OutboxPublishError(Exception):
    pass


def exchange_for_routing_key(routing_key: str) -> str:
    if routing_key.startswith("problem-events.retry."):
        return settings.problem_events_retry_exchange
    return settings.problem_events_reprocess_exchange


def publish_batch(channel: pika.channel.Channel, rows: list[dict]) -> None:
    for row in rows:
        body = json.dumps(row["body"], separators=(",", ":")).encode("utf-8")
        properties = pika.BasicProperties(
            content_type="application/json",
            delivery_mode=2,
            message_id=str(row["id"]),
        )
        channel.basic_publish(
            exchange=exchange_for_routing_key(row["routing_key"]),
            routing_key=row["routing_key"],
            body=body,
            properties=properties,
            mandatory=True,
        )


def run_once(publish_batch_callback) -> tuple[int, int, int]:
    started = time.perf_counter()
    published, failed, dead = problem_event_store.publish_problem_event_outbox_batch(
        settings.problem_events_outbox_batch_size,
        publish_batch_callback,
        backoff=outbox_backoff_seconds,
        max_attempts=settings.problem_events_outbox_max_attempts,
        backoff_max_seconds=settings.problem_events_outbox_backoff_max_seconds,
    )
    outbox_publish_duration.labels(service=settings.service_name).observe(time.perf_counter() - started)
    if failed:
        outbox_publish_failed_total.labels(service=settings.service_name).inc(failed)
    if dead:
        outbox_dead_total.labels(service=settings.service_name).inc(dead)
    return published, failed, dead


def run_forever(stop_event: threading.Event | None = None) -> None:
    stop_event = stop_event or threading.Event()
    while not stop_event.is_set():
        try:
            with create_connection() as connection:
                channel = connection.channel()
                declare_problem_events_topology(channel)
                channel.confirm_delivery()
                logger.info("Problem event relay connected to RabbitMQ")

                def publisher(rows: list[dict]) -> None:
                    publish_batch(channel, rows)
                    for row in rows:
                        outbox_published_total.labels(
                            service=settings.service_name,
                            routing_key=row["routing_key"],
                        ).inc()

                while not stop_event.is_set():
                    published, failed, _dead = run_once(publisher)
                    if failed:
                        # A failed batch may mean the channel or connection is
                        # gone (for example after a heartbeat timeout). Leave the
                        # connection block so the next iteration reconnects and
                        # creates a fresh channel instead of retrying on a dead one.
                        logger.warning(
                            "Problem event outbox batch failed; reconnecting to RabbitMQ (failed=%s)",
                            failed,
                        )
                        time.sleep(1)
                        break
                    if published == 0 and failed == 0:
                        connection.process_data_events(time_limit=1)
        except (pika.exceptions.AMQPError, ProblemEventStoreUnavailable, OSError) as exc:
            logger.exception("Problem event relay connection failed; retrying")
            if isinstance(exc, pika.exceptions.AMQPError):
                # A broker outage is a publication failure for the pending rows:
                # attempts and backoff must advance even while the connection is
                # down, otherwise a queue outage never becomes a dead outbox row.
                try:
                    run_once(lambda _rows: (_ for _ in ()).throw(exc))
                except Exception:  # noqa: BLE001 - retry loop must continue.
                    logger.exception("Could not record problem event outbox connection failure")
            time.sleep(5)
        except Exception:  # noqa: BLE001 - relay must not exit on a single bad batch.
            logger.exception("Problem event relay batch failed")
            time.sleep(5)


def main() -> None:
    start_http_server(settings.problem_event_metrics_port, registry=REGISTRY)
    run_forever()


if __name__ == "__main__":
    main()
