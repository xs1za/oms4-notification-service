import argparse
import logging
import threading
import time

import psycopg
from prometheus_client import CollectorRegistry, Counter, Histogram, start_http_server

from app.logging_config import configure_logging
from app.problem_event_store import problem_event_store
from app.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

RETENTION_LOCK_NAME = "problem-event-retention"

REGISTRY = CollectorRegistry()
cleanup_deleted_total = Counter(
    "problem_event_cleanup_deleted_total",
    "Rows deleted by problem event retention.",
    ["service", "entity"],
    registry=REGISTRY,
)
cleanup_duration = Histogram(
    "problem_event_cleanup_duration_seconds",
    "Duration of a problem event retention run.",
    ["service"],
    registry=REGISTRY,
)
cleanup_failed_total = Counter(
    "problem_event_cleanup_failed_total",
    "Problem event retention runs that failed.",
    ["service"],
    registry=REGISTRY,
)


class RetentionLockUnavailable(Exception):
    pass


def acquire_lock() -> psycopg.Connection:
    connection = psycopg.connect(settings.database_url, autocommit=True, connect_timeout=5)
    row = connection.execute(
        "SELECT pg_try_advisory_lock(hashtext(%s)) AS acquired",
        (RETENTION_LOCK_NAME,),
    ).fetchone()
    if row is None or not row[0]:
        connection.close()
        raise RetentionLockUnavailable("Problem event retention is already running")
    return connection


def _drain(entity: str, delete_batch, batch_size: int, pause: float = 0.1) -> int:
    deleted = 0
    while True:
        count = delete_batch(batch_size)
        if count:
            deleted += count
            cleanup_deleted_total.labels(service=settings.service_name, entity=entity).inc(count)
        if count < batch_size:
            return deleted
        time.sleep(pause)


def run_once(batch_size: int | None = None) -> dict[str, int]:
    batch_size = batch_size or settings.problem_event_cleanup_batch_size
    started = time.perf_counter()
    lock_connection = acquire_lock()
    counts: dict[str, int] = {}
    try:
        counts["problem_event_actions"] = _drain(
            "problem_event_actions",
            lambda limit: problem_event_store.delete_problem_event_actions(
                limit, settings.problem_event_actions_retention_days
            ),
            batch_size,
        )
        counts["problem_events"] = _drain(
            "problem_events",
            lambda limit: problem_event_store.delete_terminal_problem_events(
                limit, settings.problem_events_retention_days
            ),
            batch_size,
        )
        counts["problem_event_outbox_published"] = _drain(
            "problem_event_outbox_published",
            lambda limit: problem_event_store.delete_published_problem_event_outbox(
                limit, settings.problem_event_outbox_retention_days
            ),
            batch_size,
        )
        counts["problem_event_outbox_dead"] = _drain(
            "problem_event_outbox_dead",
            lambda limit: problem_event_store.delete_dead_problem_event_outbox(
                limit, settings.problem_event_outbox_dead_retention_days
            ),
            batch_size,
        )
        counts["audit_outbox_published"] = _drain(
            "audit_outbox_published",
            lambda limit: problem_event_store.delete_published_audit_outbox(
                limit, settings.audit_outbox_retention_days
            ),
            batch_size,
        )
        counts["audit_outbox_dead"] = _drain(
            "audit_outbox_dead",
            lambda limit: problem_event_store.delete_dead_audit_outbox(
                limit, settings.audit_outbox_dead_retention_days
            ),
            batch_size,
        )
    finally:
        lock_connection.close()
        cleanup_duration.labels(service=settings.service_name).observe(time.perf_counter() - started)
    logger.info(
        "Problem event retention finished",
        extra={"service": settings.service_name, "result": counts},
    )
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Delete expired problem event data.")
    parser.add_argument("--batch-size", type=int, default=None)
    args = parser.parse_args()
    start_http_server(settings.problem_event_metrics_port, registry=REGISTRY)
    try:
        counts = run_once(args.batch_size)
    except RetentionLockUnavailable:
        logger.warning("Problem event retention skipped because another run holds the lock")
        return
    except Exception:  # noqa: BLE001
        cleanup_failed_total.labels(service=settings.service_name).inc()
        raise
    print(counts)


if __name__ == "__main__":
    main()
