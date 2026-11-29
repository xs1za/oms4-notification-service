import logging
import threading
import time

import psycopg
from prometheus_client import CollectorRegistry, Counter

from app.logging_config import configure_logging
from app.problem_event_store import ProblemEventStoreUnavailable, problem_event_store
from app.problem_events import RETRY_INTERVALS
from app.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

REAPER_LOCK_NAME = "problem-event-reaper"

REGISTRY = CollectorRegistry()
reaper_recovered_total = Counter(
    "problem_event_reaper_recovered_total",
    "Problem events recovered by the reaper.",
    ["service", "result"],
    registry=REGISTRY,
)
worker_lost_total = Counter(
    "problem_event_worker_lost_total",
    "Problem events whose worker lease was lost.",
    ["service"],
    registry=REGISTRY,
)


def acquire_lock() -> psycopg.Connection | None:
    connection = psycopg.connect(settings.database_url, autocommit=True, connect_timeout=5)
    row = connection.execute(
        "SELECT pg_try_advisory_lock(hashtext(%s)) AS acquired",
        (REAPER_LOCK_NAME,),
    ).fetchone()
    if row is None or not row[0]:
        connection.close()
        return None
    return connection


def run_once() -> list[dict]:
    recovered = problem_event_store.reap_expired_leases(RETRY_INTERVALS)
    for item in recovered:
        reaper_recovered_total.labels(
            service=settings.service_name,
            result=item["result"],
        ).inc()
        worker_lost_total.labels(service=settings.service_name).inc()
        logger.warning(
            "Recovered problem event with expired lease",
            extra={
                "service": settings.service_name,
                "problem_event_id": item["problem_event_id"],
                "attempt_count": item["attempt_count"],
                "processing_generation": item["generation"],
                "result": "worker_lost",
                "to_status": item["result"],
            },
        )
    return recovered


def run_forever(stop_event: threading.Event | None = None) -> None:
    stop_event = stop_event or threading.Event()
    while not stop_event.is_set():
        lock_connection = None
        try:
            lock_connection = acquire_lock()
            if lock_connection is None:
                stop_event.wait(settings.problem_events_reaper_interval_seconds)
                continue
            logger.info("Problem event reaper acquired advisory lock")
            while not stop_event.is_set():
                try:
                    run_once()
                except ProblemEventStoreUnavailable:
                    logger.exception("Reaper could not reach PostgreSQL")
                stop_event.wait(settings.problem_events_reaper_interval_seconds)
        except psycopg.OperationalError:
            logger.exception("Reaper advisory lock connection failed")
            stop_event.wait(5)
        finally:
            if lock_connection is not None:
                lock_connection.close()


def start(stop_event: threading.Event | None = None) -> threading.Thread:
    thread = threading.Thread(target=run_forever, args=(stop_event,), daemon=True, name="problem-event-reaper")
    thread.start()
    return thread
