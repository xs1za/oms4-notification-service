import json
import logging
import os
import socket
import threading
import time
from datetime import datetime, timezone

import pika
from prometheus_client import CollectorRegistry, Counter, Histogram, start_http_server

from app.logging_config import configure_logging
from app.main import process_shift_status_changed_event
from app.problem_event_store import ProblemEventStoreUnavailable, problem_event_store
from app.problem_events import (
    RETRY_INTERVALS,
    EventProcessingError,
    classify_processing_outcome,
    create_connection,
    declare_problem_events_topology,
)
from app import problem_event_reaper
from app.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

WORKER_ID = os.environ.get("HOSTNAME") or socket.gethostname()

REGISTRY = CollectorRegistry()
worker_processed_total = Counter(
    "problem_event_worker_processed_total",
    "Problem event worker outcomes.",
    ["service", "result"],
    registry=REGISTRY,
)
worker_duration = Histogram(
    "problem_event_worker_duration_seconds",
    "Duration of processing one problem event message.",
    ["service"],
    registry=REGISTRY,
)
worker_lease_lost_total = Counter(
    "problem_event_worker_lease_lost_total",
    "Problem event worker results discarded because the lease was lost.",
    ["service"],
    registry=REGISTRY,
)
worker_duplicate_total = Counter(
    "problem_event_worker_duplicate_total",
    "Problem event messages ignored because another worker owns the lease.",
    ["service"],
    registry=REGISTRY,
)
worker_invalid_message_total = Counter(
    "problem_event_worker_invalid_message_total",
    "Problem event messages with an invalid body.",
    ["service"],
    registry=REGISTRY,
)
worker_invalid_generation_total = Counter(
    "problem_event_worker_invalid_generation_total",
    "Problem event messages whose generation is newer than the database value.",
    ["service"],
    registry=REGISTRY,
)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def parse_message(body: bytes) -> tuple[str, int]:
    payload = json.loads(body.decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("message body must be an object")
    problem_event_id = str(payload["problem_event_id"])
    generation = int(payload["processing_generation"])
    if generation < 0:
        raise ValueError("processing_generation must be non-negative")
    return problem_event_id, generation


class Heartbeat(threading.Thread):
    def __init__(self, problem_event_id: str, generation: int) -> None:
        super().__init__(daemon=True, name="problem-event-heartbeat")
        self.problem_event_id = problem_event_id
        self.generation = generation
        self.stop_event = threading.Event()
        self.lost = threading.Event()

    def run(self) -> None:
        while not self.stop_event.wait(settings.problem_events_lease_heartbeat_seconds):
            try:
                if not problem_event_store.heartbeat_problem_event(
                    self.problem_event_id,
                    self.generation,
                    WORKER_ID,
                ):
                    self.lost.set()
                    return
            except ProblemEventStoreUnavailable:
                logger.warning("Heartbeat could not reach PostgreSQL")

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=5)


def _plan_for_exception(exc: Exception, attempt_count: int, max_attempts: int) -> dict:
    if isinstance(exc, EventProcessingError):
        error_type = exc.error_type
        result = exc.error_code
    else:
        error_type = "technical"
        result = "worker_error"
    plan = classify_processing_outcome(error_type, attempt_count, max_attempts)
    plan["result"] = result
    return plan


def process_message(channel: pika.channel.Channel, method, _properties: pika.BasicProperties, body: bytes) -> None:
    started = time.perf_counter()
    try:
        problem_event_id, generation = parse_message(body)
    except Exception:
        worker_invalid_message_total.labels(service=settings.service_name).inc()
        logger.warning(
            "Problem event worker received an invalid message",
            extra={"service": settings.service_name, "result": "invalid_message"},
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        return

    try:
        claim = problem_event_store.claim_problem_event(problem_event_id, generation, WORKER_ID)
    except ProblemEventStoreUnavailable:
        raise

    decision = claim["decision"]
    if decision != "claimed":
        if decision == "duplicate":
            worker_duplicate_total.labels(service=settings.service_name).inc()
        elif decision == "invalid_generation":
            worker_invalid_generation_total.labels(service=settings.service_name).inc()
        logger.info(
            "Problem event message skipped",
            extra={
                "service": settings.service_name,
                "problem_event_id": problem_event_id,
                "processing_generation": generation,
                "worker_id": WORKER_ID,
                "result": decision,
                "to_status": claim.get("status"),
            },
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        return

    attempt_count = claim["attempt_count"]
    max_attempts = claim["max_attempts"]
    heartbeat = Heartbeat(problem_event_id, generation)
    heartbeat.start()
    result = "worker_error"
    plan: dict
    try:
        if problem_event_store.earlier_unresolved_shift_event(claim["event"]):
            plan = {
                "to_status": "pending",
                "result": "earlier_shift_event_unresolved",
                "attempt_count": attempt_count,
                "last_retry_interval": None,
                "retry_delay": None,
                "retry_routing_key": None,
            }
        else:
            try:
                process_shift_status_changed_event(claim["payload"])
            except Exception as exc:  # noqa: BLE001 - every handler failure becomes a result.
                if not isinstance(exc, EventProcessingError):
                    logger.exception("Problem event handler failed")
                plan = _plan_for_exception(exc, attempt_count, max_attempts)
            else:
                plan = classify_processing_outcome(None, attempt_count, max_attempts)
        result = plan["result"]
    finally:
        heartbeat.stop()

    if heartbeat.lost.is_set():
        worker_lease_lost_total.labels(service=settings.service_name).inc()
        logger.error(
            "Problem event lease lost before finalization",
            extra={
                "service": settings.service_name,
                "problem_event_id": problem_event_id,
                "processing_generation": generation,
                "worker_id": WORKER_ID,
                "attempt_count": attempt_count,
                "result": "lease_lost",
            },
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)
        return

    next_retry_at = None
    if plan["retry_delay"] is not None:
        next_retry_at = _now() + plan["retry_delay"]
    retry_routing_key = plan["retry_routing_key"]
    new_generation = generation + 1 if retry_routing_key is not None else generation

    final = problem_event_store.finalize_problem_event(
        problem_event_id,
        generation,
        WORKER_ID,
        to_status=plan["to_status"],
        result=result,
        attempt_count=plan["attempt_count"],
        last_retry_interval=plan["last_retry_interval"],
        next_retry_at=next_retry_at,
        retry_routing_key=retry_routing_key,
        new_generation=new_generation,
        resolved=plan["to_status"] == "resolved",
    )
    duration = time.perf_counter() - started
    worker_duration.labels(service=settings.service_name).observe(duration)
    if final.get("fenced"):
        worker_lease_lost_total.labels(service=settings.service_name).inc()
        logger.error(
            "Problem event finalization was fenced",
            extra={
                "service": settings.service_name,
                "problem_event_id": problem_event_id,
                "processing_generation": generation,
                "worker_id": WORKER_ID,
                "attempt_count": plan["attempt_count"],
                "result": "lease_lost",
                "duration_ms": round(duration * 1000, 2),
            },
        )
    else:
        worker_processed_total.labels(service=settings.service_name, result=result).inc()
        logger.info(
            "Problem event message processed",
            extra={
                "service": settings.service_name,
                "problem_event_id": problem_event_id,
                "processing_generation": new_generation,
                "worker_id": WORKER_ID,
                "action_id": final.get("action_id"),
                "attempt_count": plan["attempt_count"],
                "result": result,
                "queue": getattr(method, "routing_key", claim.get("from_status")),
                "duration_ms": round(duration * 1000, 2),
            },
        )
    channel.basic_ack(delivery_tag=method.delivery_tag)


def run_forever() -> None:
    while True:
        try:
            with create_connection() as connection:
                channel = connection.channel()
                declare_problem_events_topology(channel)
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(
                    queue=settings.problem_events_reprocess_queue,
                    on_message_callback=process_message,
                )
                channel.basic_consume(
                    queue=settings.problem_events_manual_reprocess_queue,
                    on_message_callback=process_message,
                )
                logger.info(
                    "Problem event worker consuming queues",
                    extra={"service": settings.service_name, "worker_id": WORKER_ID},
                )
                channel.start_consuming()
        except (pika.exceptions.AMQPError, ProblemEventStoreUnavailable):
            logger.exception("Problem event worker connection failed; retrying")
            time.sleep(5)


def main() -> None:
    start_http_server(settings.problem_event_metrics_port, registry=REGISTRY)
    problem_event_reaper.start()
    run_forever()


if __name__ == "__main__":
    main()
