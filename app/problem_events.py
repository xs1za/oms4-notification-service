import json
import logging
import random
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import pika
from prometheus_client import CollectorRegistry, Counter, Gauge

from app.problem_event_store import (
    ACTION_STATUS,
    PROBLEM_EVENT_STATUSES,
    ProblemEventNotFound,
    manual_action_stalled,
    problem_event_store,
    processing_lease_active,
)
from app.settings import settings

logger = logging.getLogger(__name__)

RETRY_INTERVALS = [
    ("5m", timedelta(minutes=5), settings.problem_events_retry_5m_queue),
    ("15m", timedelta(minutes=15), settings.problem_events_retry_15m_queue),
    ("1h", timedelta(hours=1), settings.problem_events_retry_1h_queue),
]
MANUAL_ACTIONS = ("reprocess", "ignore", "manual_review", "dlq")
COMMENT_MAX_LENGTH = 1000
TERMINAL_STATUSES = {"resolved", "ignored", "dlq"}
TRACEPARENT_PATTERN = re.compile(r"^[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")

ALLOWED_ACTIONS = {
    "pending": {"reprocess", "ignore", "manual_review", "dlq"},
    "retry_scheduled": {"ignore", "manual_review", "dlq"},
    "manual_review": {"reprocess", "ignore", "dlq"},
    "dlq": {"ignore", "manual_review"},
    "ignored": {"manual_review", "dlq"},
    "retrying": {"reprocess", "ignore", "dlq"},
    "resolved": set(),
}
REJECTION_CODES = {
    "reprocess": "problem_event_not_reprocessable",
    "ignore": "problem_event_not_ignorable",
    "manual_review": "problem_event_not_reviewable",
    "dlq": "problem_event_not_dlqable",
}
REJECTION_MESSAGES = {
    "reprocess": "Problem event cannot be reprocessed from status {status}",
    "ignore": "Problem event cannot be ignored from status {status}",
    "manual_review": "Problem event cannot be moved to manual review from status {status}",
    "dlq": "Problem event cannot be moved to DLQ from status {status}",
}

METRICS_REGISTRY = CollectorRegistry()
problem_events_total = Gauge(
    "problem_events_total",
    "Number of problem events by status.",
    ["service", "status"],
    registry=METRICS_REGISTRY,
)
problem_event_actions_total = Counter(
    "problem_event_actions_total",
    "Accepted manual problem event actions.",
    ["service", "action", "result"],
    registry=METRICS_REGISTRY,
)
problem_event_action_rejected_total = Counter(
    "problem_event_action_rejected_total",
    "Rejected manual problem event actions.",
    ["service", "action", "code"],
    registry=METRICS_REGISTRY,
)
problem_event_outbox_pending = Gauge(
    "problem_event_outbox_pending",
    "Unpublished problem event outbox rows.",
    ["service"],
    registry=METRICS_REGISTRY,
)
audit_outbox_pending = Gauge(
    "audit_outbox_pending",
    "Unpublished audit outbox rows.",
    ["service"],
    registry=METRICS_REGISTRY,
)

class EventProcessingError(Exception):
    def __init__(self, error_type: str, error_code: str, message: str) -> None:
        super().__init__(message)
        self.error_type = error_type
        self.error_code = error_code
        self.message = message


class ActionRejected(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def validate_comment(comment: str | None) -> str:
    text = comment.strip() if isinstance(comment, str) else ""
    if not text:
        raise ActionRejected(422, "comment_required", "Comment is required")
    if len(text) > COMMENT_MAX_LENGTH:
        raise ActionRejected(422, "comment_too_long", "Comment must be at most 1000 characters")
    return text


def action_rejection_code(status: str, action: str) -> str | None:
    allowed = ALLOWED_ACTIONS.get(status, set())
    if action in allowed:
        return None
    return REJECTION_CODES[action]


def rejection_message(action: str, status: str) -> str:
    return REJECTION_MESSAGES[action].format(status=status)


def allowed_actions_for(problem_event: dict[str, Any], now: datetime | None = None) -> list[str]:
    """Return manual actions allowed for the current problem event state."""
    stalled = manual_action_stalled(problem_event, now)
    if (
        problem_event.get("manual_action_status") in {"queued", "processing"} and not stalled
    ) or processing_lease_active(problem_event, now):
        return []
    effective_status = "manual_review" if stalled else problem_event["status"]
    allowed = ALLOWED_ACTIONS.get(effective_status, set())
    return [action for action in MANUAL_ACTIONS if action in allowed]



def trace_id_from_traceparent(traceparent: str | None) -> str:
    candidate = (traceparent or "").strip().lower()
    if TRACEPARENT_PATTERN.match(candidate):
        version, trace_id, span_id, _flags = candidate.split("-")
        if version != "ff" and trace_id != "0" * 32 and span_id != "0" * 16:
            return trace_id
    return uuid4().hex


def _action_policy(action: str):
    def policy(row: dict[str, Any], now: datetime) -> bool:
        stalled = manual_action_stalled(row, now)
        if (row.get("manual_action_status") in {"queued", "processing"} and not stalled) or processing_lease_active(row, now):
            raise ActionRejected(409, "manual_action_in_progress", "Manual action is already in progress")
        effective_status = "manual_review" if stalled else row["status"]
        code = action_rejection_code(effective_status, action)
        if code is not None:
            raise ActionRejected(409, code, rejection_message(action, row["status"]))
        return stalled

    return policy


def outbox_backoff_seconds(
    attempts: int,
    max_seconds: int,
    *,
    random_value: float | None = None,
) -> float:
    """Return the next publication delay for an outbox row.

    ``attempts`` is the number of failed publications already recorded. The
    base delay is capped by ``max_seconds`` and then extended by up to 20%.
    """
    base = min(5.0 * (2 ** max(attempts, 0)), float(max_seconds))
    jitter = 1.0 + 0.2 * (random.random() if random_value is None else random_value)
    return round(base * jitter, 3)


def retry_plan(
    attempt_count: int,
    intervals: list[tuple[str, timedelta, str]] | None = None,
) -> tuple[str, timedelta, str] | None:
    intervals = intervals or RETRY_INTERVALS
    if attempt_count < 1 or attempt_count > len(intervals):
        return None
    return intervals[attempt_count - 1]


def classify_processing_outcome(
    error_type: str | None,
    attempt_count: int,
    max_attempts: int,
    *,
    intervals: list[tuple[str, timedelta, str]] | None = None,
) -> dict[str, Any]:
    """Map a handler outcome to the next problem event state.

    ``error_type=None`` means the handler succeeded. ``earlier_shift_event_unresolved``
    is handled by the caller because it does not increment attempts.
    """
    if error_type is None:
        return {
            "to_status": "resolved",
            "result": "resolved",
            "attempt_count": attempt_count,
            "last_retry_interval": None,
            "retry_delay": None,
            "retry_routing_key": None,
        }

    attempts = attempt_count + 1
    if error_type == "technical":
        plan = retry_plan(attempts, intervals)
        if plan is not None:
            label, delay, routing_key = plan
            return {
                "to_status": "retry_scheduled",
                "result": None,
                "attempt_count": attempts,
                "last_retry_interval": label,
                "retry_delay": delay,
                "retry_routing_key": routing_key,
            }
        return {
            "to_status": "manual_review",
            "result": None,
            "attempt_count": attempts,
            "last_retry_interval": None,
            "retry_delay": None,
            "retry_routing_key": None,
        }
    if error_type == "business":
        return {
            "to_status": "pending",
            "result": None,
            "attempt_count": attempts,
            "last_retry_interval": None,
            "retry_delay": None,
            "retry_routing_key": None,
        }
    return {
        "to_status": "dlq",
        "result": None,
        "attempt_count": attempts,
        "last_retry_interval": None,
        "retry_delay": None,
        "retry_routing_key": None,
    }


def perform_manual_action(
    problem_event_id: str,
    action: str,
    comment: str | None,
    *,
    actor_id: str,
    actor_name: str | None = None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    started = time.perf_counter()
    current = problem_event_store.get_summary(problem_event_id)
    if current is None:
        raise ProblemEventNotFound("Problem event not found")
    from_status = current["status"]
    request_trace_id = trace_id or trace_id_from_traceparent(None)
    try:
        clean_comment = validate_comment(comment)
        summary, action_id, correlation_id = problem_event_store.accept_manual_action(
            problem_event_id,
            action,
            actor_id=actor_id,
            actor_name=actor_name,
            comment=clean_comment,
            trace_id=request_trace_id,
            policy=_action_policy(action),
        )
    except ActionRejected as exc:
        problem_event_action_rejected_total.labels(
            service=settings.service_name,
            action=action,
            code=exc.code,
        ).inc()
        logger.info(
            "Rejected manual problem event action",
            extra={
                "problem_event_id": problem_event_id,
                "correlation_id": current["correlation_id"],
                "trace_id": request_trace_id,
                "action": action,
                "result": exc.code,
                "comment_length": len(comment.strip()) if isinstance(comment, str) else 0,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
            },
        )
        raise
    problem_event_actions_total.labels(
        service=settings.service_name,
        action=action,
        result=ACTION_STATUS[action],
    ).inc()
    logger.info(
        "Accepted manual problem event action",
        extra={
            "problem_event_id": problem_event_id,
            "correlation_id": correlation_id,
            "action_id": action_id,
            "trace_id": request_trace_id,
            "action": action,
            "from_status": from_status,
            "to_status": summary["status"],
            "result": summary["manual_action_result"],
            "comment_length": len(clean_comment),
            "processing_generation": summary["processing_generation"],
            "duration_ms": round((time.perf_counter() - started) * 1000, 2),
        },
    )
    return summary


def refresh_problem_event_metrics() -> None:
    service = settings.service_name
    try:
        counts = problem_event_store.status_counts()
        for status in PROBLEM_EVENT_STATUSES:
            problem_events_total.labels(service=service, status=status).set(counts.get(status, 0))
        problem_pending, audit_pending = problem_event_store.outbox_pending_counts()
        problem_event_outbox_pending.labels(service=service).set(problem_pending)
        audit_outbox_pending.labels(service=service).set(audit_pending)
    except Exception:  # noqa: BLE001 - metrics must not break scraping.
        logger.warning("Failed to refresh problem event metrics", exc_info=True)


def create_connection() -> pika.BlockingConnection:
    return pika.BlockingConnection(pika.URLParameters(settings.rabbitmq_url))


def declare_problem_events_topology(channel: pika.channel.Channel) -> None:
    channel.exchange_declare(exchange=settings.problem_events_retry_exchange, exchange_type="direct", durable=True)
    channel.exchange_declare(exchange=settings.problem_events_reprocess_exchange, exchange_type="direct", durable=True)
    channel.queue_declare(queue=settings.problem_events_reprocess_queue, durable=True)
    channel.queue_bind(
        queue=settings.problem_events_reprocess_queue,
        exchange=settings.problem_events_reprocess_exchange,
        routing_key="problem-events.reprocess",
    )
    channel.queue_declare(queue=settings.problem_events_manual_reprocess_queue, durable=True)
    channel.queue_bind(
        queue=settings.problem_events_manual_reprocess_queue,
        exchange=settings.problem_events_reprocess_exchange,
        routing_key="problem-events.reprocess.manual",
    )
    for interval, delay, queue_name in RETRY_INTERVALS:
        channel.queue_declare(
            queue=queue_name,
            durable=True,
            arguments={
                "x-message-ttl": int(delay.total_seconds() * 1000),
                "x-dead-letter-exchange": settings.problem_events_reprocess_exchange,
                "x-dead-letter-routing-key": "problem-events.reprocess",
            },
        )
        channel.queue_bind(queue=queue_name, exchange=settings.problem_events_retry_exchange, routing_key=queue_name)


def register_problem_event(
    event: dict[str, Any],
    error: EventProcessingError,
    consumer_service: str,
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    summary = problem_event_store.register_problem_event(
        event,
        error_type=error.error_type,
        error_code=error.error_code,
        error_message=error.message,
        consumer_service=consumer_service,
        metadata=metadata,
        retry_intervals=RETRY_INTERVALS,
    )
    logger.error(
        "Registered problem event",
        extra={
            "event_id": summary["event_id"],
            "problem_event_id": summary["id"],
            "error_code": summary["error_code"],
            "consumer_service": consumer_service,
            "to_status": summary["status"],
        },
    )
    return summary


def reprocess_problem_event(problem_event_id: str, handler) -> dict[str, Any]:
    """Deprecated synchronous helper kept for older operator scripts.

    The worker no longer uses this function; it performs claim, lease and
    fencing through ``problem_event_store``.
    """
    item = problem_event_store.get_problem_event(problem_event_id)
    if item is None:
        raise ProblemEventNotFound("Problem event not found")
    if item["status"] in TERMINAL_STATUSES:
        return item
    if problem_event_store.earlier_unresolved_shift_event(item):
        return problem_event_store.mark_earlier_shift_event_unresolved(problem_event_id)
    problem_event_store.mark_retrying(problem_event_id)
    try:
        handler(item["payload"])
    except EventProcessingError as exc:
        return register_problem_event(item["payload"], exc, item["consumer_service"])
    return problem_event_store.mark_resolved(problem_event_id)


def process_reprocess_message(body: bytes, handler) -> dict[str, Any]:
    """Deprecated synchronous message helper used by OMS-ADMIN-0001 tests."""
    problem_event_store.migrate()
    message = json.loads(body.decode("utf-8"))
    return reprocess_problem_event(message["problem_event_id"], handler)


def shift_event_processed(event_id: str) -> bool:
    return problem_event_store.shift_event_processed(event_id)


def mark_shift_event_processed(event_id: str, shift_id: str | None) -> None:
    problem_event_store.mark_shift_event_processed(event_id, shift_id)


def list_problem_events(**filters: Any) -> tuple[list[dict[str, Any]], str | None]:
    return problem_event_store.list_problem_events(**filters)


def get_problem_event(problem_event_id: str) -> dict[str, Any] | None:
    return problem_event_store.get_problem_event(problem_event_id)
