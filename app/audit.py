import json
import logging
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from app.settings import settings

logger = logging.getLogger(__name__)

AUDIT_EVENT_TYPE_ACTION = "problem_event_action"
AUDIT_EVENT_TYPE_WORKER = "problem_event_worker_event"
AUDIT_EVENT_TYPE_NOTIFICATION_SETTINGS = "notification_settings.updated"
AUDIT_SCHEMA_VERSION = 1


def utc_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def build_audit_event(
    *,
    service: str,
    problem_event_id: str,
    correlation_id: str | None,
    trace_id: str,
    action_id: str | None,
    action: str | None,
    action_status: str,
    actor_id: str | None,
    actor_name: str | None,
    from_status: str | None,
    to_status: str | None,
    result: str | None,
    processing_generation: int,
    occurred_at: datetime,
    event_type: str = AUDIT_EVENT_TYPE_ACTION,
) -> dict[str, Any]:
    return {
        "audit_id": str(uuid4()),
        "schema_version": AUDIT_SCHEMA_VERSION,
        "event_type": event_type,
        "service": service,
        "problem_event_id": problem_event_id,
        "correlation_id": correlation_id,
        "trace_id": trace_id,
        "action_id": action_id,
        "action": action,
        "action_status": action_status,
        "actor_id": actor_id,
        "actor_name": actor_name,
        "from_status": from_status,
        "to_status": to_status,
        "result": result,
        "processing_generation": processing_generation,
        "occurred_at": utc_iso(occurred_at),
    }


def build_notification_settings_audit_event(
    *,
    service: str,
    actor_id: str,
    actor_name: str | None,
    trace_id: str | None,
    occurred_at: datetime,
    requested_keys: list[str],
    changed_keys: list[str],
    changes: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "audit_id": str(uuid4()),
        "schema_version": AUDIT_SCHEMA_VERSION,
        "event_type": AUDIT_EVENT_TYPE_NOTIFICATION_SETTINGS,
        "service": service,
        "problem_event_id": None,
        "correlation_id": None,
        "trace_id": trace_id or uuid4().hex,
        "action_id": None,
        "action": AUDIT_EVENT_TYPE_NOTIFICATION_SETTINGS,
        "action_status": "finished",
        "actor_id": actor_id,
        "actor_name": actor_name,
        "from_status": None,
        "to_status": None,
        "result": "applied",
        "processing_generation": 0,
        "occurred_at": utc_iso(occurred_at),
        "requested_keys": list(requested_keys),
        "changed_keys": list(changed_keys),
        "changes": [
            {
                "key": item["key"],
                "old_value": item.get("old_value"),
                "new_value": item.get("new_value"),
                "old_source": item.get("old_source"),
                "new_source": item.get("new_source"),
            }
            for item in changes
        ],
    }


def record_audit_event(connection: psycopg.Connection, event: dict[str, Any]) -> dict[str, Any]:
    """Insert an audit event into audit_outbox inside the caller's transaction."""
    audit_id = event["audit_id"]
    problem_event_id = event.get("problem_event_id")
    occurred_at = datetime.fromisoformat(str(event["occurred_at"]).replace("Z", "+00:00"))
    connection.execute(
        """
        INSERT INTO audit_outbox (
            id, audit_id, service, event_type, topic, message_key, payload,
            created_at, available_at, published_at, attempts, last_error, dead
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, 0, NULL, false)
        """,
        (
            uuid4(),
            audit_id,
            event["service"],
            event["event_type"],
            settings.oms_audit_topic,
            problem_event_id,
            Jsonb(event),
            occurred_at,
            occurred_at,
        ),
    )
    # stdout copy is a local diagnostics aid only; Kafka through audit_outbox is
    # the guaranteed delivery path (OMS-ADMIN-0002).
    logger.info(json.dumps(event, ensure_ascii=False, sort_keys=True))
    return event
