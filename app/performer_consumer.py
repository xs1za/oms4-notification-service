from __future__ import annotations

import logging
import threading
import time
from datetime import datetime
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.errors import UniqueViolation
from psycopg.types.json import Jsonb

from app.channel_storage import (
    channel_storage,
    encrypt_value,
    performer_channel_sync_total,
    sha256_hex,
    utcnow,
)
from app.kafka import consume_events
from app.notification_settings import get_notification_setting_int
from app.problem_events import EventProcessingError, register_problem_event
from app.settings import settings

logger = logging.getLogger(__name__)

PERFORMER_TOPIC = "people.performer.v1"


class PerformerEventError(Exception):
    pass


def _parse_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or value is None:
        raise PerformerEventError(f"{field} is required")
    try:
        parsed = int(str(value))
    except (TypeError, ValueError) as exc:
        raise PerformerEventError(f"{field} must be an integer") from exc
    return parsed


def _normalized_version(raw_version: Any) -> int | None:
    if raw_version is None or isinstance(raw_version, bool):
        return None
    try:
        return int(raw_version)
    except (TypeError, ValueError):
        return None


def _sanitized_event(event: Any) -> dict[str, Any]:
    if not isinstance(event, dict):
        return {}
    sanitized = dict(event)
    payload = sanitized.get("payload")
    if isinstance(payload, dict):
        clean_payload = dict(payload)
        if "email" in clean_payload:
            clean_payload["email"] = None
        sanitized["payload"] = clean_payload
    return sanitized


def _event_person_id(payload: dict[str, Any], aggregate_id: Any, event_type: str) -> int | None:
    if event_type == "people.merged":
        candidate = payload.get("duplicate_person_id", aggregate_id)
    else:
        candidate = payload.get("person_id", aggregate_id)
    if candidate is None:
        return None
    try:
        return _parse_int(candidate, "person_id")
    except PerformerEventError:
        return None


def _update_inbox(
    connection: psycopg.Connection,
    event_id: str,
    *,
    status: str,
    now: datetime,
    last_error: str | None = None,
) -> None:
    connection.execute(
        """
        UPDATE performer_event_inbox
        SET status = %s, processed_at = %s, last_error = %s
        WHERE event_id = %s
        """,
        (status, now, last_error, event_id),
    )


def _sync_email(
    connection: psycopg.Connection,
    *,
    person_id: int,
    payload: dict[str, Any],
    now: datetime,
) -> tuple[str, dict[str, Any] | None]:
    raw_email = payload.get("email")
    normalized = (
        raw_email.strip().lower()
        if isinstance(raw_email, str) and raw_email.strip()
        else None
    )
    if normalized is None:
        connection.execute(
            """
            UPDATE person_channel_bindings
            SET status = 'disabled', address_encrypted = NULL, address_hash = NULL,
                external_id = NULL, updated_at = %s
            WHERE person_id = %s AND channel_code = 'email' AND status = 'active'
            """,
            (now, person_id),
        )
        return "processed", None

    email_hash = sha256_hex(normalized)
    active = connection.execute(
        """
        SELECT * FROM person_channel_bindings
        WHERE person_id = %s AND channel_code = 'email' AND status = 'active'
        ORDER BY updated_at DESC
        LIMIT 1
        """,
        (person_id,),
    ).fetchone()
    if active is not None and active.get("address_hash") == email_hash:
        return "processed", None

    conflict = connection.execute(
        """
        SELECT 1 FROM person_channel_bindings
        WHERE channel_code = 'email' AND address_hash = %s
          AND status IN ('active', 'pending') AND person_id <> %s
        LIMIT 1
        """,
        (email_hash, person_id),
    ).fetchone()
    if conflict is not None:
        return "conflict", {
            "error_type": "business",
            "error_code": "email_address_conflict",
            "message": "Confirmed email is already bound to another person",
        }

    try:
        with connection.transaction():
            connection.execute(
                """
                UPDATE person_channel_bindings
                SET status = 'disabled', address_encrypted = NULL, address_hash = NULL,
                    external_id = NULL, updated_at = %s
                WHERE person_id = %s AND channel_code = 'email' AND status = 'active'
                """,
                (now, person_id),
            )
            connection.execute(
                """
                INSERT INTO person_channel_bindings (
                    id, person_id, channel_code, address_encrypted, address_hash,
                    external_id, status, verified_at, created_at, updated_at
                ) VALUES (%s, %s, 'email', %s, %s, NULL, 'active', %s, %s, %s)
                """,
                (
                    uuid4(),
                    person_id,
                    encrypt_value(normalized),
                    email_hash,
                    now,
                    now,
                    now,
                ),
            )
    except UniqueViolation:
        return "conflict", {
            "error_type": "business",
            "error_code": "email_address_conflict",
            "message": "Confirmed email is already bound to another person",
        }
    return "processed", None


def _merge_stats(
    connection: psycopg.Connection,
    *,
    duplicate_person_id: int,
    canonical_person_id: int,
    now: datetime,
) -> None:
    duplicate_stats = connection.execute(
        "SELECT * FROM person_channel_stats WHERE person_id = %s FOR UPDATE",
        (duplicate_person_id,),
    ).fetchall()
    canonical_stats = {
        str(row["channel_code"]): row
        for row in connection.execute(
            "SELECT * FROM person_channel_stats WHERE person_id = %s FOR UPDATE",
            (canonical_person_id,),
        ).fetchall()
    }
    merged_channels: set[str] = set()
    for duplicate_row in duplicate_stats:
        channel = str(duplicate_row["channel_code"])
        merged_channels.add(channel)
        target = canonical_stats.get(channel)
        if target is None:
            connection.execute(
                """
                INSERT INTO person_channel_stats (
                    person_id, channel_code, window_days, delivered_count,
                    responded_count, response_rate, median_response_seconds,
                    speed_score, score, calculated_at, last_backup_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s)
                """,
                (
                    canonical_person_id,
                    channel,
                    duplicate_row["window_days"],
                    duplicate_row["delivered_count"],
                    duplicate_row["responded_count"],
                    duplicate_row["response_rate"],
                    duplicate_row["median_response_seconds"],
                    duplicate_row["speed_score"],
                    duplicate_row["score"],
                    duplicate_row["last_backup_at"],
                ),
            )
            continue
        backup_candidates = [
            value
            for value in (target.get("last_backup_at"), duplicate_row.get("last_backup_at"))
            if value is not None
        ]
        merged_backup = max(backup_candidates) if backup_candidates else None
        connection.execute(
            """
            UPDATE person_channel_stats
            SET delivered_count = %s, responded_count = %s,
                calculated_at = NULL, last_backup_at = %s
            WHERE person_id = %s AND channel_code = %s
            """,
            (
                int(target["delivered_count"] or 0) + int(duplicate_row["delivered_count"] or 0),
                int(target["responded_count"] or 0) + int(duplicate_row["responded_count"] or 0),
                merged_backup,
                canonical_person_id,
                channel,
            ),
        )

    duplicate_attempt_channels = {
        str(row["channel_code"])
        for row in connection.execute(
            """
            SELECT DISTINCT a.channel_code
            FROM notification_attempts a
            JOIN offer_notifications n ON n.id = a.notification_id
            WHERE n.person_id = %s
            """,
            (duplicate_person_id,),
        ).fetchall()
    }
    for channel in duplicate_attempt_channels | merged_channels:
        if channel in canonical_stats and channel in merged_channels:
            continue
        connection.execute(
            """
            INSERT INTO person_channel_stats (
                person_id, channel_code, window_days, delivered_count, responded_count,
                response_rate, median_response_seconds, speed_score, score,
                calculated_at, last_backup_at
            ) VALUES (%s, %s, %s, 0, 0, 0, NULL, 0, 0, NULL, NULL)
            ON CONFLICT (person_id, channel_code)
            DO UPDATE SET calculated_at = NULL
            """,
            (
                canonical_person_id,
                channel,
                get_notification_setting_int("NOTIFICATION_STATS_WINDOW_DAYS"),
            ),
        )
    connection.execute(
        """
        UPDATE person_channel_stats
        SET calculated_at = NULL
        WHERE person_id = %s
        """,
        (canonical_person_id,),
    )


def _apply_merge(
    connection: psycopg.Connection,
    *,
    payload: dict[str, Any],
    now: datetime,
) -> str:
    duplicate_person_id = _parse_int(payload.get("duplicate_person_id"), "duplicate_person_id")
    canonical_person_id = _parse_int(payload.get("canonical_person_id"), "canonical_person_id")
    if duplicate_person_id == canonical_person_id:
        return "processed"

    for locked_person_id in sorted({duplicate_person_id, canonical_person_id}):
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (locked_person_id,))
    connection.execute(
        "UPDATE telegram_link_tokens SET person_id = %s WHERE person_id = %s",
        (canonical_person_id, duplicate_person_id),
    )
    duplicate_bindings = connection.execute(
        "SELECT * FROM person_channel_bindings WHERE person_id = %s FOR UPDATE",
        (duplicate_person_id,),
    ).fetchall()
    canonical_bindings = connection.execute(
        "SELECT * FROM person_channel_bindings WHERE person_id = %s FOR UPDATE",
        (canonical_person_id,),
    ).fetchall()
    canonical_channels = {
        str(row["channel_code"])
        for row in canonical_bindings
        if row["status"] in {"active", "pending", "blocked"}
    }
    for binding in duplicate_bindings:
        if str(binding["channel_code"]) in canonical_channels:
            connection.execute(
                """
                UPDATE person_channel_bindings
                SET status = 'disabled', address_encrypted = NULL, address_hash = NULL,
                    external_id = NULL, updated_at = %s
                WHERE id = %s
                """,
                (now, binding["id"]),
            )
        else:
            connection.execute(
                """
                UPDATE person_channel_bindings
                SET person_id = %s, updated_at = %s
                WHERE id = %s
                """,
                (canonical_person_id, now, binding["id"]),
            )

    canonical_preference = connection.execute(
        "SELECT * FROM person_channel_preferences WHERE person_id = %s FOR UPDATE",
        (canonical_person_id,),
    ).fetchone()
    duplicate_preference = connection.execute(
        "SELECT * FROM person_channel_preferences WHERE person_id = %s FOR UPDATE",
        (duplicate_person_id,),
    ).fetchone()
    if (
        duplicate_preference is not None
        and duplicate_preference.get("preferred_channel_code")
        and (
            canonical_preference is None
            or not canonical_preference.get("preferred_channel_code")
        )
    ):
        connection.execute(
            """
            INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (person_id) DO UPDATE
            SET preferred_channel_code = EXCLUDED.preferred_channel_code,
                updated_at = EXCLUDED.updated_at
            """,
            (canonical_person_id, duplicate_preference["preferred_channel_code"], now),
        )
    connection.execute(
        "DELETE FROM person_channel_preferences WHERE person_id = %s",
        (duplicate_person_id,),
    )

    _merge_stats(
        connection,
        duplicate_person_id=duplicate_person_id,
        canonical_person_id=canonical_person_id,
        now=now,
    )
    connection.execute(
        "UPDATE offer_notifications SET person_id = %s WHERE person_id = %s",
        (canonical_person_id, duplicate_person_id),
    )
    connection.execute(
        "DELETE FROM person_channel_bindings WHERE person_id = %s",
        (duplicate_person_id,),
    )
    connection.execute(
        "DELETE FROM person_channel_stats WHERE person_id = %s",
        (duplicate_person_id,),
    )
    return "processed"


def _register_problem_event(
    event: dict[str, Any],
    problem: dict[str, Any],
    metadata: dict[str, Any] | None,
) -> None:
    event_id = str(event.get("event_id") or uuid4())
    problem_event = {
        "event_id": event_id,
        "event_type": event.get("event_type"),
        "schema_version": event.get("schema_version"),
        "correlation_id": event.get("correlation_id"),
        "producer": event.get("producer") or "OMS2",
    }
    try:
        register_problem_event(
            problem_event,
            EventProcessingError(
                problem.get("error_type", "technical"),
                problem.get("error_code", "performer_event_processing_failed"),
                problem.get("message", "Performer event processing failed"),
            ),
            settings.service_name,
            metadata,
        )
    except Exception:  # noqa: BLE001 - problem event registration must not crash the consumer.
        logger.exception(
            "Failed to register problem event for performer event",
            extra={"event_id": event_id},
        )


def process_performer_event(
    event: dict[str, Any],
    metadata: dict[str, Any] | None = None,
    *,
    now: datetime | None = None,
) -> str:
    if not isinstance(event, dict):
        raise PerformerEventError("event must be an object")
    raw_event_id = event.get("event_id")
    if raw_event_id is None or not str(raw_event_id).strip():
        raise PerformerEventError("event_id is required")
    event_id = str(raw_event_id).strip()
    event_type = str(event.get("event_type") or "").strip()
    payload = event.get("payload")
    if not isinstance(payload, dict):
        payload = {}
    raw_version = event.get("aggregate_version")
    version = _normalized_version(raw_version)
    person_id = _event_person_id(payload, event.get("aggregate_id"), event_type)
    moment = now or utcnow()
    problem: dict[str, Any] | None = None
    result = "processed"

    with channel_storage.connection() as connection:
        with connection.transaction():
            inserted = connection.execute(
                """
                INSERT INTO performer_event_inbox (
                    event_id, person_id, version, event_type, payload, status,
                    attempts, received_at
                ) VALUES (%s, %s, %s, %s, %s, 'received', 0, %s)
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
                """,
                (
                    event_id,
                    person_id,
                    version,
                    event_type,
                    Jsonb(_sanitized_event(event)),
                    moment,
                ),
            ).fetchone()
            if inserted is None:
                return "duplicate"

            if person_id is not None and version is not None:
                version_row = connection.execute(
                    """
                    SELECT max(version) AS max_version
                    FROM performer_event_inbox
                    WHERE person_id = %s AND event_id <> %s
                      AND status IN ('processed', 'ignored')
                    """,
                    (person_id, event_id),
                ).fetchone()
                max_version = version_row["max_version"] if version_row else None
                if max_version is not None and version < int(max_version):
                    _update_inbox(connection, event_id, status="ignored", now=moment)
                    result = "ignored"
                    version = None  # skip apply below
            if version is not None or (person_id is None) or (raw_version is None):
                if event_type == "people.merged":
                    result = _apply_merge(connection, payload=payload, now=moment)
                    _update_inbox(connection, event_id, status=result, now=moment)
                elif "email" in payload or event_type.startswith("people.performer_profile"):
                    if person_id is None:
                        raise PerformerEventError("person_id is required")
                    result, problem = _sync_email(
                        connection,
                        person_id=person_id,
                        payload=payload,
                        now=moment,
                    )
                    _update_inbox(
                        connection,
                        event_id,
                        status=result,
                        now=moment,
                        last_error=problem.get("error_code") if problem else None,
                    )
                else:
                    result = "ignored"
                    _update_inbox(connection, event_id, status="ignored", now=moment)
            elif result != "ignored":
                result = "ignored"
                _update_inbox(connection, event_id, status="ignored", now=moment)

    if problem is not None:
        _register_problem_event(event, problem, metadata)
    performer_channel_sync_total.labels(result=result).inc()
    logger.info(
        "Processed performer event",
        extra={"event_id": event_id, "event_type": event_type, "result": result},
    )
    return result


def _record_failed_event(
    event: dict[str, Any],
    exc: Exception,
    metadata: dict[str, Any] | None,
) -> None:
    event_id = str(event.get("event_id") or uuid4()) if isinstance(event, dict) else str(uuid4())
    event_type = str(event.get("event_type") or "") if isinstance(event, dict) else ""
    raw_payload = event.get("payload") if isinstance(event, dict) else {}
    payload = raw_payload if isinstance(raw_payload, dict) else {}
    person_id = (
        _event_person_id(payload, event.get("aggregate_id"), event_type)
        if isinstance(event, dict)
        else None
    )
    version = _normalized_version(event.get("aggregate_version")) if isinstance(event, dict) else None
    moment = utcnow()
    safe_error = f"{type(exc).__name__}: {exc}"[:500]
    try:
        with channel_storage.connection() as connection:
            with connection.transaction():
                connection.execute(
                    """
                    INSERT INTO performer_event_inbox (
                        event_id, person_id, version, event_type, payload, status,
                        attempts, last_error, received_at, processed_at
                    ) VALUES (%s, %s, %s, %s, %s, 'failed', %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO UPDATE
                    SET status = 'failed', attempts = performer_event_inbox.attempts + 1,
                        last_error = EXCLUDED.last_error, processed_at = EXCLUDED.processed_at
                    """,
                    (
                        event_id,
                        person_id,
                        version,
                        event_type,
                        Jsonb(_sanitized_event(event)),
                        settings.performer_consumer_max_attempts,
                        safe_error,
                        moment,
                        moment,
                    ),
                )
    except Exception:  # noqa: BLE001 - still register problem event below.
        logger.exception("Failed to store failed performer event", extra={"event_id": event_id})
    _register_problem_event(
        event if isinstance(event, dict) else {},
        {
            "error_type": "technical",
            "error_code": "performer_event_processing_failed",
            "message": f"Performer event processing failed: {type(exc).__name__}",
        },
        metadata,
    )
    performer_channel_sync_total.labels(result="failed").inc()


def handle_performer_event(
    event: dict[str, Any],
    metadata: dict[str, Any] | None = None,
) -> str:
    attempts = max(1, settings.performer_consumer_max_attempts)
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return process_performer_event(event, metadata)
        except Exception as exc:  # noqa: BLE001 - retried with a bounded limit.
            last_error = exc
            logger.warning(
                "Performer event processing attempt failed",
                extra={
                    "event_id": event.get("event_id") if isinstance(event, dict) else None,
                    "attempt": attempt,
                    "error": type(exc).__name__,
                },
            )
            if attempt < attempts:
                time.sleep(0.1 * attempt)
    assert last_error is not None
    _record_failed_event(event, last_error, metadata)
    return "failed"


def start_performer_consumer(stop_event: threading.Event) -> None:
    channel_storage.migrate()
    consume_events(
        PERFORMER_TOPIC,
        settings.kafka_performer_channels_group_id,
        handle_performer_event,
        stop_event=stop_event,
        auto_offset_reset=settings.kafka_performer_channels_auto_offset_reset,
    )
