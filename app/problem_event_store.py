from __future__ import annotations

import base64
import json
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.audit import build_audit_event, record_audit_event
from app.settings import settings

MIGRATION_PATH = Path(__file__).with_name("migrations") / "002_create_problem_events.sql"

PROBLEM_EVENT_STATUSES = (
    "pending",
    "retry_scheduled",
    "retrying",
    "resolved",
    "dlq",
    "ignored",
    "manual_review",
)
TERMINAL_STATUSES = ("resolved", "ignored", "dlq")
ACTION_TARGET_STATUS = {
    "reprocess": "retry_scheduled",
    "ignore": "ignored",
    "manual_review": "manual_review",
    "dlq": "dlq",
}
ACTION_RESULT = {
    "reprocess": None,
    "ignore": "applied",
    "manual_review": "applied",
    "dlq": "applied",
}
ACTION_STATUS = {
    "reprocess": "queued",
    "ignore": "finished",
    "manual_review": "finished",
    "dlq": "finished",
}

SUMMARY_COLUMNS = """
    id, event_id, event_type, schema_version, correlation_id, producer,
    source_topic, source_partition, source_offset, kafka_key, shift_id,
    external_store_id, external_client_id, error_type, error_code, error_message,
    status, attempt_count, max_attempts, first_failed_at, last_failed_at,
    next_retry_at, last_retry_interval, resolved_at, resolved_by, consumer_service,
    updated_at, version, processing_generation, last_manual_action,
    last_manual_action_by, last_manual_action_at, last_manual_comment,
    manual_action_status, manual_action_result, processing_started_at,
    processing_worker_id, processing_lease_until
"""


class ProblemEventStoreUnavailable(Exception):
    pass


class ProblemEventNotFound(Exception):
    pass


class InvalidCursor(Exception):
    pass


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, datetime):
        return value
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def manual_action_stalled(row: dict[str, Any], now: datetime | None = None) -> bool:
    if row.get("manual_action_status") not in {"queued", "processing"}:
        return False
    reference = row.get("processing_started_at") or row.get("last_manual_action_at")
    if reference is None:
        return False
    return (now or utcnow()) - reference > timedelta(seconds=settings.problem_events_manual_action_stale_seconds)


def processing_lease_active(row: dict[str, Any], now: datetime | None = None) -> bool:
    lease_until = row.get("processing_lease_until")
    return row.get("status") == "retrying" and lease_until is not None and lease_until > (now or utcnow())


def problem_event_summary(row: dict[str, Any]) -> dict[str, Any]:
    from app.problem_events import allowed_actions_for

    stalled = manual_action_stalled(row)
    return {
        "id": str(row["id"]),
        "event_id": row["event_id"],
        "event_type": row["event_type"],
        "schema_version": row["schema_version"],
        "correlation_id": row["correlation_id"],
        "producer": row["producer"],
        "source_topic": row["source_topic"],
        "source_partition": row["source_partition"],
        "source_offset": row["source_offset"],
        "kafka_key": row["kafka_key"],
        "shift_id": row["shift_id"],
        "external_store_id": row["external_store_id"],
        "external_client_id": row["external_client_id"],
        "error_type": row["error_type"],
        "error_code": row["error_code"],
        "error_message": row["error_message"],
        "status": row["status"],
        "attempt_count": row["attempt_count"],
        "max_attempts": row["max_attempts"],
        "first_failed_at": utc_iso(row["first_failed_at"]),
        "last_failed_at": utc_iso(row["last_failed_at"]),
        "next_retry_at": utc_iso(row["next_retry_at"]),
        "last_retry_interval": row["last_retry_interval"],
        "resolved_at": utc_iso(row["resolved_at"]),
        "resolved_by": row["resolved_by"],
        "consumer_service": row["consumer_service"],
        "updated_at": utc_iso(row["updated_at"]),
        "version": row["version"],
        "processing_generation": row["processing_generation"],
        "last_manual_action": row["last_manual_action"],
        "last_manual_action_by": row["last_manual_action_by"],
        "last_manual_action_at": utc_iso(row["last_manual_action_at"]),
        "last_manual_comment": row["last_manual_comment"],
        "manual_action_status": row["manual_action_status"],
        "manual_action_result": row["manual_action_result"],
        "manual_action_stalled": stalled,
        "allowed_actions": allowed_actions_for(row),
        "processing_started_at": utc_iso(row["processing_started_at"]),
        "processing_worker_id": row["processing_worker_id"],
    }


def problem_event_action(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "action": row["action"],
        "actor_id": row["actor_id"],
        "actor_name": row["actor_name"],
        "comment": row["comment"],
        "from_status": row["from_status"],
        "to_status": row["to_status"],
        "requested_at": utc_iso(row["requested_at"]),
        "status": row["status"],
        "result": row["result"],
        "processing_started_at": utc_iso(row["processing_started_at"]),
        "finished_at": utc_iso(row["finished_at"]),
    }


def encode_cursor(first_failed_at: datetime, problem_event_id: UUID | str) -> str:
    payload = json.dumps(
        {"f": utc_iso(first_failed_at), "i": str(problem_event_id)},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        parsed = datetime.fromisoformat(str(payload["f"]).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("cursor timestamp must contain a timezone")
        return parsed.astimezone(timezone.utc), UUID(str(payload["i"]))
    except Exception as exc:  # noqa: BLE001 - every decode failure is a client error.
        raise InvalidCursor("Cursor is invalid") from exc


def _uuid(problem_event_id: str) -> UUID | None:
    try:
        return UUID(str(problem_event_id))
    except (TypeError, ValueError):
        return None


class ProblemEventStore:
    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        try:
            with psycopg.connect(settings.database_url, row_factory=dict_row, connect_timeout=5) as connection:
                yield connection
        except psycopg.OperationalError as exc:
            raise ProblemEventStoreUnavailable("Problem event store is unavailable") from exc

    def migrate(self) -> None:
        with self.connection() as connection:
            connection.execute(MIGRATION_PATH.read_text(encoding="utf-8"))

    def check(self) -> None:
        with self.connection() as connection:
            connection.execute("SELECT 1")

    def _select_row(self, connection: psycopg.Connection, problem_event_id: UUID, *, for_update: bool = False) -> dict[str, Any] | None:
        suffix = " FOR UPDATE" if for_update else ""
        return connection.execute(
            f"SELECT * FROM problem_events WHERE id = %s{suffix}",
            (problem_event_id,),
        ).fetchone()

    def get_summary(self, problem_event_id: str) -> dict[str, Any] | None:
        event_id = _uuid(problem_event_id)
        if event_id is None:
            return None
        with self.connection() as connection:
            row = connection.execute(
                f"SELECT {SUMMARY_COLUMNS} FROM problem_events WHERE id = %s",
                (event_id,),
            ).fetchone()
            return problem_event_summary(row) if row else None

    def get_problem_event(self, problem_event_id: str) -> dict[str, Any] | None:
        event_id = _uuid(problem_event_id)
        if event_id is None:
            return None
        with self.connection() as connection:
            row = connection.execute(
                f"SELECT {SUMMARY_COLUMNS}, payload FROM problem_events WHERE id = %s",
                (event_id,),
            ).fetchone()
            if row is None:
                return None
            actions = connection.execute(
                """
                SELECT action, actor_id, actor_name, comment, from_status, to_status,
                       requested_at, status, result, processing_started_at, finished_at
                FROM problem_event_actions
                WHERE problem_event_id = %s
                ORDER BY requested_at DESC, id DESC
                LIMIT 20
                """,
                (event_id,),
            ).fetchall()
            card = problem_event_summary(row)
            card["manual_actions"] = [problem_event_action(action) for action in actions]
            card["payload"] = row["payload"]
            return card

    def list_problem_events(
        self,
        *,
        status: str | None = None,
        error_code: str | None = None,
        error_type: str | None = None,
        shift_id: str | None = None,
        event_type: str | None = None,
        updated_since: datetime | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        conditions: list[str] = []
        parameters: list[Any] = []
        if status:
            conditions.append("status = %s")
            parameters.append(status)
        if error_code:
            conditions.append("error_code = %s")
            parameters.append(error_code)
        if error_type:
            conditions.append("error_type = %s")
            parameters.append(error_type)
        if shift_id:
            conditions.append("shift_id = %s")
            parameters.append(shift_id)
        if event_type:
            conditions.append("event_type = %s")
            parameters.append(event_type)
        if updated_since is not None:
            conditions.append("updated_at >= %s")
            if updated_since.tzinfo is None:
                updated_since = updated_since.replace(tzinfo=timezone.utc)
            parameters.append(updated_since.astimezone(timezone.utc))
        if cursor:
            first_failed_at, last_id = decode_cursor(cursor)
            conditions.append("(first_failed_at, id) < (%s, %s)")
            parameters.extend([first_failed_at, last_id])

        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        parameters.append(limit + 1)
        query = (
            f"SELECT {SUMMARY_COLUMNS} FROM problem_events{where} "
            "ORDER BY first_failed_at DESC, id DESC LIMIT %s"
        )
        with self.connection() as connection:
            rows = connection.execute(query, parameters).fetchall()
        has_more = len(rows) > limit
        rows = rows[:limit]
        next_cursor = None
        if has_more and rows:
            next_cursor = encode_cursor(rows[-1]["first_failed_at"], rows[-1]["id"])
        return [problem_event_summary(row) for row in rows], next_cursor

    def accept_manual_action(
        self,
        problem_event_id: str,
        action: str,
        *,
        actor_id: str,
        actor_name: str | None,
        comment: str,
        trace_id: str,
        policy: Callable[[dict[str, Any], datetime], bool],
    ) -> tuple[dict[str, Any], str, str | None]:
        event_id = _uuid(problem_event_id)
        if event_id is None:
            raise ProblemEventNotFound("Problem event not found")
        now = utcnow()
        to_status = ACTION_TARGET_STATUS[action]
        action_status = ACTION_STATUS[action]
        result = ACTION_RESULT[action]
        with self.connection() as connection:
            with connection.transaction():
                row = self._select_row(connection, event_id, for_update=True)
                if row is None:
                    raise ProblemEventNotFound("Problem event not found")
                stalled = policy(row, now)
                from_status = row["status"]
                generation = row["processing_generation"] + 1

                if stalled:
                    connection.execute(
                        """
                        UPDATE problem_event_actions
                        SET status = 'failed', result = 'superseded', finished_at = %s
                        WHERE problem_event_id = %s AND status IN ('queued', 'processing')
                        """,
                        (now, event_id),
                    )
                connection.execute(
                    """
                    UPDATE problem_event_outbox
                    SET dead = true
                    WHERE problem_event_id = %s
                      AND processing_generation < %s
                      AND published_at IS NULL
                      AND dead = false
                    """,
                    (event_id, generation),
                )

                common_assignments = (
                    "status = %s, next_retry_at = NULL, last_retry_interval = NULL, "
                    "last_manual_action = %s, last_manual_action_by = %s, last_manual_action_at = %s, "
                    "last_manual_comment = %s, manual_action_status = %s, manual_action_result = %s, "
                    "processing_started_at = NULL, processing_worker_id = NULL, processing_lease_until = NULL, "
                    "processing_generation = %s, version = version + 1, updated_at = %s"
                )
                parameters: list[Any] = [
                    to_status,
                    action,
                    actor_name or actor_id,
                    now,
                    comment,
                    action_status,
                    result,
                    generation,
                    now,
                ]
                if action == "reprocess":
                    assignments = f"{common_assignments}, attempt_count = 0"
                else:
                    assignments = common_assignments
                parameters.extend([event_id, row["version"]])
                updated = connection.execute(
                    f"UPDATE problem_events SET {assignments} WHERE id = %s AND version = %s RETURNING {SUMMARY_COLUMNS}",
                    parameters,
                ).fetchone()
                if updated is None:
                    raise RuntimeError("Problem event version changed while the row was locked")

                action_id = uuid4()
                connection.execute(
                    """
                    INSERT INTO problem_event_actions (
                        id, problem_event_id, action, actor_id, actor_name, trace_id, comment,
                        from_status, to_status, requested_at, processing_generation, status,
                        result, processing_started_at, finished_at, worker_id
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, NULL)
                    """,
                    (
                        action_id,
                        event_id,
                        action,
                        actor_id,
                        actor_name,
                        trace_id,
                        comment,
                        from_status,
                        to_status,
                        now,
                        generation,
                        action_status,
                        result,
                        now if action_status == "finished" else None,
                    ),
                )

                if action == "reprocess":
                    connection.execute(
                        """
                        INSERT INTO problem_event_outbox (
                            id, problem_event_id, routing_key, body, processing_generation,
                            created_at, available_at, published_at, attempts, last_error, dead
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, 0, NULL, false)
                        """,
                        (
                            uuid4(),
                            event_id,
                            "problem-events.reprocess.manual",
                            Jsonb({"problem_event_id": str(event_id), "processing_generation": generation}),
                            generation,
                            now,
                            now,
                        ),
                    )

                audit_event = build_audit_event(
                    service=settings.service_name,
                    problem_event_id=str(event_id),
                    correlation_id=row["correlation_id"],
                    trace_id=trace_id,
                    action_id=str(action_id),
                    action=action,
                    action_status=action_status,
                    actor_id=actor_id,
                    actor_name=actor_name,
                    from_status=from_status,
                    to_status=to_status,
                    result=result,
                    processing_generation=generation,
                    occurred_at=now,
                )
                record_audit_event(connection, audit_event)
                return problem_event_summary(updated), str(action_id), row["correlation_id"]

    def register_problem_event(
        self,
        event: dict[str, Any],
        *,
        error_type: str,
        error_code: str,
        error_message: str,
        consumer_service: str,
        metadata: dict[str, Any] | None,
        retry_intervals: list[tuple[str, timedelta, str]],
    ) -> dict[str, Any]:
        metadata = metadata or {}
        event_id = str(event.get("event_id") or uuid4())
        now = utcnow()
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    "SELECT * FROM problem_events WHERE event_id = %s FOR UPDATE",
                    (event_id,),
                ).fetchone()
                if row is None:
                    new_row = self._insert_problem_event(
                        connection,
                        event=event,
                        event_id=event_id,
                        error_type=error_type,
                        error_code=error_code,
                        error_message=error_message,
                        consumer_service=consumer_service,
                        metadata=metadata,
                        retry_intervals=retry_intervals,
                        now=now,
                    )
                    if new_row is not None:
                        return problem_event_summary(new_row)
                    row = connection.execute(
                        "SELECT * FROM problem_events WHERE event_id = %s FOR UPDATE",
                        (event_id,),
                    ).fetchone()
                    if row is None:
                        raise RuntimeError("Problem event disappeared during registration")

                attempt_count, status, next_retry_at, last_retry_interval, retry_interval = self._classify(
                    row["attempt_count"],
                    error_type,
                    now,
                    retry_intervals,
                )
                generation = row["processing_generation"]
                if retry_interval is not None:
                    generation += 1
                updated = connection.execute(
                    f"""
                    UPDATE problem_events
                    SET error_type = %s, error_code = %s, error_message = %s,
                        status = %s, attempt_count = %s, last_failed_at = %s,
                        next_retry_at = %s, last_retry_interval = %s,
                        processing_generation = %s, version = version + 1, updated_at = %s
                    WHERE id = %s AND version = %s
                    RETURNING {SUMMARY_COLUMNS}
                    """,
                    (
                        error_type,
                        error_code,
                        error_message,
                        status,
                        attempt_count,
                        now,
                        next_retry_at,
                        last_retry_interval,
                        generation,
                        now,
                        row["id"],
                        row["version"],
                    ),
                ).fetchone()
                if updated is None:
                    raise RuntimeError("Problem event version changed while the row was locked")
                if retry_interval is not None:
                    self._insert_outbox(
                        connection,
                        row["id"],
                        retry_interval,
                        generation,
                        now,
                    )
                return problem_event_summary(updated)

    def _classify(
        self,
        current_attempts: int,
        error_type: str,
        now: datetime,
        retry_intervals: list[tuple[str, timedelta, str]],
    ) -> tuple[int, str, datetime | None, str | None, str | None]:
        if error_type == "technical":
            attempt_count = current_attempts + 1
            if attempt_count <= len(retry_intervals):
                label, delay, routing_key = retry_intervals[attempt_count - 1]
                return attempt_count, "retry_scheduled", now + delay, label, routing_key
            return attempt_count, "manual_review", None, retry_intervals[-1][0], None
        if error_type == "business":
            return current_attempts, "pending", None, None, None
        return current_attempts, "dlq", None, None, None

    def _insert_problem_event(
        self,
        connection: psycopg.Connection,
        *,
        event: dict[str, Any],
        event_id: str,
        error_type: str,
        error_code: str,
        error_message: str,
        consumer_service: str,
        metadata: dict[str, Any],
        retry_intervals: list[tuple[str, timedelta, str]],
        now: datetime,
    ) -> dict[str, Any] | None:
        attempt_count, status, next_retry_at, last_retry_interval, retry_interval = self._classify(
            0,
            error_type,
            now,
            retry_intervals,
        )
        generation = 1 if retry_interval is not None else 0
        inserted = connection.execute(
            f"""
            INSERT INTO problem_events (
                id, event_id, event_type, schema_version, correlation_id, producer,
                source_topic, source_partition, source_offset, kafka_key, shift_id,
                external_store_id, external_client_id, payload, error_type, error_code,
                error_message, status, attempt_count, max_attempts, first_failed_at,
                last_failed_at, next_retry_at, last_retry_interval, consumer_service,
                version, processing_generation, created_at, updated_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, %s, %s
            )
            ON CONFLICT (event_id) DO NOTHING
            RETURNING {SUMMARY_COLUMNS}
            """,
            (
                uuid4(),
                event_id,
                event.get("event_type"),
                event.get("schema_version"),
                event.get("correlation_id"),
                event.get("producer"),
                metadata.get("source_topic"),
                metadata.get("source_partition"),
                metadata.get("source_offset"),
                metadata.get("kafka_key"),
                event.get("shift_id"),
                event.get("external_store_id"),
                event.get("external_client_id"),
                Jsonb(event),
                error_type,
                error_code,
                error_message,
                status,
                attempt_count,
                len(retry_intervals),
                now,
                now,
                next_retry_at,
                last_retry_interval,
                consumer_service,
                generation,
                now,
                now,
            ),
        ).fetchone()
        if inserted is None:
            return None
        if retry_interval is not None:
            self._insert_outbox(connection, inserted["id"], retry_interval, generation, now)
        return inserted

    def _insert_outbox(
        self,
        connection: psycopg.Connection,
        problem_event_id: UUID,
        routing_key: str,
        generation: int,
        now: datetime,
    ) -> None:
        connection.execute(
            """
            INSERT INTO problem_event_outbox (
                id, problem_event_id, routing_key, body, processing_generation,
                created_at, available_at, published_at, attempts, last_error, dead
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, 0, NULL, false)
            """,
            (
                uuid4(),
                problem_event_id,
                routing_key,
                Jsonb({"problem_event_id": str(problem_event_id), "processing_generation": generation}),
                generation,
                now,
                now,
            ),
        )

    def earlier_unresolved_shift_event(self, problem_event: dict[str, Any]) -> bool:
        event_id = _uuid(problem_event.get("id"))
        if event_id is None or problem_event.get("source_offset") is None:
            return False
        with self.connection() as connection:
            row = connection.execute(
                """
                SELECT 1 FROM problem_events
                WHERE shift_id = %s
                  AND source_partition IS NOT DISTINCT FROM %s
                  AND source_offset IS NOT NULL
                  AND source_offset < %s
                  AND id <> %s
                  AND status NOT IN ('resolved', 'ignored', 'dlq')
                LIMIT 1
                """,
                (
                    problem_event.get("shift_id"),
                    problem_event.get("source_partition"),
                    problem_event.get("source_offset"),
                    event_id,
                ),
            ).fetchone()
            return row is not None

    def mark_earlier_shift_event_unresolved(self, problem_event_id: str) -> dict[str, Any]:
        event_id = UUID(problem_event_id)
        now = utcnow()
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    UPDATE problem_events
                    SET status = 'pending',
                        error_code = 'earlier_shift_event_unresolved',
                        error_message = 'Earlier shift event is not resolved',
                        version = version + 1,
                        updated_at = %s
                    WHERE id = %s
                    RETURNING {columns}
                    """.format(columns=SUMMARY_COLUMNS),
                    (now, event_id),
                ).fetchone()
                if row is None:
                    raise ProblemEventNotFound("Problem event not found")
                return problem_event_summary(row)

    def mark_retrying(self, problem_event_id: str) -> dict[str, Any]:
        event_id = UUID(problem_event_id)
        now = utcnow()
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    UPDATE problem_events
                    SET status = 'retrying', next_retry_at = NULL,
                        processing_started_at = %s, version = version + 1, updated_at = %s
                    WHERE id = %s
                    RETURNING {columns}
                    """.format(columns=SUMMARY_COLUMNS),
                    (now, now, event_id),
                ).fetchone()
                if row is None:
                    raise ProblemEventNotFound("Problem event not found")
                return problem_event_summary(row)

    def mark_resolved(self, problem_event_id: str) -> dict[str, Any]:
        event_id = UUID(problem_event_id)
        now = utcnow()
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    UPDATE problem_events
                    SET status = 'resolved', resolved_at = %s, resolved_by = 'reprocessor',
                        next_retry_at = NULL, version = version + 1, updated_at = %s
                    WHERE id = %s
                    RETURNING {columns}
                    """.format(columns=SUMMARY_COLUMNS),
                    (now, now, event_id),
                ).fetchone()
                if row is None:
                    raise ProblemEventNotFound("Problem event not found")
                return problem_event_summary(row)

    def shift_event_processed(self, event_id: str) -> bool:
        with self.connection() as connection:
            row = connection.execute(
                "SELECT 1 FROM processed_shift_status_events WHERE event_id = %s",
                (event_id,),
            ).fetchone()
            return row is not None

    def mark_shift_event_processed(self, event_id: str, shift_id: str | None) -> None:
        with self.connection() as connection:
            with connection.transaction():
                connection.execute(
                    """
                    INSERT INTO processed_shift_status_events (event_id, shift_id, processed_at)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (event_id, shift_id, utcnow()),
                )

    def _insert_worker_audit(
        self,
        connection: psycopg.Connection,
        event_row: dict[str, Any],
        *,
        generation: int,
        from_status: str | None,
        to_status: str | None,
        result: str | None,
        action: dict[str, Any] | None = None,
        action_status: str | None = None,
        occurred_at: datetime | None = None,
    ) -> dict[str, Any]:
        action_status = action_status or ("finished" if result in {"resolved", "skipped_terminal"} else "failed")
        audit_event = build_audit_event(
            service=settings.service_name,
            problem_event_id=str(event_row["id"]),
            correlation_id=event_row["correlation_id"],
            trace_id=(action["trace_id"] if action is not None else uuid4().hex),
            action_id=(str(action["id"]) if action is not None else None),
            action=(action["action"] if action is not None else None),
            action_status=action_status,
            actor_id=(action["actor_id"] if action is not None else None),
            actor_name=(action["actor_name"] if action is not None else None),
            from_status=from_status,
            to_status=to_status,
            result=result,
            processing_generation=generation,
            occurred_at=occurred_at or utcnow(),
            event_type=("problem_event_action" if action is not None else "problem_event_worker_event"),
        )
        record_audit_event(connection, audit_event)
        return audit_event

    @staticmethod
    def _action_for_generation(
        connection: psycopg.Connection,
        problem_event_id: UUID,
        generation: int,
        *,
        for_update: bool = False,
    ) -> dict[str, Any] | None:
        suffix = " FOR UPDATE" if for_update else ""
        return connection.execute(
            "SELECT * FROM problem_event_actions WHERE problem_event_id = %s AND processing_generation = %s"
            + suffix,
            (problem_event_id, generation),
        ).fetchone()

    def claim_problem_event(
        self,
        problem_event_id: str,
        generation: int,
        worker_id: str,
    ) -> dict[str, Any]:
        event_id = _uuid(problem_event_id)
        if event_id is None:
            return {"decision": "missing"}
        now = utcnow()
        with self.connection() as connection:
            with connection.transaction():
                row = self._select_row(connection, event_id, for_update=True)
                if row is None:
                    return {"decision": "missing"}
                action = self._action_for_generation(connection, event_id, generation, for_update=True)
                current_generation = row["processing_generation"]

                if row["status"] in TERMINAL_STATUSES:
                    self._insert_worker_audit(
                        connection,
                        row,
                        generation=generation,
                        from_status=row["status"],
                        to_status=row["status"],
                        result="skipped_terminal",
                        action=action,
                        action_status=(action["status"] if action else "finished"),
                    )
                    return {"decision": "terminal", "status": row["status"]}

                if generation < current_generation:
                    self._insert_worker_audit(
                        connection,
                        row,
                        generation=generation,
                        from_status=row["status"],
                        to_status=row["status"],
                        result="skipped_stale_generation",
                        action=action,
                        action_status=(action["status"] if action else "failed"),
                    )
                    return {"decision": "stale_generation", "status": row["status"]}

                if generation > current_generation:
                    return {"decision": "invalid_generation", "status": row["status"]}

                if row["status"] == "retrying" and processing_lease_active(row, now):
                    return {"decision": "duplicate", "status": row["status"]}

                if row["status"] not in {"retry_scheduled", "retrying"}:
                    return {"decision": "invalid_status", "status": row["status"]}

                lease_until = now + timedelta(seconds=settings.problem_events_lease_seconds)
                assignments = (
                    "status = 'retrying', processing_started_at = %s, processing_worker_id = %s, "
                    "processing_lease_until = %s, version = version + 1, updated_at = %s"
                )
                parameters: list[Any] = [now, worker_id, lease_until, now]
                if action is not None:
                    assignments += ", manual_action_status = 'processing'"
                parameters.append(event_id)
                updated = connection.execute(
                    f"UPDATE problem_events SET {assignments} WHERE id = %s RETURNING {SUMMARY_COLUMNS}",
                    parameters,
                ).fetchone()
                if action is not None:
                    connection.execute(
                        """
                        UPDATE problem_event_actions
                        SET status = 'processing', processing_started_at = %s, worker_id = %s
                        WHERE id = %s
                        """,
                        (now, worker_id, action["id"]),
                    )
                self._insert_worker_audit(
                    connection,
                    updated,
                    generation=generation,
                    from_status=row["status"],
                    to_status="retrying",
                    result=None,
                    action=action,
                    action_status="processing",
                    occurred_at=now,
                )
                return {
                    "decision": "claimed",
                    "event": updated,
                    "payload": row["payload"],
                    "action": action,
                    "from_status": row["status"],
                    "generation": generation,
                    "attempt_count": row["attempt_count"],
                    "max_attempts": row["max_attempts"],
                    "lease_until": lease_until,
                }

    def heartbeat_problem_event(self, problem_event_id: str, generation: int, worker_id: str) -> bool:
        event_id = _uuid(problem_event_id)
        if event_id is None:
            return False
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    UPDATE problem_events
                    SET processing_lease_until = now() + make_interval(secs => %s)
                    WHERE id = %s AND processing_generation = %s
                      AND processing_worker_id = %s AND status = 'retrying'
                    RETURNING id
                    """,
                    (settings.problem_events_lease_seconds, event_id, generation, worker_id),
                ).fetchone()
                return row is not None

    def finalize_problem_event(
        self,
        problem_event_id: str,
        generation: int,
        worker_id: str,
        *,
        to_status: str,
        result: str,
        attempt_count: int,
        last_retry_interval: str | None,
        next_retry_at: datetime | None,
        retry_routing_key: str | None,
        new_generation: int,
        resolved: bool,
    ) -> dict[str, Any]:
        event_id = _uuid(problem_event_id)
        if event_id is None:
            return {"fenced": True, "reason": "not_found"}
        now = utcnow()
        with self.connection() as connection:
            with connection.transaction():
                action = self._action_for_generation(connection, event_id, generation, for_update=True)
                event_row = connection.execute(
                    "SELECT * FROM problem_events WHERE id = %s",
                    (event_id,),
                ).fetchone()
                if event_row is None:
                    return {"fenced": True, "reason": "not_found"}

                action_status = "finished" if resolved else "failed"
                manual_result = "resolved" if resolved else result
                assignments = (
                    "status = %s, attempt_count = %s, next_retry_at = %s, "
                    "last_retry_interval = %s, resolved_at = %s, resolved_by = %s, "
                    "processing_started_at = NULL, processing_worker_id = NULL, "
                    "processing_lease_until = NULL, processing_generation = %s, "
                    "version = version + 1, updated_at = %s"
                )
                parameters: list[Any] = [
                    to_status,
                    attempt_count,
                    next_retry_at,
                    last_retry_interval,
                    now if resolved else None,
                    "reprocessor" if resolved else None,
                    new_generation,
                    now,
                ]
                if action is not None:
                    assignments += ", manual_action_status = %s, manual_action_result = %s"
                    parameters.extend([action_status, manual_result])
                parameters.extend(
                    [
                        event_id,
                        generation,
                        worker_id,
                        now,
                    ]
                )
                updated = connection.execute(
                    f"""
                    UPDATE problem_events SET {assignments}
                    WHERE id = %s AND processing_generation = %s
                      AND processing_worker_id = %s AND status = 'retrying'
                      AND processing_lease_until > %s
                    RETURNING {SUMMARY_COLUMNS}
                    """,
                    parameters,
                ).fetchone()
                if updated is None:
                    self._insert_worker_audit(
                        connection,
                        event_row,
                        generation=generation,
                        from_status=event_row["status"],
                        to_status=event_row["status"],
                        result="skipped_stale_generation",
                        action=None,
                        action_status="failed",
                        occurred_at=now,
                    )
                    return {"fenced": True, "reason": "lease_lost", "status": event_row["status"]}

                if action is not None:
                    connection.execute(
                        """
                        UPDATE problem_event_actions
                        SET status = %s, result = %s, finished_at = %s, worker_id = %s
                        WHERE id = %s
                        """,
                        (action_status, manual_result, now, worker_id, action["id"]),
                    )
                if retry_routing_key is not None:
                    self._insert_outbox(
                        connection,
                        event_id,
                        retry_routing_key,
                        new_generation,
                        now,
                    )
                self._insert_worker_audit(
                    connection,
                    updated,
                    generation=generation,
                    from_status="retrying",
                    to_status=to_status,
                    result=result,
                    action=action,
                    action_status=action_status,
                    occurred_at=now,
                )
                return {
                    "fenced": False,
                    "summary": problem_event_summary(updated),
                    "action_id": str(action["id"]) if action is not None else None,
                }

    def reap_expired_leases(
        self,
        retry_intervals: list[tuple[str, timedelta, str]],
        *,
        batch_size: int = 100,
    ) -> list[dict[str, Any]]:
        now = utcnow()
        reaped: list[dict[str, Any]] = []
        with self.connection() as connection:
            with connection.transaction():
                rows = connection.execute(
                    """
                    SELECT * FROM problem_events
                    WHERE status = 'retrying'
                      AND (processing_lease_until IS NULL OR processing_lease_until < now())
                    ORDER BY processing_lease_until NULLS FIRST
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (batch_size,),
                ).fetchall()
                for row in rows:
                    if row["status"] != "retrying":
                        continue
                    if row["processing_lease_until"] is not None and row["processing_lease_until"] >= now:
                        continue
                    event_id = row["id"]
                    generation = row["processing_generation"]
                    action = self._action_for_generation(connection, event_id, generation, for_update=True)
                    attempts = row["attempt_count"] + 1
                    label, delay, routing_key = (None, None, None)
                    if attempts <= len(retry_intervals):
                        label, delay, routing_key = retry_intervals[attempts - 1]
                    to_status = "retry_scheduled" if routing_key is not None else "manual_review"
                    new_generation = generation + 1 if routing_key is not None else generation
                    next_retry_at = now + delay if delay is not None else None
                    assignments = (
                        "status = %s, attempt_count = %s, next_retry_at = %s, "
                        "last_retry_interval = %s, processing_started_at = NULL, "
                        "processing_worker_id = NULL, processing_lease_until = NULL, "
                        "processing_generation = %s, version = version + 1, updated_at = %s"
                    )
                    parameters: list[Any] = [
                        to_status,
                        attempts,
                        next_retry_at,
                        label,
                        new_generation,
                        now,
                    ]
                    if action is not None:
                        assignments += ", manual_action_status = 'failed', manual_action_result = 'worker_lost'"
                    parameters.append(event_id)
                    updated = connection.execute(
                        f"UPDATE problem_events SET {assignments} WHERE id = %s RETURNING {SUMMARY_COLUMNS}",
                        parameters,
                    ).fetchone()
                    if updated is None:
                        continue
                    if action is not None:
                        connection.execute(
                            """
                            UPDATE problem_event_actions
                            SET status = 'failed', result = 'worker_lost', finished_at = %s
                            WHERE id = %s
                            """,
                            (now, action["id"]),
                        )
                    if routing_key is not None:
                        self._insert_outbox(connection, event_id, routing_key, new_generation, now)
                    self._insert_worker_audit(
                        connection,
                        updated,
                        generation=generation,
                        from_status="retrying",
                        to_status=to_status,
                        result="worker_lost",
                        action=action,
                        action_status="failed",
                        occurred_at=now,
                    )
                    reaped.append(
                        {
                            "problem_event_id": str(event_id),
                            "result": to_status,
                            "attempt_count": attempts,
                            "generation": new_generation,
                        }
                    )
        return reaped

    def publish_problem_event_outbox_batch(
        self,
        batch_size: int,
        publish_batch: Callable[[list[dict[str, Any]]], None],
        *,
        backoff: Callable[[int, int], float],
        max_attempts: int,
        backoff_max_seconds: int,
    ) -> tuple[int, int, int]:
        rows: list[dict[str, Any]] | None = None
        error: Exception | None = None
        with self.connection() as connection:
            try:
                with connection.transaction():
                    rows = connection.execute(
                        """
                        SELECT id, problem_event_id, routing_key, body, processing_generation, attempts
                        FROM problem_event_outbox
                        WHERE published_at IS NULL AND dead = false AND available_at <= now()
                        ORDER BY available_at, created_at, id
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                        """,
                        (batch_size,),
                    ).fetchall()
                    if not rows:
                        return 0, 0, 0
                    publish_batch(rows)
                    connection.execute(
                        """
                        UPDATE problem_event_outbox
                        SET published_at = now(), attempts = attempts + 1
                        WHERE id = ANY(%s) AND published_at IS NULL
                        """,
                        ([row["id"] for row in rows],),
                    )
                    return len(rows), 0, 0
            except Exception as exc:  # noqa: BLE001 - relay records the failure.
                if rows is None:
                    raise
                error = exc
        dead = self._record_problem_outbox_failure(
            rows,
            error,
            backoff=backoff,
            max_attempts=max_attempts,
            backoff_max_seconds=backoff_max_seconds,
        )
        return 0, len(rows), dead

    def _record_problem_outbox_failure(
        self,
        rows: list[dict[str, Any]],
        error: Exception,
        *,
        backoff: Callable[[int, int], float],
        max_attempts: int,
        backoff_max_seconds: int,
    ) -> None:
        message = (str(error) or error.__class__.__name__)[:500]
        dead_count = 0
        with self.connection() as connection:
            with connection.transaction():
                for row in rows:
                    attempts = int(row["attempts"]) + 1
                    dead = attempts >= max_attempts
                    delay = backoff(int(row["attempts"]), backoff_max_seconds)
                    updated = connection.execute(
                        """
                        UPDATE problem_event_outbox
                        SET attempts = %s, last_error = %s, available_at = now() + make_interval(secs => %s),
                            dead = %s
                        WHERE id = %s AND published_at IS NULL
                        RETURNING problem_event_id, processing_generation
                        """,
                        (attempts, message, delay, dead, row["id"]),
                    ).fetchone()
                    if updated is None or not dead:
                        continue
                    dead_count += 1
                    self._mark_queue_unavailable(
                        connection,
                        updated["problem_event_id"],
                        updated["processing_generation"],
                    )
        return dead_count

    def _mark_queue_unavailable(
        self,
        connection: psycopg.Connection,
        problem_event_id: UUID,
        generation: int,
    ) -> None:
        now = utcnow()
        row = self._select_row(connection, problem_event_id, for_update=True)
        if row is None:
            return
        action = self._action_for_generation(connection, problem_event_id, generation, for_update=True)
        if row["status"] in TERMINAL_STATUSES:
            return
        assignments = (
            "status = 'manual_review', next_retry_at = NULL, last_retry_interval = NULL, "
            "processing_started_at = NULL, processing_worker_id = NULL, processing_lease_until = NULL, "
            "version = version + 1, updated_at = %s"
        )
        parameters: list[Any] = [now]
        if action is not None:
            assignments += ", manual_action_status = 'failed', manual_action_result = 'queue_unavailable'"
        parameters.append(problem_event_id)
        updated = connection.execute(
            f"UPDATE problem_events SET {assignments} WHERE id = %s RETURNING {SUMMARY_COLUMNS}",
            parameters,
        ).fetchone()
        if updated is None:
            return
        if action is not None:
            connection.execute(
                """
                UPDATE problem_event_actions
                SET status = 'failed', result = 'queue_unavailable', finished_at = %s
                WHERE id = %s
                """,
                (now, action["id"]),
            )
        self._insert_worker_audit(
            connection,
            updated,
            generation=generation,
            from_status=row["status"],
            to_status="manual_review",
            result="queue_unavailable",
            action=action,
            action_status="failed",
            occurred_at=now,
        )

    def publish_audit_outbox_batch(
        self,
        batch_size: int,
        publish_batch: Callable[[list[dict[str, Any]]], None],
        *,
        backoff: Callable[[int, int], float],
        max_attempts: int,
        backoff_max_seconds: int,
    ) -> tuple[int, int, int]:
        rows: list[dict[str, Any]] | None = None
        error: Exception | None = None
        with self.connection() as connection:
            try:
                with connection.transaction():
                    rows = connection.execute(
                        """
                        SELECT id, audit_id, topic, message_key, payload, attempts
                        FROM audit_outbox
                        WHERE published_at IS NULL AND dead = false AND available_at <= now()
                        ORDER BY available_at, created_at, id
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                        """,
                        (batch_size,),
                    ).fetchall()
                    if not rows:
                        return 0, 0, 0
                    publish_batch(rows)
                    connection.execute(
                        """
                        UPDATE audit_outbox
                        SET published_at = now(), attempts = attempts + 1
                        WHERE id = ANY(%s) AND published_at IS NULL
                        """,
                        ([row["id"] for row in rows],),
                    )
                    return len(rows), 0, 0
            except Exception as exc:  # noqa: BLE001 - relay records the failure.
                if rows is None:
                    raise
                error = exc
        dead = self._record_audit_outbox_failure(
            rows,
            error,
            backoff=backoff,
            max_attempts=max_attempts,
            backoff_max_seconds=backoff_max_seconds,
        )
        return 0, len(rows), dead

    def _record_audit_outbox_failure(
        self,
        rows: list[dict[str, Any]],
        error: Exception,
        *,
        backoff: Callable[[int, int], float],
        max_attempts: int,
        backoff_max_seconds: int,
    ) -> None:
        message = (str(error) or error.__class__.__name__)[:500]
        dead_count = 0
        with self.connection() as connection:
            with connection.transaction():
                for row in rows:
                    attempts = int(row["attempts"]) + 1
                    delay = backoff(int(row["attempts"]), backoff_max_seconds)
                    dead = attempts >= max_attempts
                    connection.execute(
                        """
                        UPDATE audit_outbox
                        SET attempts = %s, last_error = %s, available_at = now() + make_interval(secs => %s),
                            dead = %s
                        WHERE id = %s AND published_at IS NULL
                        """,
                        (attempts, message, delay, dead, row["id"]),
                    )
                    if dead:
                        dead_count += 1
        return dead_count

    def replay_audit_outbox(self, audit_id: str) -> bool:
        try:
            identifier = UUID(str(audit_id))
        except (TypeError, ValueError):
            return False
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    UPDATE audit_outbox
                    SET dead = false, attempts = 0, published_at = NULL, available_at = now()
                    WHERE audit_id = %s
                    RETURNING id
                    """,
                    (identifier,),
                ).fetchone()
                return row is not None

    def delete_problem_event_actions(self, batch_size: int, days: int) -> int:
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    DELETE FROM problem_event_actions
                    WHERE id IN (
                        SELECT id FROM problem_event_actions
                        WHERE status IN ('finished', 'failed')
                          AND requested_at < now() - make_interval(days => %s)
                        ORDER BY requested_at
                        LIMIT %s
                    )
                    RETURNING id
                    """,
                    (days, batch_size),
                ).fetchall()
                return len(row)

    def delete_terminal_problem_events(self, batch_size: int, days: int) -> int:
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    """
                    DELETE FROM problem_events
                    WHERE id IN (
                        SELECT id FROM problem_events
                        WHERE status IN ('resolved', 'ignored')
                          AND updated_at < now() - make_interval(days => %s)
                        ORDER BY updated_at
                        LIMIT %s
                    )
                    RETURNING id
                    """,
                    (days, batch_size),
                ).fetchall()
                return len(row)

    def delete_published_problem_event_outbox(self, batch_size: int, days: int) -> int:
        return self._delete_outbox_rows(
            "problem_event_outbox",
            "published_at IS NOT NULL AND published_at < now() - make_interval(days => %s)",
            batch_size,
            days,
        )

    def delete_dead_problem_event_outbox(self, batch_size: int, days: int) -> int:
        return self._delete_outbox_rows(
            "problem_event_outbox",
            "dead = true AND created_at < now() - make_interval(days => %s)",
            batch_size,
            days,
        )

    def delete_published_audit_outbox(self, batch_size: int, days: int) -> int:
        return self._delete_outbox_rows(
            "audit_outbox",
            "published_at IS NOT NULL AND published_at < now() - make_interval(days => %s)",
            batch_size,
            days,
        )

    def delete_dead_audit_outbox(self, batch_size: int, days: int) -> int:
        return self._delete_outbox_rows(
            "audit_outbox",
            "dead = true AND created_at < now() - make_interval(days => %s)",
            batch_size,
            days,
        )

    def _delete_outbox_rows(self, table: str, condition: str, batch_size: int, days: int) -> int:
        with self.connection() as connection:
            with connection.transaction():
                rows = connection.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE id IN (
                        SELECT id FROM {table}
                        WHERE {condition}
                        ORDER BY created_at
                        LIMIT %s
                    )
                    RETURNING id
                    """,
                    (days, batch_size),
                ).fetchall()
                return len(rows)

    def existing_event_ids(self, event_ids: list[str]) -> set[str]:
        if not event_ids:
            return set()
        with self.connection() as connection:
            rows = connection.execute(
                "SELECT event_id FROM problem_events WHERE event_id = ANY(%s)",
                (event_ids,),
            ).fetchall()
            return {row["event_id"] for row in rows}

    def insert_imported_problem_events(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0
        imported = 0
        with self.connection() as connection:
            with connection.transaction():
                for record in records:
                    row = connection.execute(
                        """
                        INSERT INTO problem_events (
                            id, event_id, event_type, schema_version, correlation_id, producer,
                            source_topic, source_partition, source_offset, kafka_key, shift_id,
                            external_store_id, external_client_id, payload, error_type, error_code,
                            error_message, status, attempt_count, max_attempts, first_failed_at,
                            last_failed_at, next_retry_at, last_retry_interval, resolved_at,
                            resolved_by, consumer_service, version, processing_generation,
                            last_manual_action, last_manual_action_by, last_manual_action_at,
                            last_manual_comment, manual_action_status, manual_action_result,
                            processing_started_at, processing_worker_id, processing_lease_until,
                            created_at, updated_at
                        ) VALUES (
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1, 0, %s, %s, %s, %s,
                            NULL, NULL, NULL, NULL, NULL, %s, %s
                        )
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING id
                        """,
                        (
                            record["id"],
                            record["event_id"],
                            record.get("event_type"),
                            record.get("schema_version"),
                            record.get("correlation_id"),
                            record.get("producer"),
                            record.get("source_topic"),
                            record.get("source_partition"),
                            record.get("source_offset"),
                            record.get("kafka_key"),
                            record.get("shift_id"),
                            record.get("external_store_id"),
                            record.get("external_client_id"),
                            Jsonb(record["payload"]),
                            record["error_type"],
                            record["error_code"],
                            record.get("error_message"),
                            record["status"],
                            record.get("attempt_count", 0),
                            record.get("max_attempts", 3),
                            record["first_failed_at"],
                            record["last_failed_at"],
                            record.get("next_retry_at"),
                            record.get("last_retry_interval"),
                            record.get("resolved_at"),
                            record.get("resolved_by"),
                            record["consumer_service"],
                            record.get("last_manual_action"),
                            record.get("last_manual_action_by"),
                            record.get("last_manual_action_at"),
                            record.get("last_manual_comment"),
                            record["created_at"],
                            record["updated_at"],
                        ),
                    ).fetchone()
                    if row is not None:
                        imported += 1
        return imported

    def status_counts(self) -> dict[str, int]:
        with self.connection() as connection:
            rows = connection.execute(
                "SELECT status, count(*) AS total FROM problem_events GROUP BY status"
            ).fetchall()
            return {row["status"]: int(row["total"]) for row in rows}

    def outbox_pending_counts(self) -> tuple[int, int]:
        with self.connection() as connection:
            problem_outbox = connection.execute(
                "SELECT count(*) AS total FROM problem_event_outbox WHERE published_at IS NULL AND dead = false"
            ).fetchone()
            audit_outbox = connection.execute(
                "SELECT count(*) AS total FROM audit_outbox WHERE published_at IS NULL AND dead = false"
            ).fetchone()
            return int(problem_outbox["total"]), int(audit_outbox["total"])


problem_event_store = ProblemEventStore()
