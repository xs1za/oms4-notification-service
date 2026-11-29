import argparse
import hashlib
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import UUID

from app.logging_config import configure_logging
from app.problem_event_store import PROBLEM_EVENT_STATUSES, problem_event_store
from app.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

IMPORT_STATUS_MAP = {"retry_scheduled": "manual_review", "retrying": "manual_review"}
VALID_ERROR_TYPES = {"technical", "business", "contract"}


def parse_datetime(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError(f"{field} is required")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def load_store(path: Path) -> list[dict[str, Any]]:
    document = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(document, list):
        return document
    events = document.get("problem_events")
    if isinstance(events, dict):
        return list(events.values())
    if isinstance(events, list):
        return events
    raise ValueError("JSON store has no problem_events collection")


def transform_record(record: dict[str, Any], service: str) -> dict[str, Any]:
    identifier = UUID(str(record.get("id")))
    event_id = str(record.get("event_id") or "")
    if not event_id:
        raise ValueError("event_id is required")
    status = str(record.get("status") or "")
    if status not in PROBLEM_EVENT_STATUSES:
        raise ValueError(f"unsupported status: {status}")
    error_type = str(record.get("error_type") or "")
    if error_type not in VALID_ERROR_TYPES:
        raise ValueError(f"unsupported error_type: {error_type}")
    error_code = record.get("error_code")
    if not error_code:
        raise ValueError("error_code is required")
    payload = record.get("payload")
    if not isinstance(payload, dict):
        raise ValueError("payload is required")
    consumer_service = str(record.get("consumer_service") or "")
    if consumer_service != service:
        raise ValueError(f"consumer_service {consumer_service!r} does not match {service}")

    first_failed_at = parse_datetime(record.get("first_failed_at"), "first_failed_at")
    last_failed_at = parse_datetime(record.get("last_failed_at") or first_failed_at, "last_failed_at")
    last_manual_action_at = (
        parse_datetime(record.get("last_manual_action_at"), "last_manual_action_at")
        if record.get("last_manual_action_at")
        else None
    )
    created_at = (
        parse_datetime(record.get("created_at"), "created_at")
        if record.get("created_at")
        else first_failed_at
    )
    updated_at = max(
        candidate
        for candidate in (last_failed_at, last_manual_action_at, first_failed_at)
        if candidate is not None
    )

    mapped_status = IMPORT_STATUS_MAP.get(status, status)
    if status in IMPORT_STATUS_MAP:
        next_retry_at = None
        last_retry_interval = None
    else:
        next_retry_at = (
            parse_datetime(record.get("next_retry_at"), "next_retry_at")
            if record.get("next_retry_at")
            else None
        )
        last_retry_interval = record.get("last_retry_interval")

    return {
        "id": identifier,
        "event_id": event_id,
        "event_type": record.get("event_type"),
        "schema_version": record.get("schema_version"),
        "correlation_id": record.get("correlation_id"),
        "producer": record.get("producer"),
        "source_topic": record.get("source_topic"),
        "source_partition": record.get("source_partition"),
        "source_offset": record.get("source_offset"),
        "kafka_key": record.get("kafka_key"),
        "shift_id": record.get("shift_id"),
        "external_store_id": record.get("external_store_id"),
        "external_client_id": record.get("external_client_id"),
        "payload": payload,
        "error_type": error_type,
        "error_code": str(error_code),
        "error_message": record.get("error_message"),
        "status": mapped_status,
        "attempt_count": int(record.get("attempt_count") or 0),
        "max_attempts": int(record.get("max_attempts") or 3),
        "first_failed_at": first_failed_at,
        "last_failed_at": last_failed_at,
        "next_retry_at": next_retry_at,
        "last_retry_interval": last_retry_interval,
        "resolved_at": (
            parse_datetime(record.get("resolved_at"), "resolved_at")
            if record.get("resolved_at")
            else None
        ),
        "resolved_by": record.get("resolved_by"),
        "consumer_service": consumer_service,
        "last_manual_action": record.get("last_manual_action"),
        "last_manual_action_by": record.get("last_manual_action_by"),
        "last_manual_action_at": last_manual_action_at,
        "last_manual_comment": record.get("last_manual_comment"),
        "created_at": created_at,
        "updated_at": updated_at,
    }


def checksum(event_ids: list[str]) -> str:
    joined = "\n".join(sorted(event_ids)).encode("utf-8")
    return hashlib.sha256(joined).hexdigest()


def validate_records(
    records: list[dict[str, Any]],
    service: str,
    *,
    allow_invalid: bool,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    valid: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    for index, record in enumerate(records, 1):
        try:
            valid.append(transform_record(record, service))
        except Exception as exc:  # noqa: BLE001 - every validation error is reported.
            errors.append({"index": index, "reason": str(exc)})
    if errors and not allow_invalid:
        raise ValueError(
            f"{len(errors)} invalid records; rerun with --allow-invalid to import valid records only"
        )
    return valid, errors


def run_import(
    *,
    service: str,
    path: Path,
    dry_run: bool = False,
    allow_invalid: bool = False,
    batch_size: int | None = None,
) -> dict[str, Any]:
    batch_size = batch_size or settings.problem_event_import_batch_size
    records = load_store(path)
    valid, errors = validate_records(records, service, allow_invalid=allow_invalid)
    before = problem_event_store.status_counts()
    existing = problem_event_store.existing_event_ids([record["event_id"] for record in valid])
    duplicates_in_file = len(valid) - len({record["event_id"] for record in valid})
    duplicates = len([record for record in valid if record["event_id"] in existing]) + duplicates_in_file

    unique_new: list[dict[str, Any]] = []
    seen: set[str] = set()
    for record in valid:
        if record["event_id"] in existing or record["event_id"] in seen:
            continue
        seen.add(record["event_id"])
        unique_new.append(record)

    imported = 0
    if not dry_run:
        for start in range(0, len(unique_new), batch_size):
            imported += problem_event_store.insert_imported_problem_events(
                unique_new[start : start + batch_size]
            )
    after = problem_event_store.status_counts() if not dry_run else before

    report = {
        "service": service,
        "path": str(path),
        "dry_run": dry_run,
        "total": len(records),
        "valid": len(valid),
        "imported": imported,
        "would_import": 0 if dry_run else imported,
        "duplicates": duplicates,
        "invalid": len(errors),
        "status_counts_before": before,
        "status_counts_after": after,
        "checksum_sha256": checksum([record["event_id"] for record in valid]),
        "errors": errors,
    }
    if dry_run:
        report["would_import"] = len(unique_new)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Import the legacy JSON problem event store.")
    parser.add_argument("--service", required=True, choices=["OMS3", "OMS4"])
    parser.add_argument("--path", required=True, type=Path)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--allow-invalid", action="store_true")
    parser.add_argument("--batch-size", type=int, default=None)
    args = parser.parse_args()
    try:
        report = run_import(
            service=args.service,
            path=args.path,
            dry_run=args.dry_run,
            allow_invalid=args.allow_invalid,
            batch_size=args.batch_size,
        )
    except Exception as exc:  # noqa: BLE001 - CLI reports the failure and exits non-zero.
        logger.exception("Problem event import failed")
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1) from exc
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
