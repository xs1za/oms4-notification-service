from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import logging
import re
import secrets
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from prometheus_client import Counter
from psycopg.types.json import Jsonb

from app.channel_storage import channel_storage, sha256_hex, utcnow
from app.notification_settings import get_notification_setting_int
from app.problem_events import METRICS_REGISTRY, EventProcessingError, register_problem_event
from app.settings import settings
from app.stats import resolve_channels_in_tx

logger = logging.getLogger(__name__)

MIGRATION_PATH = Path(__file__).with_name("migrations") / "004_offer_delivery.sql"

SUPPORTED_EVENT_TYPES = {
    "operations.offer.delivery_requested",
    "operations.offer.viewed",
    "operations.offer.won",
    "operations.offer.declined",
    "operations.offer.lost",
}
RESPONSE_EVENT_TYPES = {
    "operations.offer.viewed": "viewed",
    "operations.offer.won": "accepted",
    "operations.offer.declined": "declined",
}
FORBIDDEN_URL_KEYS = {
    "offer_url",
    "capability_url",
    "delivery_url",
    "delivery_link",
    "offer_link",
    "capability",
}
CAPABILITY_URL_PATTERN = re.compile(r"shift-offers/|shift_offers/", re.IGNORECASE)

notification_attempt_total = Counter(
    "oms4_notification_attempt_total",
    "Notification attempt transitions by channel and status.",
    ["channel", "status"],
    registry=METRICS_REGISTRY,
)
offer_notification_failed_total = Counter(
    "oms4_offer_notification_failed_total",
    "Offer notifications that failed or expired by reason.",
    ["reason"],
    registry=METRICS_REGISTRY,
)
offer_response_unattributed_total = Counter(
    "oms4_offer_response_unattributed_total",
    "Offer responses attributed as in_app_unattributed.",
    registry=METRICS_REGISTRY,
)


class OfferContractError(EventProcessingError):
    pass


class OfferGapError(RuntimeError):
    pass


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_datetime(value: Any, field: str) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise OfferContractError("contract", "required_field_missing", f"{field} is required")
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise OfferContractError("contract", "invalid_datetime", f"{field} must be RFC 3339") from exc
    return _as_utc(parsed)


def _decode_offer_url_key(raw: str) -> bytes:
    value = raw.strip()
    if not value:
        raise RuntimeError("OFFER_URL_ENCRYPTION_KEY is not configured")
    candidates: list[bytes] = []
    padded = value + "=" * (-len(value) % 4)
    for decoder in (base64.urlsafe_b64decode, base64.b64decode):
        try:
            candidates.append(decoder(padded.encode("ascii")))
        except (ValueError, binascii.Error, UnicodeEncodeError):
            pass
    if len(value) == 64:
        try:
            candidates.append(bytes.fromhex(value))
        except ValueError:
            pass
    raw_bytes = value.encode("utf-8")
    if len(raw_bytes) == 32:
        candidates.append(raw_bytes)
    for candidate in candidates:
        if len(candidate) == 32:
            return candidate
    raise RuntimeError("OFFER_URL_ENCRYPTION_KEY must encode 32 bytes")


def _offer_url_key() -> bytes:
    raw = (settings.offer_url_encryption_key or settings.notification_encryption_key).strip()
    return _decode_offer_url_key(raw)


def _offer_url_keys() -> list[bytes]:
    raw_current = (settings.offer_url_encryption_key or settings.notification_encryption_key).strip()
    raw_previous = settings.offer_url_encryption_key_previous.strip()
    keys: list[bytes] = []
    for raw in (raw_current, raw_previous):
        if not raw:
            continue
        key = _decode_offer_url_key(raw)
        if key not in keys:
            keys.append(key)
    if not keys:
        raise RuntimeError("OFFER_URL_ENCRYPTION_KEY is not configured")
    return keys


def encrypt_offer_url(value: str) -> str:
    import os

    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    nonce = os.urandom(12)
    ciphertext = AESGCM(_offer_url_key()).encrypt(nonce, value.encode("utf-8"), None)
    return base64.urlsafe_b64encode(nonce + ciphertext).decode("ascii")


def decrypt_offer_url(token: str) -> str:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    raw = base64.urlsafe_b64decode(token.encode("ascii"))
    if len(raw) < 29:
        raise ValueError("Encrypted offer URL is too short")
    nonce, ciphertext = raw[:12], raw[12:]
    last_error: Exception | None = None
    for key in _offer_url_keys():
        try:
            return AESGCM(key).decrypt(nonce, ciphertext, None).decode("utf-8")
        except Exception as exc:  # noqa: BLE001 - try the previous key during rotation.
            last_error = exc
    raise ValueError("Encrypted offer URL cannot be decrypted with configured keys") from last_error


def new_tracking_token() -> str:
    """Return a cryptographically random tracking token for one attempt."""
    return secrets.token_urlsafe(32)


def tracking_token_hash(token: str) -> str:
    return sha256_hex(token)


def encrypt_tracking_token(token: str) -> str:
    return encrypt_offer_url(token)


def decrypt_tracking_token(token: str) -> str:
    return decrypt_offer_url(token)


def _legacy_tracking_token(attempt_id: UUID | str, key: bytes) -> str:
    digest = hmac.new(
        key,
        b"offer-link:" + str(attempt_id).encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def tracking_token_for_attempt(attempt_id: UUID | str) -> str:
    """Legacy deterministic token for attempts created before migration 004.

    New attempts receive a random token from ``new_tracking_token``; the token is
    stored encrypted in ``tracking_token_encrypted`` and only its SHA-256 hash is
    indexed. This function remains for backward compatibility with old rows.
    """
    return _legacy_tracking_token(attempt_id, _offer_url_key())


def tracking_token_hash_for_attempt(attempt_id: UUID | str) -> str:
    return sha256_hex(tracking_token_for_attempt(attempt_id))


def resolve_tracking_token(row: Any) -> str:
    """Resolve the tracking token for an attempt row (new or legacy format)."""
    encrypted = row.get("tracking_token_encrypted") if hasattr(row, "get") else None
    if encrypted:
        return decrypt_tracking_token(str(encrypted))
    attempt_id = row.get("id") if hasattr(row, "get") else None
    if attempt_id is None:
        raise ValueError("Attempt id is required to resolve a legacy tracking token")
    expected_hash = row.get("tracking_token_hash") if hasattr(row, "get") else None
    for key in _offer_url_keys():
        candidate = _legacy_tracking_token(attempt_id, key)
        if not expected_hash or sha256_hex(candidate) == str(expected_hash):
            return candidate
    return tracking_token_for_attempt(attempt_id)


def _contains_capability_field(value: Any, path: str = "") -> str | None:
    if isinstance(value, dict):
        for key, child in value.items():
            key_text = str(key)
            normalized = key_text.strip().lower()
            child_path = f"{path}.{key_text}" if path else key_text
            if normalized in FORBIDDEN_URL_KEYS or (
                "url" in normalized and ("offer" in normalized or "capability" in normalized or "delivery" in normalized)
            ):
                return child_path
            found = _contains_capability_field(child, child_path)
            if found:
                return found
    elif isinstance(value, list):
        for index, child in enumerate(value):
            found = _contains_capability_field(child, f"{path}[{index}]")
            if found:
                return found
    elif isinstance(value, str):
        if CAPABILITY_URL_PATTERN.search(value):
            return path or "payload"
    return None


def sanitize_offer_payload(value: Any) -> Any:
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, child in value.items():
            normalized = str(key).strip().lower()
            if normalized in FORBIDDEN_URL_KEYS or (
                "url" in normalized and ("offer" in normalized or "capability" in normalized or "delivery" in normalized)
            ):
                continue
            cleaned[str(key)] = sanitize_offer_payload(child)
        return cleaned
    if isinstance(value, list):
        return [sanitize_offer_payload(item) for item in value]
    if isinstance(value, str):
        if CAPABILITY_URL_PATTERN.search(value):
            return "[redacted]"
        if "track=" in value:
            return re.sub(r"track=[^&\s]+", "track=[redacted]", value)
        return value
    return value


def validate_offer_envelope(event: Any) -> dict[str, Any]:
    if not isinstance(event, dict):
        raise OfferContractError("contract", "malformed_event", "Event must be an object")
    event_id = event.get("event_id")
    if not isinstance(event_id, str) or not event_id.strip():
        raise OfferContractError("contract", "required_field_missing", "event_id is required")
    event_type = event.get("event_type")
    if event_type not in SUPPORTED_EVENT_TYPES:
        raise OfferContractError("contract", "unsupported_event_type", "Unsupported offer event_type")
    schema_version = event.get("schema_version")
    if isinstance(schema_version, bool) or schema_version != 1:
        raise OfferContractError("contract", "unsupported_schema_version", "Unsupported schema_version")
    occurred_at = _parse_datetime(event.get("occurred_at"), "occurred_at")
    aggregate_id = event.get("aggregate_id")
    if not isinstance(aggregate_id, str) or not aggregate_id.strip():
        raise OfferContractError("contract", "required_field_missing", "aggregate_id is required")
    version = event.get("aggregate_version")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise OfferContractError("contract", "invalid_aggregate_version", "aggregate_version must be a positive integer")
    payload = event.get("payload")
    if not isinstance(payload, dict):
        raise OfferContractError("contract", "malformed_payload", "payload must be an object")
    leaked_field = _contains_capability_field(payload)
    if leaked_field:
        raise OfferContractError(
            "contract",
            "capability_url_in_payload",
            f"Offer payload must not contain capability URL field: {leaked_field}",
        )
    return {
        "event_id": event_id.strip(),
        "event_type": event_type,
        "schema_version": 1,
        "occurred_at": occurred_at,
        "aggregate_id": aggregate_id.strip(),
        "aggregate_version": version,
        "payload": sanitize_offer_payload(payload),
    }


def _parse_uuid(value: Any, field: str) -> UUID:
    if value is None or isinstance(value, bool) or not str(value).strip():
        raise OfferContractError("contract", "required_field_missing", f"{field} is required")
    text = str(value).strip()
    try:
        return UUID(text)
    except (ValueError, AttributeError, TypeError):
        # OMS5 normally uses UUIDs; deterministic uuid5 keeps unique DB keys for opaque ids.
        return uuid5(NAMESPACE_URL, text)


def _parse_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or value is None:
        raise OfferContractError("contract", "required_field_missing", f"{field} is required")
    try:
        parsed = int(str(value))
    except (TypeError, ValueError) as exc:
        raise OfferContractError("contract", "invalid_identifier", f"{field} must be an integer") from exc
    return parsed


def _command_for_attempt(attempt_id: UUID | str, notification_id: UUID | str, channel_code: str) -> dict[str, Any]:
    return {
        "attempt_id": str(attempt_id),
        "notification_id": str(notification_id),
        "channel_code": channel_code,
        "command_type": f"channel.{channel_code}.send",
    }


class OfferDeliveryStorage:
    @staticmethod
    def connection():
        return channel_storage.connection()

    def migrate(self) -> None:
        with self.connection() as connection:
            with connection.transaction():
                connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('oms4.offer_delivery.migrate'))"
                )
                connection.execute(MIGRATION_PATH.read_text(encoding="utf-8"))

    # --- inbox / events -------------------------------------------------------------
    @staticmethod
    def _update_inbox(
        connection,
        event_id: str,
        *,
        status: str,
        attempts: int,
        last_error: str | None,
        now: datetime,
        processed: bool,
    ) -> None:
        connection.execute(
            """
            UPDATE offer_event_inbox
            SET status = %s, attempts = %s, last_error = %s,
                processed_at = CASE WHEN %s THEN %s ELSE processed_at END
            WHERE event_id = %s
            """,
            (status, attempts, last_error, processed, now, event_id),
        )

    def _last_applied_version(self, connection, aggregate_id: str, event_id: str) -> int | None:
        row = connection.execute(
            """
            SELECT max(aggregate_version) AS max_version
            FROM offer_event_inbox
            WHERE aggregate_id = %s AND event_id <> %s
              AND status = 'processed'
            """,
            (aggregate_id, event_id),
        ).fetchone()
        if row is None or row["max_version"] is None:
            return None
        return int(row["max_version"])

    def _record_contract_error(
        self,
        raw_event: Any,
        error: OfferContractError,
        metadata: dict[str, Any] | None,
        now: datetime,
    ) -> str:
        sanitized_event = sanitize_offer_payload(raw_event) if isinstance(raw_event, dict) else {}
        raw_event_id = raw_event.get("event_id") if isinstance(raw_event, dict) else None
        event_id = (
            str(raw_event_id).strip()
            if raw_event_id not in (None, "")
            else "contract-" + sha256_hex(json.dumps(sanitized_event, sort_keys=True, default=str))[:24]
        )
        event_type = str(raw_event.get("event_type") or "unknown") if isinstance(raw_event, dict) else "unknown"
        aggregate_id = str(raw_event.get("aggregate_id") or "") if isinstance(raw_event, dict) else ""
        version = raw_event.get("aggregate_version") if isinstance(raw_event, dict) else None
        if isinstance(version, bool) or not isinstance(version, int):
            version = None
        safe_payload = (
            sanitized_event.get("payload")
            if isinstance(sanitized_event, dict) and isinstance(sanitized_event.get("payload"), dict)
            else {}
        )
        try:
            with self.connection() as connection:
                with connection.transaction():
                    connection.execute(
                        """
                        INSERT INTO offer_event_inbox (
                            event_id, event_type, aggregate_id, aggregate_version, payload,
                            status, attempts, last_error, received_at, processed_at
                        ) VALUES (%s, %s, %s, %s, %s, 'failed', 1, %s, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING
                        """,
                        (
                            event_id,
                            event_type,
                            aggregate_id or None,
                            version,
                            Jsonb(safe_payload),
                            error.error_code,
                            now,
                            now,
                        ),
                    )
        except Exception:  # noqa: BLE001 - problem event is still registered below.
            logger.exception("Failed to store rejected offer event in inbox", extra={"event_id": event_id})
        problem_event = sanitized_event if isinstance(sanitized_event, dict) else {}
        problem_event.setdefault("event_id", event_id)
        try:
            register_problem_event(problem_event, error, settings.service_name, metadata)
        except Exception:  # noqa: BLE001 - consumer must not crash on problem event failure.
            logger.exception("Failed to register offer contract problem event", extra={"event_id": event_id})
        logger.warning(
            "Rejected offer event as contract error",
            extra={"event_id": event_id, "error_code": error.error_code},
        )
        return "failed"

    def process_event(
        self,
        event: Any,
        metadata: dict[str, Any] | None = None,
        *,
        now: datetime | None = None,
        publisher=None,
    ) -> str:
        moment = now or utcnow()
        try:
            envelope = validate_offer_envelope(event)
        except OfferContractError as exc:
            if isinstance(exc, OfferContractError) and exc.error_code == "capability_url_in_payload":
                return self._record_contract_error(event, exc, metadata, moment)
            return self._record_contract_error(event, exc, metadata, moment)

        event_id = envelope["event_id"]
        aggregate_id = envelope["aggregate_id"]
        version = envelope["aggregate_version"]
        result = "processed"
        commands: list[tuple[str, dict[str, Any]]] = []
        gap_retry = False
        problem: tuple[dict[str, Any], EventProcessingError] | None = None
        stored_payload = Jsonb(sanitize_offer_payload(event.get("payload", {})))

        with self.connection() as connection:
            with connection.transaction():
                inserted = connection.execute(
                    """
                    INSERT INTO offer_event_inbox (
                        event_id, event_type, aggregate_id, aggregate_version, payload,
                        status, attempts, received_at
                    ) VALUES (%s, %s, %s, %s, %s, 'received', 0, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (
                        event_id,
                        envelope["event_type"],
                        aggregate_id,
                        version,
                        stored_payload,
                        moment,
                    ),
                ).fetchone()
                if inserted is None:
                    existing = connection.execute(
                        "SELECT * FROM offer_event_inbox WHERE event_id = %s FOR UPDATE",
                        (event_id,),
                    ).fetchone()
                    if (
                        existing is None
                        or existing.get("status") != "received"
                        or existing.get("last_error") != "aggregate_version_gap"
                    ):
                        return "duplicate"
                    attempts_before = int(existing.get("attempts") or 0)
                else:
                    attempts_before = 0

                last_version = self._last_applied_version(connection, aggregate_id, event_id)
                if last_version is not None and version < last_version:
                    self._update_inbox(
                        connection,
                        event_id,
                        status="processed",
                        attempts=attempts_before + 1,
                        last_error="stale",
                        now=moment,
                        processed=True,
                    )
                    result = "stale"
                elif (last_version is None and version > 1) or (
                    last_version is not None and version > last_version + 1
                ):
                    new_attempts = attempts_before + 1
                    if new_attempts >= max(1, settings.offer_consumer_max_attempts):
                        self._update_inbox(
                            connection,
                            event_id,
                            status="failed",
                            attempts=new_attempts,
                            last_error="aggregate_version_gap",
                            now=moment,
                            processed=True,
                        )
                        problem = (
                            sanitize_offer_payload(event),
                            OfferContractError(
                                "technical",
                                "aggregate_version_gap",
                                "Offer event aggregate_version gap was not resolved",
                            ),
                        )
                        result = "failed"
                    else:
                        self._update_inbox(
                            connection,
                            event_id,
                            status="received",
                            attempts=new_attempts,
                            last_error="aggregate_version_gap",
                            now=moment,
                            processed=False,
                        )
                        gap_retry = True
                        result = "gap_retry"
                else:
                    try:
                        outcome = self._apply_event(
                            connection,
                            envelope=envelope,
                            now=moment,
                        )
                    except OfferContractError as exc:
                        self._update_inbox(
                            connection,
                            event_id,
                            status="failed",
                            attempts=attempts_before + 1,
                            last_error=exc.error_code,
                            now=moment,
                            processed=True,
                        )
                        problem = (sanitize_offer_payload(event), exc)
                        result = "failed"
                    else:
                        result = outcome.get("result", "processed")
                        commands = outcome.get("commands", [])
                        inbox_status = "processed"
                        if result == "conflict":
                            inbox_status = "conflict"
                        self._update_inbox(
                            connection,
                            event_id,
                            status=inbox_status,
                            attempts=attempts_before + 1,
                            last_error=outcome.get("last_error"),
                            now=moment,
                            processed=True,
                        )

        if gap_retry:
            raise OfferGapError("Offer event aggregate_version gap")
        if problem is not None:
            problem_event, problem_error = problem
            try:
                register_problem_event(problem_event, problem_error, settings.service_name, metadata)
            except Exception:  # noqa: BLE001 - event is already persisted in inbox.
                logger.exception("Failed to register offer problem event", extra={"event_id": event_id})
        if commands:
            self._publish_commands(commands, publisher=publisher)
        logger.info(
            "Processed offer event",
            extra={
                "event_id": event_id,
                "result": result,
            },
        )
        return result

    def _publish_commands(
        self,
        commands: list[tuple[str, dict[str, Any]]],
        *,
        publisher=None,
    ) -> None:
        from app.rabbitmq import publish_channel_command

        publish = publisher or publish_channel_command
        for channel_code, command in commands:
            try:
                publish(channel_code, command)
            except Exception:  # noqa: BLE001 - reconciler republishes queued attempts later.
                logger.warning(
                    "Failed to publish channel send command; attempt remains queued",
                    extra={
                        "error_code": "publish_failed",
                        "attempt_count": 1,
                        "attempt_id": command.get("attempt_id"),
                        "queue": f"oms4.channel.{channel_code}.send",
                        "routing_key": f"channel.{channel_code}.send",
                    },
                )

    # --- applying events ------------------------------------------------------------
    def _apply_event(self, connection, *, envelope: dict[str, Any], now: datetime) -> dict[str, Any]:
        event_type = envelope["event_type"]
        if event_type == "operations.offer.delivery_requested":
            return self._apply_delivery_requested(connection, envelope=envelope, now=now)
        if event_type in RESPONSE_EVENT_TYPES:
            return self._apply_response_event(connection, envelope=envelope, now=now)
        if event_type == "operations.offer.lost":
            return self._apply_lost(connection, envelope=envelope, now=now)
        raise OfferContractError("contract", "unsupported_event_type", "Unsupported offer event_type")

    def _mark_stats_dirty(self, connection, person_id: int, channel_code: str, now: datetime) -> None:
        connection.execute(
            """
            INSERT INTO person_channel_stats (
                person_id, channel_code, window_days, delivered_count, responded_count,
                response_rate, median_response_seconds, speed_score, score,
                calculated_at, last_backup_at
            ) VALUES (%s, %s, %s, 0, 0, 0, NULL, 0, 0, NULL, NULL)
            ON CONFLICT (person_id, channel_code) DO UPDATE
            SET calculated_at = NULL
            """,
            (
                person_id,
                channel_code,
                get_notification_setting_int("NOTIFICATION_STATS_WINDOW_DAYS"),
            ),
        )

    def _touch_last_backup(self, connection, person_id: int, channel_code: str, now: datetime) -> None:
        connection.execute(
            """
            INSERT INTO person_channel_stats (
                person_id, channel_code, window_days, delivered_count, responded_count,
                response_rate, median_response_seconds, speed_score, score,
                calculated_at, last_backup_at
            ) VALUES (%s, %s, %s, 0, 0, 0, NULL, 0, 0, NULL, %s)
            ON CONFLICT (person_id, channel_code) DO UPDATE
            SET last_backup_at = EXCLUDED.last_backup_at
            """,
            (
                person_id,
                channel_code,
                get_notification_setting_int("NOTIFICATION_STATS_WINDOW_DAYS"),
                now,
            ),
        )

    def _create_attempt(
        self,
        connection,
        *,
        notification_id: UUID | str,
        channel_code: str,
        binding_id: UUID | str | None,
        now: datetime,
    ) -> dict[str, Any] | None:
        attempt_id = uuid4()
        token = new_tracking_token()
        token_hash = tracking_token_hash(token)
        token_encrypted = encrypt_tracking_token(token)
        row = connection.execute(
            """
            INSERT INTO notification_attempts (
                id, notification_id, channel_code, binding_id, attempt_no,
                tracking_token_hash, tracking_token_encrypted, status, send_count, queued_at
            ) VALUES (%s, %s, %s, %s, 1, %s, %s, 'queued', 0, %s)
            ON CONFLICT (notification_id, channel_code, attempt_no) DO NOTHING
            RETURNING *
            """,
            (
                attempt_id,
                notification_id,
                channel_code,
                binding_id,
                token_hash,
                token_encrypted,
                now,
            ),
        ).fetchone()
        if row is None:
            return None
        notification_attempt_total.labels(channel=channel_code, status="queued").inc()
        return row

    def _active_binding_id(self, connection, person_id: int, channel_code: str) -> UUID | None:
        row = connection.execute(
            """
            SELECT id FROM person_channel_bindings
            WHERE person_id = %s AND channel_code = %s AND status = 'active'
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (person_id, channel_code),
        ).fetchone()
        return row["id"] if row else None

    def _apply_delivery_requested(self, connection, *, envelope: dict[str, Any], now: datetime) -> dict[str, Any]:
        payload = envelope["payload"]
        offer_id = _parse_uuid(payload.get("offer_id"), "offer_id")
        event_uuid = _parse_uuid(envelope["event_id"], "event_id")
        person_id = _parse_int(payload.get("person_id"), "person_id")
        shift_id = str(payload.get("shift_id") or "").strip()
        performer_id = str(payload.get("performer_id") or "").strip()
        if not shift_id or not performer_id:
            raise OfferContractError("contract", "required_field_missing", "shift_id and performer_id are required")
        expires_at = _parse_datetime(payload.get("expires_at"), "expires_at")
        template_code = str(payload.get("template_code") or "offer.invitation.v1").strip()
        notification_id = uuid4()
        safe_payload = sanitize_offer_payload(payload)
        inserted = connection.execute(
            """
            INSERT INTO offer_notifications (
                id, event_id, offer_id, person_id, performer_id, shift_id, template_code,
                payload, offer_url_encrypted, expires_at, status, created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, 'queued', %s, %s)
            ON CONFLICT DO NOTHING
            RETURNING id
            """,
            (
                notification_id,
                event_uuid,
                offer_id,
                person_id,
                performer_id,
                shift_id,
                template_code,
                Jsonb(safe_payload),
                expires_at,
                now,
                now,
            ),
        ).fetchone()
        if inserted is None:
            return {"result": "processed"}

        connection.execute(
            """
            INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at)
            VALUES (%s, NULL, %s)
            ON CONFLICT (person_id) DO NOTHING
            """,
            (person_id, now),
        )
        connection.execute(
            "SELECT person_id FROM person_channel_preferences WHERE person_id = %s FOR UPDATE",
            (person_id,),
        )
        resolution = resolve_channels_in_tx(connection, person_id, now)
        primary = resolution.get("primary")
        backup = resolution.get("backup")
        fallback_order = list(resolution.get("fallback_order") or [])
        if not primary:
            connection.execute(
                """
                UPDATE offer_notifications
                SET status = 'failed', error_code = 'no_active_channel', updated_at = %s
                WHERE id = %s
                """,
                (now, notification_id),
            )
            offer_notification_failed_total.labels(reason="no_active_channel").inc()
            return {"result": "processed"}

        commands: list[tuple[str, dict[str, Any]]] = []
        created_channels: list[str] = []
        max_active_attempts = max(
            1,
            min(
                2,
                get_notification_setting_int("NOTIFICATION_MAX_ACTIVE_ATTEMPTS"),
            ),
        )
        if expires_at > now:
            ordered_candidates = [primary] + ([backup] if backup else [])
            for channel_code in ordered_candidates:
                if len(created_channels) >= max_active_attempts:
                    break
                binding_id = self._active_binding_id(connection, person_id, str(channel_code))
                if binding_id is None:
                    continue
                attempt = self._create_attempt(
                    connection,
                    notification_id=notification_id,
                    channel_code=str(channel_code),
                    binding_id=binding_id,
                    now=now,
                )
                if attempt is None:
                    continue
                created_channels.append(str(channel_code))
                commands.append(
                    (
                        str(channel_code),
                        _command_for_attempt(attempt["id"], notification_id, str(channel_code)),
                    )
                )
                if str(channel_code) == backup:
                    self._touch_last_backup(connection, person_id, str(channel_code), now)
        full_order = []
        for code in [primary, backup, *fallback_order]:
            if code and code not in full_order:
                full_order.append(str(code))
        safe_payload["channel_order"] = full_order
        connection.execute(
            """
            UPDATE offer_notifications
            SET payload = %s, updated_at = %s
            WHERE id = %s
            """,
            (Jsonb(safe_payload), now, notification_id),
        )
        if not created_channels:
            if expires_at <= now:
                self._expire_notification(connection, notification_id, now)
            else:
                # Binding may become inactive between channel resolution and attempt creation.
                connection.execute(
                    """
                    UPDATE offer_notifications
                    SET status = 'failed', error_code = 'no_active_channel', updated_at = %s
                    WHERE id = %s AND status = 'queued'
                    """,
                    (now, notification_id),
                )
                offer_notification_failed_total.labels(reason="no_active_channel").inc()
        return {"result": "processed", "commands": commands}

    def _apply_response_event(self, connection, *, envelope: dict[str, Any], now: datetime) -> dict[str, Any]:
        payload = envelope["payload"]
        offer_id = _parse_uuid(payload.get("offer_id"), "offer_id")
        responded_at = _parse_datetime(payload.get("responded_at"), "responded_at")
        response_type = RESPONSE_EVENT_TYPES[envelope["event_type"]]
        notification = connection.execute(
            "SELECT * FROM offer_notifications WHERE offer_id = %s FOR UPDATE",
            (offer_id,),
        ).fetchone()
        if notification is None:
            offer_response_unattributed_total.inc()
            return {"result": "processed"}
        first_response_at = _as_utc(notification.get("first_response_at"))
        if first_response_at is not None and responded_at >= first_response_at:
            return {"result": "processed"}
        connection.execute(
            """
            UPDATE offer_notifications
            SET first_response_at = %s, first_response_type = %s, updated_at = %s
            WHERE id = %s
            """,
            (responded_at, response_type, now, notification["id"]),
        )
        notification = dict(notification)
        notification["first_response_at"] = responded_at
        notification["first_response_type"] = response_type
        affected = self._attribute_response(connection, notification=notification, now=now)
        for channel_code in affected:
            self._mark_stats_dirty(connection, int(notification["person_id"]), channel_code, now)
        return {"result": "processed"}

    def _apply_lost(self, connection, *, envelope: dict[str, Any], now: datetime) -> dict[str, Any]:
        payload = envelope["payload"]
        offer_id = _parse_uuid(payload.get("offer_id"), "offer_id")
        notification = connection.execute(
            "SELECT * FROM offer_notifications WHERE offer_id = %s FOR UPDATE",
            (offer_id,),
        ).fetchone()
        if notification is None:
            return {"result": "processed"}
        status = str(notification["status"])
        if status in {"queued", "delivering", "delivered"}:
            connection.execute(
                """
                UPDATE offer_notifications
                SET status = 'cancelled', cancelled_at = coalesce(cancelled_at, %s), updated_at = %s
                WHERE id = %s
                """,
                (now, now, notification["id"]),
            )
        cancelled = connection.execute(
            """
            UPDATE notification_attempts
            SET status = 'cancelled', error_code = 'offer_lost',
                lease_owner = NULL, lease_expires_at = NULL
            WHERE notification_id = %s AND status = 'queued'
            RETURNING channel_code
            """,
            (notification["id"],),
        ).fetchall()
        for row in cancelled:
            notification_attempt_total.labels(channel=str(row["channel_code"]), status="cancelled").inc()
        return {"result": "processed"}

    # --- attribution -----------------------------------------------------------------
    def _attribute_response(
        self,
        connection,
        *,
        notification: dict[str, Any],
        now: datetime,
    ) -> set[str]:
        first_response_at = _as_utc(notification.get("first_response_at"))
        if first_response_at is None:
            return set()
        notification_id = notification["id"]
        person_id = int(notification["person_id"])
        response_type = notification.get("first_response_type")
        attempts = list(
            connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY id FOR UPDATE",
                (notification_id,),
            ).fetchall()
        )
        previous_attributed = {
            str(row["channel_code"])
            for row in attempts
            if row.get("responded_at") is not None or row.get("response_source") is not None
        }
        confirmed = [
            row
            for row in attempts
            if row.get("confirmed_at") is not None
            and _as_utc(row["confirmed_at"]) <= first_response_at
        ]
        winner: dict[str, Any] | None = None
        source = "in_app_unattributed"
        if confirmed:
            winner = min(
                confirmed,
                key=lambda row: (
                    _as_utc(row["confirmed_at"]),
                    _as_utc(row.get("first_clicked_at")) or datetime.max.replace(tzinfo=timezone.utc),
                    str(row["id"]),
                ),
            )
            source = "tracking_link"
        else:
            delivered = [
                row
                for row in attempts
                if row.get("status") in {"sent", "delivered"}
                and row.get("sent_at") is not None
                and _as_utc(row["sent_at"]) <= first_response_at
            ]
            if len(delivered) == 1:
                winner = delivered[0]
                source = "single_delivery_fallback"

        cleared_channels: set[str] = set()
        for row in attempts:
            if winner is not None and str(row["id"]) == str(winner["id"]):
                continue
            if row.get("responded_at") is not None or row.get("response_source") is not None or row.get("response_type") is not None:
                cleared_channels.add(str(row["channel_code"]))
                connection.execute(
                    """
                    UPDATE notification_attempts
                    SET responded_at = NULL, response_type = NULL, response_source = NULL
                    WHERE id = %s
                    """,
                    (row["id"],),
                )
        assigned_channels: set[str] = set()
        if winner is not None:
            connection.execute(
                """
                UPDATE notification_attempts
                SET response_source = %s, response_type = %s, responded_at = %s
                WHERE id = %s
                """,
                (source, response_type, first_response_at, winner["id"]),
            )
            assigned_channels.add(str(winner["channel_code"]))
        previous_source = notification.get("first_response_source")
        connection.execute(
            """
            UPDATE offer_notifications
            SET first_response_source = %s, updated_at = %s
            WHERE id = %s
            """,
            (source, now, notification_id),
        )
        notification["first_response_source"] = source
        if source == "in_app_unattributed" and previous_source != "in_app_unattributed":
            offer_response_unattributed_total.inc()
        changed_channels = cleared_channels | assigned_channels
        if previous_source != source and source == "in_app_unattributed":
            changed_channels |= {
                str(row["channel_code"])
                for row in attempts
                if row.get("status") in {"sent", "delivered"}
            }
        return changed_channels

    def confirm_tracking_link(
        self,
        token: str,
        *,
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        moment = now or utcnow()
        token_hash = sha256_hex(token)
        with self.connection() as connection:
            with connection.transaction():
                attempt = connection.execute(
                    "SELECT * FROM notification_attempts WHERE tracking_token_hash = %s FOR UPDATE",
                    (token_hash,),
                ).fetchone()
                if attempt is None:
                    return None
                confirmed_at = attempt.get("confirmed_at")
                if confirmed_at is None:
                    connection.execute(
                        "UPDATE notification_attempts SET confirmed_at = %s WHERE id = %s",
                        (moment, attempt["id"]),
                    )
                notification = connection.execute(
                    "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
                    (attempt["notification_id"],),
                ).fetchone()
                if notification is None:
                    return {"confirmed": True}
                self._mark_stats_dirty(
                    connection,
                    int(notification["person_id"]),
                    str(attempt["channel_code"]),
                    moment,
                )
                first_response_at = _as_utc(notification.get("first_response_at"))
                grace = timedelta(
                    seconds=max(
                        0,
                        get_notification_setting_int(
                            "NOTIFICATION_ATTRIBUTION_GRACE_SECONDS"
                        ),
                    )
                )
                if first_response_at is not None and moment <= first_response_at + grace:
                    affected = self._attribute_response(
                        connection,
                        notification=dict(notification),
                        now=moment,
                    )
                    for channel_code in affected:
                        self._mark_stats_dirty(
                            connection,
                            int(notification["person_id"]),
                            channel_code,
                            moment,
                        )
                return {"confirmed": True}

    # --- expiry / fallback ------------------------------------------------------------
    def _has_successful_delivery(self, connection, notification_id: UUID | str) -> bool:
        row = connection.execute(
            """
            SELECT 1 FROM notification_attempts
            WHERE notification_id = %s AND status IN ('sent', 'delivered')
            LIMIT 1
            """,
            (notification_id,),
        ).fetchone()
        return row is not None

    def _expire_notification(self, connection, notification_id: UUID | str, now: datetime) -> bool:
        notification = connection.execute(
            "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
            (notification_id,),
        ).fetchone()
        if notification is None:
            return False
        status = str(notification["status"])
        if status in {"failed", "expired", "cancelled"}:
            return False
        if self._has_successful_delivery(connection, notification_id):
            return False
        expires_at = _as_utc(notification.get("expires_at"))
        if expires_at is not None and expires_at > now:
            return False
        connection.execute(
            """
            UPDATE offer_notifications
            SET status = 'expired', error_code = 'offer_expired', updated_at = %s
            WHERE id = %s AND status IN ('queued', 'delivering')
            """,
            (now, notification_id),
        )
        cancelled = connection.execute(
            """
            UPDATE notification_attempts
            SET status = 'cancelled', error_code = 'offer_expired',
                lease_owner = NULL, lease_expires_at = NULL
            WHERE notification_id = %s AND status = 'queued'
            RETURNING channel_code
            """,
            (notification_id,),
        ).fetchall()
        for row in cancelled:
            notification_attempt_total.labels(channel=str(row["channel_code"]), status="cancelled").inc()
        offer_notification_failed_total.labels(reason="offer_expired").inc()
        return True

    def launch_next_channel(
        self,
        connection,
        notification_id: UUID | str,
        *,
        now: datetime,
    ) -> dict[str, Any] | None:
        notification = connection.execute(
            "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
            (notification_id,),
        ).fetchone()
        if notification is None:
            return None
        connection.execute(
            """
            INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at)
            VALUES (%s, NULL, %s)
            ON CONFLICT (person_id) DO NOTHING
            """,
            (int(notification["person_id"]), now),
        )
        connection.execute(
            "SELECT person_id FROM person_channel_preferences WHERE person_id = %s FOR UPDATE",
            (int(notification["person_id"]),),
        )
        status = str(notification["status"])
        if status not in {"queued", "delivering"}:
            return None
        expires_at = _as_utc(notification.get("expires_at"))
        if expires_at is not None and expires_at <= now:
            self._expire_notification(connection, notification_id, now)
            return None
        if self._has_successful_delivery(connection, notification_id):
            return None
        attempts = list(
            connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY queued_at, id FOR UPDATE",
                (notification_id,),
            ).fetchall()
        )
        active_count = sum(1 for row in attempts if row["status"] in {"queued", "sending"})
        max_active_attempts = max(
            1,
            min(
                2,
                get_notification_setting_int("NOTIFICATION_MAX_ACTIVE_ATTEMPTS"),
            ),
        )
        if active_count >= max_active_attempts:
            return None
        used_channels = {str(row["channel_code"]) for row in attempts}
        order = list((notification.get("payload") or {}).get("channel_order") or [])
        candidate_channels = [str(code) for code in order if str(code) not in used_channels]
        binding_available = False
        for channel_code in order:
            code = str(channel_code)
            if code in used_channels:
                continue
            binding_id = self._active_binding_id(connection, int(notification["person_id"]), code)
            if binding_id is None:
                continue
            binding_available = True
            attempt = self._create_attempt(
                connection,
                notification_id=notification_id,
                channel_code=code,
                binding_id=binding_id,
                now=now,
            )
            if attempt is None:
                continue
            self._touch_last_backup(connection, int(notification["person_id"]), code, now)
            connection.execute(
                "UPDATE offer_notifications SET updated_at = %s WHERE id = %s",
                (now, notification_id),
            )
            return {
                "channel_code": code,
                "command": _command_for_attempt(attempt["id"], notification_id, code),
            }
        if active_count == 0:
            error_code = (
                "no_active_channel"
                if candidate_channels and not binding_available
                else "all_channels_failed"
            )
            connection.execute(
                """
                UPDATE offer_notifications
                SET status = 'failed', error_code = %s, updated_at = %s
                WHERE id = %s AND status IN ('queued', 'delivering')
                """,
                (error_code, now, notification_id),
            )
            offer_notification_failed_total.labels(reason=error_code).inc()
        return None

    def _finalize_attempt_sent(
        self,
        connection,
        attempt,
        *,
        provider_message_id: str | None,
        now: datetime,
    ) -> str:
        updated = connection.execute(
            """
            UPDATE notification_attempts
            SET status = 'sent', sent_at = %s, provider_message_id = %s,
                lease_owner = NULL, lease_expires_at = NULL, error_code = NULL
            WHERE id = %s AND status = 'sending'
            RETURNING id
            """,
            (now, provider_message_id, attempt["id"]),
        ).fetchone()
        if updated is None:
            return "lease_lost"
        notification_attempt_total.labels(
            channel=str(attempt["channel_code"]), status="sent"
        ).inc()
        notification = connection.execute(
            "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
            (attempt["notification_id"],),
        ).fetchone()
        if notification is not None:
            if notification["status"] in {"queued", "delivering", "delivered"}:
                connection.execute(
                    """
                    UPDATE offer_notifications
                    SET status = 'delivered',
                        first_delivered_at = coalesce(first_delivered_at, %s),
                        updated_at = %s
                    WHERE id = %s
                    """,
                    (now, now, notification["id"]),
                )
            self._mark_stats_dirty(
                connection,
                int(notification["person_id"]),
                str(attempt["channel_code"]),
                now,
            )
        return "sent"

    def record_attempt_sent(
        self,
        *,
        attempt_id: UUID | str,
        lease_owner: str,
        provider_message_id: str | None,
        now: datetime,
    ) -> str:
        with self.connection() as connection:
            with connection.transaction():
                attempt = connection.execute(
                    "SELECT * FROM notification_attempts WHERE id = %s FOR UPDATE",
                    (attempt_id,),
                ).fetchone()
                if attempt is None:
                    return "missing"
                if attempt.get("status") != "sending":
                    return "lease_lost"
                if attempt.get("lease_owner") != lease_owner:
                    lease_expires_at = _as_utc(attempt.get("lease_expires_at"))
                    if lease_expires_at is None or lease_expires_at > now:
                        return "lease_lost"
                    # The provider accepted the message after our lease expired.
                    # Persisting the fact prevents losing sent statistics.
                    logger.warning(
                        "Recording provider send after lease expiry",
                        extra={"attempt_count": 1},
                    )
                return self._finalize_attempt_sent(
                    connection,
                    attempt,
                    provider_message_id=provider_message_id,
                    now=now,
                )


offer_delivery_storage = OfferDeliveryStorage()


def process_offer_event(
    event: Any,
    metadata: dict[str, Any] | None = None,
    *,
    now: datetime | None = None,
    publisher=None,
) -> str:
    return offer_delivery_storage.process_event(event, metadata, now=now, publisher=publisher)


def handle_offer_event(event: dict[str, Any], metadata: dict[str, Any] | None = None) -> str:
    return process_offer_event(event, metadata)


def start_offer_consumer(stop_event) -> None:
    from app.kafka import consume_events

    offer_delivery_storage.migrate()
    consume_events(
        settings.kafka_offer_topic,
        settings.kafka_offer_group_id,
        handle_offer_event,
        stop_event=stop_event,
        auto_offset_reset=settings.kafka_offer_auto_offset_reset,
    )
