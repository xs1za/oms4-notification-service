from __future__ import annotations

import base64
import binascii
import hashlib
import logging
import math
import os
import secrets
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator
from uuid import UUID, uuid4

import psycopg
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from prometheus_client import Counter, Gauge
from psycopg.errors import UniqueViolation
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.notification_settings import (
    get_notification_setting_int,
    get_notification_setting_str,
    migrate_notification_settings,
)
from app.problem_events import METRICS_REGISTRY
from app.settings import settings

logger = logging.getLogger(__name__)

MIGRATION_PATH = Path(__file__).with_name("migrations") / "003_notification_channels.sql"

channel_binding_total = Gauge(
    "oms4_channel_binding_total",
    "Notification channel bindings by channel and status.",
    ["channel", "status"],
    registry=METRICS_REGISTRY,
)
telegram_webhook_lag_seconds = Gauge(
    "oms4_telegram_webhook_lag_seconds",
    "Age in seconds of the oldest unprocessed Telegram webhook update.",
    registry=METRICS_REGISTRY,
)
telegram_webhook_failed_total = Counter(
    "oms4_telegram_webhook_failed_total",
    "Terminal Telegram webhook processing failures.",
    ["reason"],
    registry=METRICS_REGISTRY,
)
performer_channel_sync_total = Counter(
    "oms4_performer_channel_sync_total",
    "Performer channel synchronization outcomes.",
    ["result"],
    registry=METRICS_REGISTRY,
)


class NotificationChannelError(Exception):
    status_code = 400
    code = "channel_error"
    message = "Notification channel error"

    def __init__(self, message: str | None = None) -> None:
        self.message = message or self.message
        super().__init__(self.message)


class UnknownChannel(NotificationChannelError):
    status_code = 422
    code = "unknown_channel"
    message = "Unknown notification channel"


class ChannelBindingNotFound(NotificationChannelError):
    status_code = 404
    code = "channel_binding_not_found"
    message = "Channel binding was not found"


class ChannelNotActive(NotificationChannelError):
    status_code = 409
    code = "channel_not_active"
    message = "Channel binding is not active"


class TelegramUnavailable(NotificationChannelError):
    status_code = 503
    code = "telegram_unavailable"
    message = "Telegram is unavailable"


class LinkNotFound(NotificationChannelError):
    status_code = 404
    code = "link_not_found"
    message = "Link was not found"


class LinkExpired(NotificationChannelError):
    status_code = 410
    code = "link_expired"
    message = "Link has expired"


class LinkNotReady(NotificationChannelError):
    status_code = 409
    code = "link_not_ready"
    message = "Link is not ready for confirmation"


class TelegramAlreadyLinked(NotificationChannelError):
    status_code = 409
    code = "telegram_already_linked"
    message = "Telegram is already linked"


class AddressAlreadyBound(NotificationChannelError):
    status_code = 409
    code = "address_already_bound"
    message = "Address is already bound"


class LinkRateLimited(NotificationChannelError):
    status_code = 429
    code = "link_rate_limited"
    message = "Too many Telegram link requests"

    def __init__(self, retry_after: int) -> None:
        super().__init__()
        self.retry_after = max(1, int(retry_after))


class WebhookStoreUnavailable(NotificationChannelError):
    status_code = 500
    code = "webhook_store_unavailable"
    message = "Webhook store is unavailable"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def utc_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def normalize_email(value: str) -> str:
    return value.strip().lower()


def normalize_telegram_chat_id(value: Any) -> str:
    text = str(value).strip()
    try:
        return str(int(text))
    except ValueError:
        return text


def normalize_channel_address(channel_code: str, value: Any) -> str:
    if channel_code == "email":
        return normalize_email(str(value))
    return normalize_telegram_chat_id(value)


def sha256_hex(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def address_hash(channel_code: str, normalized_address: str) -> str:
    return sha256_hex(normalized_address)


def _encryption_key() -> bytes:
    raw = settings.notification_encryption_key.strip()
    if not raw:
        raise RuntimeError("NOTIFICATION_ENCRYPTION_KEY is not configured")
    candidates: list[bytes] = []
    padded = raw + "=" * (-len(raw) % 4)
    for decoder in (base64.urlsafe_b64decode, base64.b64decode):
        try:
            candidates.append(decoder(padded.encode("ascii")))
        except (ValueError, binascii.Error, UnicodeEncodeError):
            pass
    if len(raw) == 64:
        try:
            candidates.append(bytes.fromhex(raw))
        except ValueError:
            pass
    raw_bytes = raw.encode("utf-8")
    if len(raw_bytes) == 32:
        candidates.append(raw_bytes)
    for candidate in candidates:
        if len(candidate) == 32:
            return candidate
    raise RuntimeError("NOTIFICATION_ENCRYPTION_KEY must encode 32 bytes")


def encrypt_value(value: str) -> str:
    nonce = os.urandom(12)
    ciphertext = AESGCM(_encryption_key()).encrypt(nonce, value.encode("utf-8"), None)
    return base64.urlsafe_b64encode(nonce + ciphertext).decode("ascii")


def decrypt_value(token: str) -> str:
    raw = base64.urlsafe_b64decode(token.encode("ascii"))
    if len(raw) < 29:
        raise ValueError("Encrypted value is too short")
    nonce, ciphertext = raw[:12], raw[12:]
    plaintext = AESGCM(_encryption_key()).decrypt(nonce, ciphertext, None)
    return plaintext.decode("utf-8")


def _as_float(value: Any) -> float | None:
    if value is None:
        return None
    return float(value)


def resolve_channels_from_rows(
    active_channels: list[dict[str, Any]],
    stats_by_channel: dict[str, dict[str, Any]],
    preferred_code: str | None,
    *,
    min_sample: int | None = None,
) -> dict[str, Any]:
    """Pure implementation of resolve_notification_channels(person_id, now)."""
    sample = (
        get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE")
        if min_sample is None
        else min_sample
    )
    if not active_channels:
        return {"primary": None, "backup": None, "fallback_order": []}
    ordered = sorted(active_channels, key=lambda item: (int(item["sort_order"]), str(item["code"])))
    codes = [str(item["code"]) for item in ordered]
    primary = preferred_code if preferred_code in codes else codes[0]
    candidates = [item for item in ordered if str(item["code"]) != primary]

    low_sample: list[tuple[Any, ...]] = []
    scored: list[tuple[Any, ...]] = []
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    for candidate in candidates:
        code = str(candidate["code"])
        sort_order = int(candidate["sort_order"])
        stats_row = stats_by_channel.get(code)
        delivered = int(stats_row.get("delivered_count") or 0) if stats_row else 0
        score = float(stats_row.get("score") or 0) if stats_row else 0.0
        last_backup_at = stats_row.get("last_backup_at") if stats_row else None
        if delivered < sample:
            last_key = (
                0,
                epoch,
            ) if last_backup_at is None else (1, last_backup_at.astimezone(timezone.utc))
            low_sample.append((delivered, last_key, sort_order, code))
        else:
            scored.append((-score, sort_order, code))
    low_sample.sort(key=lambda item: (item[0], item[1], item[2], item[3]))
    scored.sort()
    backup_order = [item[-1] for item in low_sample] + [item[-1] for item in scored]
    return {
        "primary": primary,
        "backup": backup_order[0] if backup_order else None,
        "fallback_order": backup_order[1:],
    }


def _status_priority(status: str) -> int:
    return {"active": 0, "pending": 1, "blocked": 2, "disabled": 3}.get(status, 4)


def _select_binding(bindings: list[dict[str, Any]]) -> dict[str, Any] | None:
    if not bindings:
        return None
    return sorted(
        bindings,
        key=lambda row: (
            _status_priority(row["status"]),
            -(row.get("updated_at") or row.get("created_at") or utcnow()).timestamp(),
        ),
    )[0]


def _mask_address(channel_code: str, binding: dict[str, Any] | None) -> str | None:
    if binding is None or binding.get("status") in {"pending", "not_bound"}:
        return None
    encrypted = binding.get("address_encrypted")
    if not encrypted:
        return None
    value = decrypt_value(str(encrypted))
    if channel_code == "email":
        local, _, domain = value.partition("@")
        return f"{local[:1]}***@{domain}"
    return f"чат {value[-4:]}"


def _stats_payload(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    delivered = int(row.get("delivered_count") or 0)
    if delivered <= 0:
        return None
    score = _as_float(row.get("score")) or 0.0
    if delivered < get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"):
        score = 0.5
    return {
        "delivered": delivered,
        "responded": int(row.get("responded_count") or 0),
        "response_rate": _as_float(row.get("response_rate")),
        "median_response_seconds": _as_float(row.get("median_response_seconds")),
        "score": score,
    }


class ChannelStorage:
    @contextmanager
    def connection(self) -> Iterator[psycopg.Connection]:
        with psycopg.connect(settings.database_url, row_factory=dict_row) as connection:
            yield connection

    def migrate(self) -> None:
        with self.connection() as connection:
            connection.execute(MIGRATION_PATH.read_text(encoding="utf-8"))
        migrate_notification_settings()

    def check(self) -> None:
        with self.connection() as connection:
            connection.execute("SELECT 1")

    def _load_resolution(
        self,
        connection: psycopg.Connection,
        person_id: int,
    ) -> dict[str, Any]:
        active_channels = connection.execute(
            """
            SELECT t.code, t.sort_order
            FROM person_channel_bindings b
            JOIN notification_channel_types t ON t.code = b.channel_code
            WHERE b.person_id = %s AND b.status = 'active' AND t.enabled
            ORDER BY t.sort_order, t.code
            """,
            (person_id,),
        ).fetchall()
        if not active_channels:
            return {"primary": None, "backup": None, "fallback_order": []}
        stats_rows = connection.execute(
            "SELECT * FROM person_channel_stats WHERE person_id = %s",
            (person_id,),
        ).fetchall()
        stats_by_channel = {str(row["channel_code"]): row for row in stats_rows}
        pref_row = connection.execute(
            "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
            (person_id,),
        ).fetchone()
        preferred = pref_row["preferred_channel_code"] if pref_row else None
        return resolve_channels_from_rows(active_channels, stats_by_channel, preferred)

    def resolve_notification_channels(
        self,
        person_id: int,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        del now  # selection uses the last persisted daily snapshot only
        with self.connection() as connection:
            return self._load_resolution(connection, person_id)

    def list_channels(self, person_id: int, now: datetime | None = None) -> dict[str, Any]:
        del now
        with self.connection() as connection:
            types = connection.execute(
                """
                SELECT code, display_name, enabled, sort_order
                FROM notification_channel_types
                WHERE enabled
                ORDER BY sort_order, code
                """
            ).fetchall()
            bindings = connection.execute(
                "SELECT * FROM person_channel_bindings WHERE person_id = %s",
                (person_id,),
            ).fetchall()
            pref_row = connection.execute(
                "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                (person_id,),
            ).fetchone()
            preferred = pref_row["preferred_channel_code"] if pref_row else None
            stats_rows = connection.execute(
                "SELECT * FROM person_channel_stats WHERE person_id = %s",
                (person_id,),
            ).fetchall()
            stats_by_channel = {str(row["channel_code"]): row for row in stats_rows}
            resolution = self._load_resolution(connection, person_id)

        bindings_by_channel: dict[str, list[dict[str, Any]]] = {}
        for binding in bindings:
            bindings_by_channel.setdefault(str(binding["channel_code"]), []).append(binding)

        rank_order: list[str] = []
        if resolution["primary"]:
            rank_order.append(str(resolution["primary"]))
            if resolution["backup"]:
                rank_order.append(str(resolution["backup"]))
            rank_order.extend(str(code) for code in resolution["fallback_order"])
        ranks = {code: index + 1 for index, code in enumerate(rank_order)}

        items: list[dict[str, Any]] = []
        for channel_type in types:
            code = str(channel_type["code"])
            binding = _select_binding(bindings_by_channel.get(code, []))
            binding_status = str(binding["status"]) if binding else "not_bound"
            is_active = binding is not None and binding_status == "active"
            is_preferred = bool(is_active and preferred == code)
            items.append(
                {
                    "channel_code": code,
                    "display_name": channel_type["display_name"],
                    "status": binding_status,
                    "is_preferred": is_preferred,
                    "address": _mask_address(code, binding),
                    "rank": ranks.get(code) if is_active else None,
                    "stats": _stats_payload(stats_by_channel.get(code)),
                }
            )
        return {"items": items}

    def set_preferred_channel(
        self,
        person_id: int,
        channel_code: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        with self.connection() as connection:
            with connection.transaction():
                channel = connection.execute(
                    "SELECT code FROM notification_channel_types WHERE code = %s",
                    (channel_code,),
                ).fetchone()
                if channel is None:
                    raise UnknownChannel()
                bindings = connection.execute(
                    "SELECT status FROM person_channel_bindings WHERE person_id = %s AND channel_code = %s",
                    (person_id, channel_code),
                ).fetchall()
                if not bindings:
                    raise ChannelBindingNotFound()
                binding = _select_binding(bindings)
                if binding is None or binding["status"] != "active":
                    raise ChannelNotActive()
                connection.execute(
                    """
                    INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at)
                    VALUES (%s, NULL, %s)
                    ON CONFLICT (person_id) DO NOTHING
                    """,
                    (person_id, moment),
                )
                connection.execute(
                    """
                    UPDATE person_channel_preferences
                    SET preferred_channel_code = %s, updated_at = %s
                    WHERE person_id = %s
                    """,
                    (channel_code, moment, person_id),
                )
        return {"preferred_channel_code": channel_code}

    def create_telegram_link(
        self,
        person_id: int,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        bot_token = settings.telegram_bot_token.strip()
        bot_username = (
            get_notification_setting_str("TELEGRAM_BOT_USERNAME").strip().lstrip("@")
        )
        if not bot_token or not bot_username:
            raise TelegramUnavailable()
        with self.connection() as connection:
            with connection.transaction():
                telegram = connection.execute(
                    "SELECT enabled FROM notification_channel_types WHERE code = 'telegram'"
                ).fetchone()
                if telegram is None or not telegram["enabled"]:
                    raise TelegramUnavailable()
                connection.execute("SELECT pg_advisory_xact_lock(%s)", (person_id,))
                window_start = moment - timedelta(seconds=60)
                limit_row = connection.execute(
                    """
                    SELECT count(*) AS request_count, min(created_at) AS oldest
                    FROM telegram_link_tokens
                    WHERE person_id = %s AND created_at > %s
                    """,
                    (person_id, window_start),
                ).fetchone()
                request_count = int(limit_row["request_count"] or 0)
                if request_count >= settings.telegram_link_rate_limit_per_minute:
                    oldest = limit_row["oldest"] or moment
                    retry_after = math.ceil(
                        (oldest + timedelta(seconds=60) - moment).total_seconds()
                    )
                    raise LinkRateLimited(max(1, retry_after))
                raw_token = secrets.token_urlsafe(32)
                link_id = uuid4()
                expires_at = moment + timedelta(
                    seconds=get_notification_setting_int("TELEGRAM_LINK_TTL_SECONDS")
                )
                connection.execute(
                    """
                    INSERT INTO telegram_link_tokens (
                        id, person_id, token_hash, status, expires_at, created_at
                    ) VALUES (%s, %s, %s, 'issued', %s, %s)
                    """,
                    (link_id, person_id, sha256_hex(raw_token), expires_at, moment),
                )
        return {
            "link_id": str(link_id),
            "deep_link": f"https://t.me/{bot_username}?start={raw_token}",
            "expires_at": utc_iso(expires_at),
        }

    def confirm_telegram_link(
        self,
        person_id: int,
        link_id: str,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        moment = now or utcnow()
        try:
            token_uuid = UUID(str(link_id))
        except (ValueError, AttributeError, TypeError) as exc:
            raise LinkNotFound() from exc
        with self.connection() as connection:
            try:
                with connection.transaction():
                    connection.execute("SELECT pg_advisory_xact_lock(%s)", (person_id,))
                    token = connection.execute(
                        "SELECT * FROM telegram_link_tokens WHERE id = %s FOR UPDATE",
                        (token_uuid,),
                    ).fetchone()
                    if token is None or int(token["person_id"]) != person_id:
                        raise LinkNotFound()
                    binding = None
                    if token.get("binding_id") is not None:
                        binding = connection.execute(
                            "SELECT * FROM person_channel_bindings WHERE id = %s FOR UPDATE",
                            (token["binding_id"],),
                        ).fetchone()
                    if token["status"] == "confirmed" and binding and binding["status"] == "active":
                        pref_row = connection.execute(
                            "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                            (person_id,),
                        ).fetchone()
                        return {
                            "channel_code": "telegram",
                            "status": "active",
                            "is_preferred": bool(
                                pref_row and pref_row["preferred_channel_code"] == "telegram"
                            ),
                        }
                    expires_at = token["expires_at"]
                    if expires_at is not None and expires_at <= moment:
                        raise LinkExpired()
                    if (
                        token["status"] != "chat_received"
                        or binding is None
                        or binding["status"] != "pending"
                    ):
                        raise LinkNotReady()
                    other_active = connection.execute(
                        """
                        SELECT 1 FROM person_channel_bindings
                        WHERE person_id = %s AND channel_code = 'telegram'
                          AND status = 'active' AND id <> %s
                        LIMIT 1
                        """,
                        (person_id, binding["id"]),
                    ).fetchone()
                    if other_active is not None:
                        raise TelegramAlreadyLinked()
                    conflict = connection.execute(
                        """
                        SELECT 1 FROM person_channel_bindings
                        WHERE channel_code = 'telegram' AND address_hash = %s
                          AND status IN ('active', 'pending') AND person_id <> %s
                        LIMIT 1
                        """,
                        (binding["address_hash"], person_id),
                    ).fetchone()
                    if conflict is not None:
                        raise AddressAlreadyBound()
                    connection.execute(
                        """
                        UPDATE person_channel_bindings
                        SET status = 'active', verified_at = %s, external_id = NULL, updated_at = %s
                        WHERE id = %s
                        """,
                        (moment, moment, binding["id"]),
                    )
                    connection.execute(
                        """
                        UPDATE telegram_link_tokens
                        SET status = 'confirmed', used_at = %s, confirmed_at = %s
                        WHERE id = %s
                        """,
                        (moment, moment, token_uuid),
                    )
                    pref_row = connection.execute(
                        "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                        (person_id,),
                    ).fetchone()
                    return {
                        "channel_code": "telegram",
                        "status": "active",
                        "is_preferred": bool(
                            pref_row and pref_row["preferred_channel_code"] == "telegram"
                        ),
                    }
            except UniqueViolation as exc:
                constraint = getattr(getattr(exc, "diag", None), "constraint_name", None)
                if constraint == "uq_person_channel_bindings_active":
                    raise TelegramAlreadyLinked() from exc
                raise AddressAlreadyBound() from exc

    def delete_telegram(self, person_id: int, now: datetime | None = None) -> None:
        moment = now or utcnow()
        with self.connection() as connection:
            with connection.transaction():
                connection.execute("SELECT pg_advisory_xact_lock(%s)", (person_id,))
                connection.execute(
                    """
                    UPDATE telegram_link_tokens
                    SET status = 'rejected', chat_id_encrypted = NULL, chat_id_hash = NULL
                    WHERE person_id = %s AND status IN ('issued', 'chat_received')
                    """,
                    (person_id,),
                )
                connection.execute(
                    """
                    UPDATE person_channel_bindings
                    SET status = 'disabled', address_encrypted = NULL, address_hash = NULL,
                        external_id = NULL, updated_at = %s
                    WHERE person_id = %s AND channel_code = 'telegram'
                      AND status IN ('active', 'pending')
                    """,
                    (moment, person_id),
                )
                connection.execute(
                    """
                    UPDATE person_channel_preferences
                    SET preferred_channel_code = NULL, updated_at = %s
                    WHERE person_id = %s AND preferred_channel_code = 'telegram'
                    """,
                    (moment, person_id),
                )

    # --- Telegram webhook inbox helpers -------------------------------------------------

    def store_webhook_update(
        self,
        *,
        update_id: int,
        payload: dict[str, Any],
        link_token_hash: str | None,
        chat_id_encrypted: str | None,
        chat_id_hash: str | None,
        now: datetime | None = None,
    ) -> bool:
        moment = now or utcnow()
        try:
            with self.connection() as connection:
                row = connection.execute(
                    """
                    INSERT INTO telegram_webhook_updates (
                        update_id, payload, link_token_hash, chat_id_encrypted, chat_id_hash,
                        status, attempts, received_at, available_at
                    ) VALUES (%s, %s, %s, %s, %s, 'received', 0, %s, %s)
                    ON CONFLICT (update_id) DO NOTHING
                    RETURNING update_id
                    """,
                    (
                        update_id,
                        Jsonb(payload),
                        link_token_hash,
                        chat_id_encrypted,
                        chat_id_hash,
                        moment,
                        moment,
                    ),
                ).fetchone()
                connection.commit()
                return row is not None
        except psycopg.Error as exc:
            raise WebhookStoreUnavailable() from exc

    def claim_webhook_updates(
        self,
        worker_id: str,
        *,
        now: datetime | None = None,
        batch_size: int | None = None,
    ) -> list[dict[str, Any]]:
        moment = now or utcnow()
        limit = batch_size or settings.telegram_webhook_batch_size
        lease_expires_at = moment + timedelta(seconds=settings.telegram_webhook_lease_seconds)
        with self.connection() as connection:
            with connection.transaction():
                candidates = connection.execute(
                    """
                    SELECT update_id
                    FROM telegram_webhook_updates
                    WHERE (status = 'received' AND available_at <= %s)
                       OR (status = 'processing' AND lease_expires_at <= %s)
                    ORDER BY available_at, update_id
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (moment, moment, limit),
                ).fetchall()
                ids = [int(row["update_id"]) for row in candidates]
                if not ids:
                    return []
                rows = connection.execute(
                    """
                    UPDATE telegram_webhook_updates
                    SET status = 'processing', processing_started_at = %s,
                        lease_owner = %s, lease_expires_at = %s,
                        attempts = attempts + 1
                    WHERE update_id = ANY(%s)
                    RETURNING *
                    """,
                    (moment, worker_id, lease_expires_at, ids),
                ).fetchall()
        return sorted(rows, key=lambda row: (row["available_at"], int(row["update_id"])))

    def lock_link_token_by_hash(
        self,
        connection: psycopg.Connection,
        token_hash: str,
    ) -> dict[str, Any] | None:
        return connection.execute(
            "SELECT * FROM telegram_link_tokens WHERE token_hash = %s FOR UPDATE",
            (token_hash,),
        ).fetchone()

    def reject_link_token(
        self,
        connection: psycopg.Connection,
        token_id: UUID,
    ) -> None:
        connection.execute(
            """
            UPDATE telegram_link_tokens
            SET status = 'rejected', chat_id_encrypted = NULL, chat_id_hash = NULL
            WHERE id = %s AND status IN ('issued', 'chat_received')
            """,
            (token_id,),
        )

    def expire_link_token(self, connection: psycopg.Connection, token_id: UUID) -> None:
        connection.execute(
            """
            UPDATE telegram_link_tokens
            SET status = 'expired', chat_id_encrypted = NULL, chat_id_hash = NULL
            WHERE id = %s AND status = 'issued'
            """,
            (token_id,),
        )

    def chat_bound_to_other_person(
        self,
        connection: psycopg.Connection,
        *,
        person_id: int,
        chat_hash: str,
    ) -> bool:
        row = connection.execute(
            """
            SELECT 1 FROM person_channel_bindings
            WHERE channel_code = 'telegram' AND address_hash = %s
              AND status IN ('active', 'pending') AND person_id <> %s
            LIMIT 1
            """,
            (chat_hash, person_id),
        ).fetchone()
        return row is not None

    def create_pending_telegram_binding(
        self,
        connection: psycopg.Connection,
        *,
        person_id: int,
        chat_id: str,
        chat_hash: str,
        now: datetime,
    ) -> UUID:
        binding_id = uuid4()
        connection.execute(
            """
            INSERT INTO person_channel_bindings (
                id, person_id, channel_code, address_encrypted, address_hash,
                external_id, status, created_at, updated_at
            ) VALUES (%s, %s, 'telegram', %s, %s, NULL, 'pending', %s, %s)
            """,
            (
                binding_id,
                person_id,
                encrypt_value(chat_id),
                chat_hash,
                now,
                now,
            ),
        )
        return binding_id

    def reserve_token_chat_received(
        self,
        connection: psycopg.Connection,
        *,
        token_id: UUID,
        binding_id: UUID,
    ) -> None:
        connection.execute(
            """
            UPDATE telegram_link_tokens
            SET status = 'chat_received', binding_id = %s
            WHERE id = %s AND status = 'issued'
            """,
            (binding_id, token_id),
        )

    def mark_token_chat_received(
        self,
        connection: psycopg.Connection,
        *,
        token_id: UUID,
        binding_id: UUID,
    ) -> None:
        self.reserve_token_chat_received(connection, token_id=token_id, binding_id=binding_id)
        connection.execute(
            """
            UPDATE telegram_link_tokens
            SET chat_id_encrypted = NULL, chat_id_hash = NULL
            WHERE id = %s
            """,
            (token_id,),
        )

    def finish_webhook_processed(
        self,
        connection: psycopg.Connection,
        update_id: int,
        *,
        token_id: UUID | None = None,
        binding_id: UUID | None = None,
        now: datetime | None = None,
    ) -> None:
        moment = now or utcnow()
        if token_id is not None and binding_id is not None:
            self.mark_token_chat_received(
                connection, token_id=token_id, binding_id=binding_id
            )
        elif token_id is not None:
            connection.execute(
                """
                UPDATE telegram_link_tokens
                SET chat_id_encrypted = NULL, chat_id_hash = NULL
                WHERE id = %s
                """,
                (token_id,),
            )
        connection.execute(
            """
            UPDATE telegram_webhook_updates
            SET status = 'processed', processed_at = %s, last_error = NULL,
                lease_owner = NULL, lease_expires_at = NULL,
                link_token_hash = NULL, chat_id_encrypted = NULL, chat_id_hash = NULL
            WHERE update_id = %s
            """,
            (moment, update_id),
        )

    def mark_webhook_processed(
        self,
        update_id: int,
        *,
        token_id: UUID | None = None,
        binding_id: UUID | None = None,
        now: datetime | None = None,
    ) -> None:
        with self.connection() as connection:
            with connection.transaction():
                self.finish_webhook_processed(
                    connection,
                    update_id,
                    token_id=token_id,
                    binding_id=binding_id,
                    now=now,
                )

    def get_webhook_update(self, update_id: int) -> dict[str, Any] | None:
        with self.connection() as connection:
            return connection.execute(
                "SELECT * FROM telegram_webhook_updates WHERE update_id = %s",
                (update_id,),
            ).fetchone()

    def fail_webhook_update(
        self,
        update_id: int,
        *,
        error: str,
        now: datetime | None = None,
        retry_after: int | None = None,
    ) -> str:
        moment = now or utcnow()
        safe_error = error[:500]
        with self.connection() as connection:
            with connection.transaction():
                row = connection.execute(
                    "SELECT * FROM telegram_webhook_updates WHERE update_id = %s FOR UPDATE",
                    (update_id,),
                ).fetchone()
                if row is None:
                    return "missing"
                attempts = int(row["attempts"] or 0)
                if attempts < get_notification_setting_int(
                    "TELEGRAM_WEBHOOK_MAX_ATTEMPTS"
                ):
                    delay = (
                        retry_after
                        if retry_after is not None
                        else settings.telegram_webhook_retry_delay_seconds
                    )
                    connection.execute(
                        """
                        UPDATE telegram_webhook_updates
                        SET status = 'received', available_at = %s, last_error = %s,
                            lease_owner = NULL, lease_expires_at = NULL,
                            processing_started_at = NULL
                        WHERE update_id = %s
                        """,
                        (moment + timedelta(seconds=max(1, int(delay))), safe_error, update_id),
                    )
                    return "retrying"
                # A pending binding reservation created before the failed send
                # must not block the chat address after the update is terminal.
                token_hash = row.get("link_token_hash")
                if token_hash:
                    token = connection.execute(
                        "SELECT * FROM telegram_link_tokens WHERE token_hash = %s FOR UPDATE",
                        (str(token_hash),),
                    ).fetchone()
                    if (
                        token is not None
                        and token.get("status") == "chat_received"
                        and token.get("binding_id") is not None
                    ):
                        binding = connection.execute(
                            "SELECT * FROM person_channel_bindings WHERE id = %s FOR UPDATE",
                            (token["binding_id"],),
                        ).fetchone()
                        if binding is not None and binding.get("status") == "pending":
                            connection.execute(
                                """
                                UPDATE person_channel_bindings
                                SET status = 'disabled', address_encrypted = NULL,
                                    address_hash = NULL, external_id = NULL, updated_at = %s
                                WHERE id = %s
                                """,
                                (moment, binding["id"]),
                            )
                            connection.execute(
                                """
                                UPDATE telegram_link_tokens
                                SET status = 'rejected', chat_id_encrypted = NULL, chat_id_hash = NULL
                                WHERE id = %s
                                """,
                                (token["id"],),
                            )
                connection.execute(
                    """
                    UPDATE telegram_webhook_updates
                    SET status = 'failed', processed_at = %s, last_error = %s,
                        lease_owner = NULL, lease_expires_at = NULL,
                        processing_started_at = NULL,
                        link_token_hash = NULL, chat_id_encrypted = NULL, chat_id_hash = NULL
                    WHERE update_id = %s
                    """,
                    (moment, safe_error, update_id),
                )
                return "failed"

    def refresh_metrics(self) -> None:
        try:
            with self.connection() as connection:
                rows = connection.execute(
                    """
                    SELECT channel_code, status, count(*) AS row_count
                    FROM person_channel_bindings
                    GROUP BY channel_code, status
                    """
                ).fetchall()
                channel_binding_total.clear()
                for row in rows:
                    channel_binding_total.labels(
                        channel=str(row["channel_code"]),
                        status=str(row["status"]),
                    ).set(int(row["row_count"]))
                lag_row = connection.execute(
                    """
                    SELECT min(received_at) AS oldest
                    FROM telegram_webhook_updates
                    WHERE status IN ('received', 'processing')
                    """
                ).fetchone()
                if lag_row and lag_row["oldest"] is not None:
                    oldest = lag_row["oldest"]
                    lag = max(0.0, (utcnow() - oldest.astimezone(timezone.utc)).total_seconds())
                    telegram_webhook_lag_seconds.set(lag)
                else:
                    telegram_webhook_lag_seconds.set(0.0)
        except Exception:  # noqa: BLE001 - metrics must not break scraping.
            logger.warning("Failed to refresh notification channel metrics", exc_info=True)


channel_storage = ChannelStorage()


def resolve_notification_channels(
    person_id: int,
    now: datetime | None = None,
) -> dict[str, Any]:
    return channel_storage.resolve_notification_channels(person_id, now)
