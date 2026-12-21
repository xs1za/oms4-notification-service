from __future__ import annotations

import json
import logging
import signal
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import pika
from prometheus_client import Histogram

from app.channel_adapters import (
    DeliveryResult,
    TelegramRateLimiter,
    get_adapter,
    render_offer_message,
)
from app.channel_storage import channel_storage, decrypt_value, normalize_channel_address
from app.logging_config import configure_logging
from app.offer_delivery import (
    _as_utc,
    encrypt_offer_url,
    offer_delivery_storage,
    offer_notification_failed_total,
    notification_attempt_total,
    resolve_tracking_token,
)
from app.notification_settings import (
    get_notification_setting_int,
    get_notification_setting_str,
    migrate_notification_settings,
)
from app.problem_events import METRICS_REGISTRY, EventProcessingError, register_problem_event
from app.rabbitmq import create_connection, declare_channel_topology, publish_channel_command
from app.settings import settings

logger = logging.getLogger(__name__)

notification_send_latency_seconds = Histogram(
    "oms4_notification_send_latency_seconds",
    "Latency of notification provider send calls in seconds.",
    ["channel"],
    registry=METRICS_REGISTRY,
)


class Oms5Unavailable(RuntimeError):
    pass


class OfferNotActive(RuntimeError):
    pass


_service_token_cache: dict[str, Any] = {"token": None, "expires_monotonic": 0.0, "expires_at": None}


def reset_service_token_cache() -> None:
    _service_token_cache.update({"token": None, "expires_monotonic": 0.0, "expires_at": None})


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def get_service_token(*, force_refresh: bool = False) -> str:
    now = time.monotonic()
    if (
        not force_refresh
        and _service_token_cache["token"]
        and float(_service_token_cache["expires_monotonic"]) > now
    ):
        return str(_service_token_cache["token"])
    client_id = settings.service_client_id or "OMS4"
    client_secret = settings.service_client_secret
    request = urllib.request.Request(
        f"{settings.oms1_auth_base_url.rstrip('/')}/auth/service-token",
        data=json.dumps({"client_id": client_id, "client_secret": client_secret}).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(
            request, timeout=settings.oms4_delivery_request_timeout_seconds
        ) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except Exception as exc:  # noqa: BLE001 - OMS5 call is deferred to retry queue.
        raise Oms5Unavailable("OMS1 service token is unavailable") from exc
    token = payload.get("access_token") if isinstance(payload, dict) else None
    if not isinstance(token, str) or not token:
        raise Oms5Unavailable("OMS1 service token response is invalid")
    expires_at = _parse_iso_datetime(payload.get("expires_at")) if isinstance(payload, dict) else None
    if expires_at is None:
        expires_in = payload.get("expires_in") if isinstance(payload, dict) else None
        if isinstance(expires_in, (int, float)) and expires_in > 0:
            expires_at = datetime.now(timezone.utc) + timedelta(seconds=float(expires_in))
    if expires_at is None:
        ttl = 60.0
    else:
        ttl = max(0.0, (expires_at - datetime.now(timezone.utc)).total_seconds() - 15.0)
    _service_token_cache.update(
        {
            "token": token,
            "expires_at": expires_at,
            "expires_monotonic": now + ttl,
        }
    )
    return token


class Oms5DeliveryLinkClient:
    def fetch_delivery_link(self, offer_id: str) -> str:
        for attempt in range(2):
            token = get_service_token(force_refresh=attempt == 1)
            request = urllib.request.Request(
                f"{settings.oms5_internal_base_url.rstrip('/')}/internal/offers/{offer_id}/delivery-link",
                headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                method="GET",
            )
            try:
                with urllib.request.urlopen(
                    request,
                    timeout=settings.oms4_delivery_request_timeout_seconds,
                ) as response:
                    payload = json.loads(response.read().decode("utf-8") or "{}")
            except urllib.error.HTTPError as exc:
                if exc.code == 401 and attempt == 0:
                    reset_service_token_cache()
                    continue
                if exc.code in {404, 409}:
                    raise OfferNotActive("Offer is not active") from exc
                raise Oms5Unavailable(f"OMS5 delivery-link failed with HTTP {exc.code}") from exc
            except Exception as exc:  # noqa: BLE001 - timeout/unavailable must return command to retry.
                raise Oms5Unavailable("OMS5 delivery-link is unavailable") from exc
            offer_url = payload.get("offer_url") if isinstance(payload, dict) else None
            if not isinstance(offer_url, str) or not offer_url.strip():
                raise Oms5Unavailable("OMS5 delivery-link response is invalid")
            return offer_url
        raise Oms5Unavailable("OMS5 delivery-link authorization failed")


class ChannelWorker:
    def __init__(
        self,
        channel_code: str,
        *,
        storage=None,
        adapter=None,
        link_client=None,
        publisher=None,
        rate_limiter=None,
        worker_id: str | None = None,
        clock=time.monotonic,
    ) -> None:
        self.channel_code = channel_code
        self.storage = storage or offer_delivery_storage
        self.adapter = adapter or get_adapter(channel_code)
        self.link_client = link_client or Oms5DeliveryLinkClient()
        self.publisher = publisher or publish_channel_command
        self.rate_limiter = rate_limiter
        if self.rate_limiter is None and channel_code == "telegram":
            self.rate_limiter = TelegramRateLimiter()
        self.worker_id = worker_id or str(uuid4())
        self._clock = clock

    def _publish(
        self,
        command: dict[str, Any],
        *,
        delay_ms: int | None = None,
        retry_count: int = 0,
        dlq: bool = False,
    ) -> None:
        channel_code = str(command.get("channel_code") or self.channel_code)
        try:
            self.publisher(
                channel_code,
                command,
                delay_ms=delay_ms,
                retry_count=retry_count,
                dlq=dlq,
            )
        except Exception:  # noqa: BLE001 - DB state remains recoverable by reconciler.
            logger.warning(
                "Failed to publish channel command from worker",
                extra={
                    "error_code": "publish_failed",
                    "queue": f"oms4.channel.{channel_code}.send",
                    "routing_key": f"channel.{channel_code}.send",
                },
            )

    def process_command(
        self,
        command: dict[str, Any],
        *,
        now: datetime | None = None,
    ) -> str:
        attempt_id = command.get("attempt_id")
        notification_id = command.get("notification_id")
        if not attempt_id or not notification_id:
            return "invalid_command"
        return self.process_attempt(
            str(attempt_id),
            str(notification_id),
            now=now,
        )

    def _load_attempt(self, attempt_id: str) -> dict[str, Any] | None:
        with self.storage.connection() as connection:
            row = connection.execute(
                """
                SELECT a.*, n.status AS notification_status, n.person_id, n.offer_id,
                       n.template_code, n.payload AS notification_payload, n.expires_at,
                       n.offer_url_encrypted, n.first_delivered_at
                FROM notification_attempts a
                JOIN offer_notifications n ON n.id = a.notification_id
                WHERE a.id = %s
                """,
                (attempt_id,),
            ).fetchone()
        return row

    def process_attempt(
        self,
        attempt_id: str,
        notification_id: str,
        *,
        now: datetime | None = None,
    ) -> str:
        moment = now or datetime.now(timezone.utc)
        row = self._load_attempt(attempt_id)
        if row is None:
            return "missing"
        if str(row["notification_id"]) != str(notification_id):
            return "notification_mismatch"
        notification_status = str(row["notification_status"])
        attempt_status = str(row["status"])
        if notification_status in {"cancelled", "expired", "failed"}:
            return "terminal_notification"
        if attempt_status in {"sent", "delivered", "failed", "cancelled"}:
            return "terminal_attempt"

        expires_at = _as_utc(row.get("expires_at"))
        if expires_at is not None and expires_at <= moment:
            with self.storage.connection() as connection:
                with connection.transaction():
                    self._expire_after_deadline(connection, row, moment)
            return "expired"

        offer_url_encrypted = row.get("offer_url_encrypted")
        if not offer_url_encrypted:
            try:
                offer_url = self.link_client.fetch_delivery_link(str(row["offer_id"]))
            except OfferNotActive:
                self._cancel_offer_not_active(attempt_id, notification_id, moment)
                return "offer_not_active"
            except Oms5Unavailable:
                command = {
                    "attempt_id": str(attempt_id),
                    "notification_id": str(notification_id),
                    "channel_code": self.channel_code,
                    "command_type": f"channel.{self.channel_code}.send",
                }
                self._publish(
                    command,
                    delay_ms=get_notification_setting_int(
                        "NOTIFICATION_PROVIDER_RETRY_DELAY_MS"
                    ),
                )
                logger.warning(
                    "OMS5 delivery-link is unavailable; command returned to retry",
                    extra={"error_code": "oms5_unavailable", "queue": f"oms4.channel.{self.channel_code}.send"},
                )
                return "retry_oms5"
            encrypted = encrypt_offer_url(offer_url)
            with self.storage.connection() as connection:
                with connection.transaction():
                    updated = connection.execute(
                        """
                        UPDATE offer_notifications
                        SET offer_url_encrypted = coalesce(offer_url_encrypted, %s),
                            updated_at = %s
                        WHERE id = %s
                        RETURNING offer_url_encrypted
                        """,
                        (encrypted, moment, notification_id),
                    ).fetchone()
            if updated is None:
                return "missing"
            row = dict(row)
            row["offer_url_encrypted"] = updated["offer_url_encrypted"]

        template = self._load_template(
            str(row["template_code"]),
            moment,
            notification_id=notification_id,
            attempt_id=attempt_id,
        )
        if template is None:
            return "template_missing"

        params = self._message_params(row)
        message = render_offer_message(template, params, channel_code=self.channel_code)

        with self.storage.connection() as connection:
            with connection.transaction():
                notification = connection.execute(
                    "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
                    (notification_id,),
                ).fetchone()
                attempt = connection.execute(
                    "SELECT * FROM notification_attempts WHERE id = %s FOR UPDATE",
                    (attempt_id,),
                ).fetchone()
                if notification is None or attempt is None:
                    return "missing"
                if str(notification["status"]) in {"cancelled", "expired", "failed"}:
                    return "terminal_notification"
                if str(attempt["status"]) in {"sent", "delivered", "failed", "cancelled"}:
                    return "terminal_attempt"
                if str(attempt["status"]) == "sending":
                    lease_expires_at = _as_utc(attempt.get("lease_expires_at"))
                    if lease_expires_at is not None and lease_expires_at > moment:
                        return "active_lease"
                if int(attempt["send_count"]) >= get_notification_setting_int(
                    "NOTIFICATION_MAX_SEND_ATTEMPTS"
                ):
                    connection.execute(
                        """
                        UPDATE notification_attempts
                        SET status = 'failed', error_code = 'send_ambiguous',
                            lease_owner = NULL, lease_expires_at = NULL
                        WHERE id = %s AND status IN ('queued', 'sending')
                        """,
                        (attempt_id,),
                    )
                    notification_attempt_total.labels(
                        channel=str(attempt["channel_code"]), status="failed"
                    ).inc()
                    fallback = self.storage.launch_next_channel(
                        connection, notification_id, now=moment
                    )
                    result_action = ("fallback", fallback)
                else:
                    binding = None
                    if attempt.get("binding_id") is not None:
                        binding = connection.execute(
                            "SELECT * FROM person_channel_bindings WHERE id = %s",
                            (attempt["binding_id"],),
                        ).fetchone()
                    if binding is None or str(binding.get("status")) != "active":
                        connection.execute(
                            """
                            UPDATE notification_attempts
                            SET status = 'failed', error_code = 'binding_unavailable',
                                lease_owner = NULL, lease_expires_at = NULL
                            WHERE id = %s AND status IN ('queued', 'sending')
                            """,
                            (attempt_id,),
                        )
                        notification_attempt_total.labels(
                            channel=str(attempt["channel_code"]), status="failed"
                        ).inc()
                        fallback = self.storage.launch_next_channel(
                            connection, notification_id, now=moment
                        )
                        result_action = ("fallback", fallback)
                    else:
                        lease_until = moment + timedelta(
                            seconds=get_notification_setting_int(
                                "NOTIFICATION_SEND_LEASE_SECONDS"
                            )
                        )
                        updated = connection.execute(
                            """
                            UPDATE notification_attempts
                            SET status = 'sending', lease_owner = %s, lease_expires_at = %s,
                                send_count = send_count + 1
                            WHERE id = %s
                              AND status IN ('queued', 'sending')
                              AND (
                                  status = 'queued'
                                  OR lease_expires_at IS NULL
                                  OR lease_expires_at <= %s
                              )
                            RETURNING *
                            """,
                            (self.worker_id, lease_until, attempt_id, moment),
                        ).fetchone()
                        if updated is None:
                            result_action = ("no_send", None)
                        else:
                            if str(notification["status"]) == "queued":
                                connection.execute(
                                    "UPDATE offer_notifications SET status = 'delivering', updated_at = %s WHERE id = %s",
                                    (moment, notification_id),
                                )
                            notification_attempt_total.labels(
                                channel=str(attempt["channel_code"]), status="sending"
                            ).inc()
                            result_action = ("lease_taken", dict(binding))

        kind, payload = result_action
        if kind == "fallback":
            if payload:
                self._publish(payload["command"])
            return "fallback"
        if kind == "no_send":
            return "no_send"
        binding = payload
        if self.rate_limiter is not None:
            chat_id = self._binding_chat_id(binding)
            if chat_id:
                self.rate_limiter.acquire(chat_id)
        started = self._clock()
        try:
            result = self.adapter.send(binding, message)
        except Exception as exc:  # noqa: BLE001 - adapter errors are retryable/ambiguous provider calls.
            logger.error(
                "Channel adapter raised unexpected error",
                extra={"error_code": type(exc).__name__},
            )
            result = DeliveryResult(None, "retryable_error", "adapter_error")
        latency = max(0.0, self._clock() - started)
        notification_send_latency_seconds.labels(channel=self.channel_code).observe(latency)
        return self._handle_delivery_result(
            attempt_id=attempt_id,
            notification_id=notification_id,
            result=result,
            binding_id=binding.get("id"),
            now=moment,
        )

    @staticmethod
    def _binding_chat_id(binding: dict[str, Any]) -> str | None:
        encrypted = binding.get("address_encrypted")
        if encrypted:
            try:
                return normalize_channel_address("telegram", decrypt_value(str(encrypted)))
            except Exception:  # noqa: BLE001
                return None
        if binding.get("external_id"):
            return normalize_channel_address("telegram", binding["external_id"])
        return None

    def _expire_after_deadline(self, connection, row: dict[str, Any], now: datetime) -> None:
        attempt_id = row["id"]
        notification_id = row["notification_id"]
        notification = connection.execute(
            "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
            (notification_id,),
        ).fetchone()
        if notification is None:
            return
        status = str(notification["status"])
        if str(row["status"]) in {"queued", "sending"}:
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'cancelled', error_code = 'offer_expired',
                    lease_owner = NULL, lease_expires_at = NULL
                WHERE id = %s AND status IN ('queued', 'sending')
                """,
                (attempt_id,),
            )
            notification_attempt_total.labels(channel=self.channel_code, status="cancelled").inc()
        if status in {"queued", "delivering"}:
            self.storage._expire_notification(connection, notification_id, now)

    def _cancel_offer_not_active(self, attempt_id: str, notification_id: str, now: datetime) -> None:
        with self.storage.connection() as connection:
            with connection.transaction():
                notification = connection.execute(
                    "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
                    (notification_id,),
                ).fetchone()
                attempt = connection.execute(
                    "SELECT * FROM notification_attempts WHERE id = %s FOR UPDATE",
                    (attempt_id,),
                ).fetchone()
                if notification is not None and notification["status"] not in {
                    "failed",
                    "expired",
                    "cancelled",
                }:
                    connection.execute(
                        """
                        UPDATE offer_notifications
                        SET status = 'cancelled', cancelled_at = coalesce(cancelled_at, %s),
                            error_code = 'offer_not_active', updated_at = %s
                        WHERE id = %s
                        """,
                        (now, now, notification_id),
                    )
                cancelled = connection.execute(
                    """
                    UPDATE notification_attempts
                    SET status = 'cancelled', error_code = 'offer_not_active',
                        lease_owner = NULL, lease_expires_at = NULL
                    WHERE notification_id = %s AND status IN ('queued', 'sending')
                    RETURNING channel_code
                    """,
                    (notification_id,),
                ).fetchall()
                for item in cancelled:
                    notification_attempt_total.labels(
                        channel=str(item["channel_code"]), status="cancelled"
                    ).inc()
                if attempt is not None:
                    logger.info(
                        "Offer notification cancelled because OMS5 offer is not active",
                        extra={"error_code": "offer_not_active"},
                    )

    def _load_template(
        self,
        template_code: str,
        now: datetime,
        *,
        notification_id: str,
        attempt_id: str,
    ) -> dict[str, Any] | None:
        with self.storage.connection() as connection:
            template = connection.execute(
                """
                SELECT * FROM notification_templates
                WHERE template_code = %s AND channel = %s AND active
                ORDER BY version DESC LIMIT 1
                """,
                (template_code, self.channel_code),
            ).fetchone()
        if template is not None:
            return template
        self._fail_template_missing(
            template_code,
            now,
            notification_id=notification_id,
            attempt_id=attempt_id,
        )
        return None

    def _fail_template_missing(
        self,
        template_code: str,
        now: datetime,
        *,
        notification_id: str,
        attempt_id: str,
    ) -> None:
        try:
            register_problem_event(
                {
                    "event_id": str(uuid4()),
                    "event_type": "oms4.offer.template_missing",
                    "schema_version": 1,
                    "producer": "OMS4",
                },
                EventProcessingError(
                    "technical",
                    "notification_template_missing",
                    "Active offer notification template is missing",
                ),
                settings.service_name,
                None,
            )
        except Exception:  # noqa: BLE001 - configuration failure must still not hang notification.
            logger.exception("Failed to register template problem event")
        with self.storage.connection() as connection:
            with connection.transaction():
                connection.execute(
                    """
                    UPDATE notification_attempts
                    SET status = 'failed', error_code = 'template_not_found',
                        lease_owner = NULL, lease_expires_at = NULL
                    WHERE id = %s AND status IN ('queued', 'sending')
                    """,
                    (attempt_id,),
                )
                notification = connection.execute(
                    "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
                    (notification_id,),
                ).fetchone()
                if notification is not None and notification["status"] in {"queued", "delivering"}:
                    connection.execute(
                        """
                        UPDATE offer_notifications
                        SET status = 'failed', error_code = 'template_not_found', updated_at = %s
                        WHERE id = %s
                        """,
                        (now, notification_id),
                    )
                    connection.execute(
                        """
                        UPDATE notification_attempts
                        SET status = 'cancelled', error_code = 'template_not_found',
                            lease_owner = NULL, lease_expires_at = NULL
                        WHERE notification_id = %s AND status = 'queued'
                        """,
                        (notification_id,),
                    )
        notification_attempt_total.labels(channel=self.channel_code, status="failed").inc()
        offer_notification_failed_total.labels(reason="template_not_found").inc()
        logger.error(
            "Active offer invitation template is missing",
            extra={"error_code": "template_not_found"},
        )

    def _message_params(self, row: dict[str, Any]) -> dict[str, Any]:
        payload = row.get("notification_payload") or {}
        shift = payload.get("shift") if isinstance(payload.get("shift"), dict) else {}
        token = resolve_tracking_token(row)
        base_url = get_notification_setting_str("OFFER_LINK_BASE_URL").rstrip("/")
        expires_at = _as_utc(row.get("expires_at"))
        return {
            "client_name": shift.get("client_name") or "",
            "object_name": shift.get("object_name") or "",
            "address": shift.get("address") or "",
            "starts_at": shift.get("starts_at") or "",
            "ends_at": shift.get("ends_at") or "",
            "timezone": shift.get("timezone") or "",
            "pay": shift.get("pay") or {},
            "expires_at": expires_at.isoformat().replace("+00:00", "Z") if expires_at else "",
            "offer_link": f"{base_url}/v1/offer-links/{token}",
        }

    def _handle_delivery_result(
        self,
        *,
        attempt_id: str,
        notification_id: str,
        result: DeliveryResult,
        binding_id: Any,
        now: datetime,
    ) -> str:
        if result.status == "sent":
            outcome = self.storage.record_attempt_sent(
                attempt_id=attempt_id,
                lease_owner=self.worker_id,
                provider_message_id=result.provider_message_id,
                now=now,
            )
            return "sent" if outcome == "sent" else outcome

        retry_command: tuple[dict[str, Any], int] | None = None
        fallback_command: dict[str, Any] | None = None
        outcome = result.status
        with self.storage.connection() as connection:
            with connection.transaction():
                notification = connection.execute(
                    "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
                    (notification_id,),
                ).fetchone()
                attempt = connection.execute(
                    "SELECT * FROM notification_attempts WHERE id = %s FOR UPDATE",
                    (attempt_id,),
                ).fetchone()
                if notification is None or attempt is None:
                    return "missing"
                if attempt.get("lease_owner") != self.worker_id or attempt.get("status") != "sending":
                    return "lease_lost"
                channel_code = str(attempt["channel_code"])
                if notification["status"] in {"cancelled", "expired", "failed"}:
                    connection.execute(
                        """
                        UPDATE notification_attempts
                        SET status = 'failed',
                            error_code = coalesce(%s, 'notification_terminal'),
                            lease_owner = NULL, lease_expires_at = NULL
                        WHERE id = %s
                        """,
                        (result.error_code, attempt_id),
                    )
                    notification_attempt_total.labels(
                        channel=channel_code, status="failed"
                    ).inc()
                    outcome = "terminal_notification"
                elif result.status == "retryable_error":
                    send_count = int(attempt.get("send_count") or 0)
                    provider_retries_used = max(0, send_count - 1)
                    max_send_attempts = get_notification_setting_int(
                        "NOTIFICATION_MAX_SEND_ATTEMPTS"
                    )
                    max_provider_retries = get_notification_setting_int(
                        "NOTIFICATION_PROVIDER_MAX_RETRIES"
                    )
                    can_retry = (
                        send_count < max_send_attempts
                        and provider_retries_used < max_provider_retries
                    )
                    if can_retry:
                        retry_delay_ms = max(
                            int(result.retry_after_seconds or 0) * 1000,
                            get_notification_setting_int(
                                "NOTIFICATION_PROVIDER_RETRY_DELAY_MS"
                            ),
                        )
                        retry_at = now + timedelta(milliseconds=retry_delay_ms)
                        expires_at = _as_utc(notification.get("expires_at"))
                        if expires_at is not None and retry_at >= expires_at:
                            connection.execute(
                                """
                                UPDATE notification_attempts
                                SET status = 'cancelled', error_code = 'offer_expired',
                                    lease_owner = NULL, lease_expires_at = NULL
                                WHERE id = %s
                                """,
                                (attempt_id,),
                            )
                            notification_attempt_total.labels(
                                channel=channel_code, status="cancelled"
                            ).inc()
                            if notification["status"] in {"queued", "delivering"}:
                                has_success = connection.execute(
                                    """
                                    SELECT 1 FROM notification_attempts
                                    WHERE notification_id = %s AND status IN ('sent', 'delivered')
                                    LIMIT 1
                                    """,
                                    (notification_id,),
                                ).fetchone()
                                if has_success is None:
                                    connection.execute(
                                        """
                                        UPDATE offer_notifications
                                        SET status = 'expired', error_code = 'offer_expired', updated_at = %s
                                        WHERE id = %s AND status IN ('queued', 'delivering')
                                        """,
                                        (now, notification_id),
                                    )
                                    cancelled_siblings = connection.execute(
                                        """
                                        UPDATE notification_attempts
                                        SET status = 'cancelled', error_code = 'offer_expired',
                                            lease_owner = NULL, lease_expires_at = NULL
                                        WHERE notification_id = %s AND status = 'queued'
                                        RETURNING channel_code
                                        """,
                                        (notification_id,),
                                    ).fetchall()
                                    for sibling in cancelled_siblings:
                                        notification_attempt_total.labels(
                                            channel=str(sibling["channel_code"]), status="cancelled"
                                        ).inc()
                                    offer_notification_failed_total.labels(reason="offer_expired").inc()
                            outcome = "expired"
                        else:
                            connection.execute(
                                """
                                UPDATE notification_attempts
                                SET status = 'queued', lease_owner = NULL, lease_expires_at = NULL,
                                    error_code = %s, queued_at = %s
                                WHERE id = %s
                                """,
                                (result.error_code, now, attempt_id),
                            )
                            notification_attempt_total.labels(
                                channel=channel_code, status="queued"
                            ).inc()
                            retry_command = (
                                {
                                    "attempt_id": str(attempt_id),
                                    "notification_id": str(notification_id),
                                    "channel_code": channel_code,
                                    "command_type": f"channel.{channel_code}.send",
                                },
                                retry_delay_ms,
                            )
                            outcome = "retry_scheduled"
                    else:
                        connection.execute(
                            """
                            UPDATE notification_attempts
                            SET status = 'failed', error_code = %s,
                                lease_owner = NULL, lease_expires_at = NULL
                            WHERE id = %s
                            """,
                            (result.error_code or "provider_retry_exhausted", attempt_id),
                        )
                        notification_attempt_total.labels(
                            channel=channel_code, status="failed"
                        ).inc()
                        fallback = self.storage.launch_next_channel(
                            connection, notification_id, now=now
                        )
                        fallback_command = fallback["command"] if fallback else None
                        outcome = "failed"
                else:
                    error_code = result.error_code or "provider_permanent_error"
                    connection.execute(
                        """
                        UPDATE notification_attempts
                        SET status = 'failed', error_code = %s,
                            lease_owner = NULL, lease_expires_at = NULL
                        WHERE id = %s
                        """,
                        (error_code, attempt_id),
                    )
                    notification_attempt_total.labels(
                        channel=channel_code, status="failed"
                    ).inc()
                    if error_code == "bot_blocked" and binding_id is not None:
                        connection.execute(
                            """
                            UPDATE person_channel_bindings
                            SET status = 'blocked', updated_at = %s
                            WHERE id = %s AND status = 'active'
                            """,
                            (now, binding_id),
                        )
                    fallback = self.storage.launch_next_channel(
                        connection, notification_id, now=now
                    )
                    fallback_command = fallback["command"] if fallback else None
                    outcome = "failed"

        if retry_command is not None:
            command, delay_ms = retry_command
            self._publish(command, delay_ms=delay_ms)
        if fallback_command is not None:
            self._publish(fallback_command)
        return outcome


class ChannelWorkerRunner:
    def __init__(self, channel_code: str, *, worker: ChannelWorker | None = None) -> None:
        self.channel_code = channel_code
        self.worker = worker or ChannelWorker(channel_code)
        self.stop_event = threading.Event()
        self._connection = None
        self._channel = None
        self._lock = threading.Lock()
        self._consume_ready = False

    def _schedule_stop_consuming(self) -> None:
        with self._lock:
            connection = self._connection
            channel = self._channel
            ready = self._consume_ready
        if connection is not None and channel is not None and ready:
            try:
                connection.add_callback_threadsafe(channel.stop_consuming)
            except Exception:  # noqa: BLE001 - connection may already be closed.
                pass

    def request_stop(self) -> None:
        self.stop_event.set()
        self._schedule_stop_consuming()

    def _on_message(self, channel, method, properties, body) -> None:
        retry_count = int((properties.headers or {}).get("retry_count", 0))
        try:
            command = json.loads(body.decode("utf-8"))
            if not isinstance(command, dict):
                raise ValueError("command must be an object")
        except Exception:
            logger.error("Rejected malformed channel command", extra={"error_code": "malformed_command"})
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return
        try:
            self.worker.process_command(command)
        except Exception:  # noqa: BLE001 - isolate message failure and route to retry/DLQ.
            logger.exception(
                "Channel command processing failed",
                extra={"error_code": "channel_command_failed"},
            )
            if retry_count < settings.channel_command_max_retries:
                self.worker._publish(
                    command,
                    retry_count=retry_count + 1,
                    delay_ms=get_notification_setting_int(
                        "NOTIFICATION_PROVIDER_RETRY_DELAY_MS"
                    ),
                )
            else:
                self.worker._publish(command, retry_count=retry_count, dlq=True)
        channel.basic_ack(delivery_tag=method.delivery_tag)

    def run_forever(self) -> None:
        credentials = None  # connection URL already carries credentials
        del credentials
        while not self.stop_event.is_set():
            try:
                with create_connection() as connection:
                    channel = connection.channel()
                    declare_channel_topology(channel, self.channel_code)
                    channel.basic_qos(prefetch_count=1)
                    queue_name = f"oms4.channel.{self.channel_code}.send"
                    channel.basic_consume(queue=queue_name, on_message_callback=self._on_message)
                    with self._lock:
                        self._connection = connection
                        self._channel = channel
                        self._consume_ready = True
                    logger.info(
                        "OMS4 channel worker consuming queue",
                        extra={
                            "queue": queue_name,
                            "routing_key": f"channel.{self.channel_code}.send",
                        },
                    )
                    if self.stop_event.is_set():
                        break
                    channel.start_consuming()
            except pika.exceptions.AMQPConnectionError:
                if not self.stop_event.is_set():
                    logger.exception("RabbitMQ is unavailable; retrying channel worker connection")
                    self.stop_event.wait(5)
            except Exception:  # noqa: BLE001 - worker should reconnect unless stopping.
                if not self.stop_event.is_set():
                    logger.exception("Channel worker connection error")
                    self.stop_event.wait(5)
            finally:
                with self._lock:
                    self._connection = None
                    self._channel = None
                    self._consume_ready = False


def run_channel_worker(channel_code: str, stop_event: threading.Event | None = None) -> None:
    configure_logging()
    channel_storage.migrate()
    offer_delivery_storage.migrate()
    migrate_notification_settings()
    runner = ChannelWorkerRunner(channel_code)
    if stop_event is not None:
        runner.stop_event = stop_event

        def _watch_stop() -> None:
            stop_event.wait()
            runner._schedule_stop_consuming()

        threading.Thread(target=_watch_stop, name="channel-worker-stop-watcher", daemon=True).start()
    else:
        def _handle_signal(_signum, _frame):
            runner.request_stop()

        signal.signal(signal.SIGTERM, _handle_signal)
        signal.signal(signal.SIGINT, _handle_signal)
    runner.run_forever()


def main() -> None:
    import os

    channel_code = (os.getenv("CHANNEL_CODE") or "email").strip().lower()
    if channel_code not in {"email", "telegram"}:
        raise SystemExit(f"Unsupported CHANNEL_CODE: {channel_code}")
    run_channel_worker(channel_code)


if __name__ == "__main__":
    main()
