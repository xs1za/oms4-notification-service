from __future__ import annotations

import hmac
import json
import logging
import signal
import socket
import threading
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from psycopg.errors import UniqueViolation

from app.channel_storage import (
    WebhookStoreUnavailable,
    channel_storage,
    decrypt_value,
    encrypt_value,
    normalize_telegram_chat_id,
    sha256_hex,
    telegram_webhook_failed_total,
    utcnow,
)
from app.notification_channels import send_telegram_message
from app.notification_settings import (
    get_notification_setting_int,
    migrate_notification_settings,
)
from app.problem_events import EventProcessingError, register_problem_event
from app.settings import settings

logger = logging.getLogger(__name__)

router = APIRouter()

START_SUCCESS_TEXT = "Привязка получена. Вернитесь в приложение и подтвердите канал."
START_REFUSAL_TEXT = "Не удалось привязать Telegram. Получите новую ссылку в приложении."


class InvalidWebhookUpdate(Exception):
    pass


class RetryableTelegramError(Exception):
    def __init__(self, message: str = "Telegram send failed", retry_after: int | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class PermanentTelegramError(Exception):
    pass


@dataclass(frozen=True)
class ParsedUpdate:
    update_id: int
    payload: dict[str, Any]
    link_token_hash: str | None
    chat_id: str | None
    chat_id_encrypted: str | None
    chat_id_hash: str | None


def parse_webhook_update(data: Any) -> ParsedUpdate:
    if not isinstance(data, dict):
        raise InvalidWebhookUpdate("update must be an object")
    update_id = data.get("update_id")
    if isinstance(update_id, bool) or not isinstance(update_id, int):
        raise InvalidWebhookUpdate("update_id must be an integer")

    message = data.get("message")
    token: str | None = None
    chat_id: str | None = None
    command = "other"
    kind = "other"
    if isinstance(message, dict):
        kind = "message"
        text = message.get("text")
        if isinstance(text, str):
            parts = text.strip().split()
            if len(parts) >= 2 and parts[0] == "/start":
                token = parts[1]
                command = "start"
        chat = message.get("chat")
        if isinstance(chat, dict) and chat.get("id") is not None:
            chat_id = normalize_telegram_chat_id(chat["id"])

    token_hash = None
    chat_id_encrypted = None
    chat_id_hash = None
    if token and chat_id is not None:
        token_hash = sha256_hex(token)
        chat_id_encrypted = encrypt_value(chat_id)
        chat_id_hash = sha256_hex(chat_id)
    elif token:
        command = "start_invalid"
    payload: dict[str, Any] = {
        "update_id": update_id,
        "kind": kind,
        "command": command,
    }
    return ParsedUpdate(
        update_id=update_id,
        payload=payload,
        link_token_hash=token_hash,
        chat_id=chat_id if token_hash else None,
        chat_id_encrypted=chat_id_encrypted,
        chat_id_hash=chat_id_hash,
    )


def _detail_error(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"detail": {"code": code, "message": message}},
    )


@router.api_route(
    "/webhooks/telegram",
    methods=["POST", "GET", "HEAD", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE"],
)
async def telegram_webhook_endpoint(request: Request) -> JSONResponse:
    if request.method != "POST":
        return _detail_error(405, "method_not_allowed", "Only POST is allowed")
    secret = request.headers.get("X-Telegram-Bot-Api-Secret-Token") or ""
    expected = (
        settings.telegram_webhook_path_secret or settings.telegram_webhook_secret
    )
    if not expected or not hmac.compare_digest(secret, expected):
        return _detail_error(401, "invalid_webhook_secret", "Invalid webhook secret")

    body = await request.body()
    try:
        data = json.loads(body.decode("utf-8"))
        parsed = parse_webhook_update(data)
    except (ValueError, UnicodeDecodeError, InvalidWebhookUpdate):
        return _detail_error(400, "invalid_update", "Invalid Telegram update")

    try:
        channel_storage.store_webhook_update(
            update_id=parsed.update_id,
            payload=parsed.payload,
            link_token_hash=parsed.link_token_hash,
            chat_id_encrypted=parsed.chat_id_encrypted,
            chat_id_hash=parsed.chat_id_hash,
        )
    except WebhookStoreUnavailable:
        logger.error(
            "Telegram webhook update could not be stored",
            extra={"update_id": parsed.update_id},
        )
        return _detail_error(500, "webhook_store_unavailable", "Webhook store is unavailable")
    logger.info("Stored Telegram webhook update", extra={"update_id": parsed.update_id})
    return JSONResponse(status_code=200, content={"ok": True})


def _safe_error_text(exc: Exception) -> str:
    if isinstance(exc, RetryableTelegramError):
        return "telegram_send_retryable"
    if isinstance(exc, PermanentTelegramError):
        return "telegram_send_permanent"
    return type(exc).__name__


def _handle_send_result(result: Any) -> None:
    if result.status == "sent":
        return
    if result.status == "retryable":
        raise RetryableTelegramError(
            result.error_code or "telegram_retryable",
            retry_after=result.retry_after,
        )
    raise PermanentTelegramError(result.error_code or "telegram_permanent")


def process_claimed_update(
    update_id: int,
    worker_id: str,
    *,
    now: datetime | None = None,
    send_fn=send_telegram_message,
) -> str:
    moment = now or utcnow()
    action = "processed"
    chat_id: str | None = None
    token_id = None
    with channel_storage.connection() as connection:
        with connection.transaction():
            row = connection.execute(
                "SELECT * FROM telegram_webhook_updates WHERE update_id = %s FOR UPDATE",
                (update_id,),
            ).fetchone()
            if row is None:
                return "missing"
            if row["status"] != "processing" or row.get("lease_owner") != worker_id:
                return "lease_lost"
            token_hash = row.get("link_token_hash")
            if not token_hash:
                channel_storage.finish_webhook_processed(connection, update_id, now=moment)
                return "processed"

            if row.get("chat_id_encrypted"):
                chat_id = decrypt_value(str(row["chat_id_encrypted"]))
            chat_hash = row.get("chat_id_hash")
            token_person = connection.execute(
                "SELECT person_id FROM telegram_link_tokens WHERE token_hash = %s",
                (str(token_hash),),
            ).fetchone()
            if token_person is not None:
                connection.execute(
                    "SELECT pg_advisory_xact_lock(%s)",
                    (int(token_person["person_id"]),),
                )
            token = channel_storage.lock_link_token_by_hash(connection, str(token_hash))

            if (
                token is None
                or token["expires_at"] is None
                or token["expires_at"] <= moment
                or token["status"] not in {"issued", "chat_received"}
            ):
                if token is not None and token["status"] == "issued":
                    channel_storage.expire_link_token(connection, token["id"])
                action = "refuse"
            elif token["status"] == "chat_received":
                binding = None
                if token.get("binding_id") is not None:
                    binding = connection.execute(
                        "SELECT * FROM person_channel_bindings WHERE id = %s FOR UPDATE",
                        (token["binding_id"],),
                    ).fetchone()
                if (
                    binding is not None
                    and binding["status"] == "pending"
                    and int(binding["person_id"]) == int(token["person_id"])
                    and binding.get("address_hash") == chat_hash
                ):
                    action = "success"
                    token_id = token["id"]
                else:
                    action = "refuse"
            else:
                person_id = int(token["person_id"])
                if chat_id is None or chat_hash is None:
                    channel_storage.reject_link_token(connection, token["id"])
                    channel_storage.finish_webhook_processed(connection, update_id, now=moment)
                    return "processed"
                if channel_storage.chat_bound_to_other_person(
                    connection,
                    person_id=person_id,
                    chat_hash=str(chat_hash),
                ):
                    channel_storage.reject_link_token(connection, token["id"])
                    action = "refuse"
                else:
                    binding_id = None
                    try:
                        with connection.transaction():
                            binding_id = channel_storage.create_pending_telegram_binding(
                                connection,
                                person_id=person_id,
                                chat_id=chat_id,
                                chat_hash=str(chat_hash),
                                now=moment,
                            )
                    except UniqueViolation:
                        channel_storage.reject_link_token(connection, token["id"])
                        action = "refuse"
                    else:
                        channel_storage.reserve_token_chat_received(
                            connection,
                            token_id=token["id"],
                            binding_id=binding_id,
                        )
                        action = "success"
                        token_id = token["id"]

    # The network call happens outside the database transaction; the lease and
    # the reserved token/binding state make a retry safe.
    if action == "success" and chat_id is not None:
        _handle_send_result(send_fn(chat_id, START_SUCCESS_TEXT))
    elif action == "refuse" and chat_id is not None:
        _handle_send_result(send_fn(chat_id, START_REFUSAL_TEXT))
    channel_storage.mark_webhook_processed(update_id, token_id=token_id, now=moment)
    return "processed"


def _register_failed_problem_event(update_id: int, error: str, attempts: int) -> None:
    event = {
        "event_id": f"telegram-webhook-update-{update_id}",
        "event_type": "oms4.telegram.webhook.failed",
        "schema_version": 1,
        "producer": "OMS4",
    }
    try:
        register_problem_event(
            event,
            EventProcessingError(
                "technical",
                "telegram_webhook_processing_failed",
                f"Telegram webhook update {update_id} failed after {attempts} attempts: {error}",
            ),
            settings.service_name,
            {"source_topic": "telegram.webhook", "kafka_key": str(update_id)},
        )
    except Exception:  # noqa: BLE001 - problem event creation must not crash the worker.
        logger.exception("Failed to register problem event for Telegram update", extra={"update_id": update_id})


def run_webhook_worker_once(
    worker_id: str | None = None,
    *,
    now: datetime | None = None,
    send_fn=send_telegram_message,
) -> dict[str, int]:
    owner = worker_id or f"worker-{uuid4()}"
    moment = now or utcnow()
    rows = channel_storage.claim_webhook_updates(owner, now=moment)
    result = {"claimed": len(rows), "processed": 0, "retrying": 0, "failed": 0, "lease_lost": 0}
    for row in rows:
        update_id = int(row["update_id"])
        try:
            outcome = process_claimed_update(update_id, owner, now=moment, send_fn=send_fn)
        except Exception as exc:  # noqa: BLE001 - isolate one update from the batch.
            logger.warning(
                "Telegram webhook update processing failed",
                extra={"update_id": update_id, "error": _safe_error_text(exc)},
            )
            retry_after = exc.retry_after if isinstance(exc, RetryableTelegramError) else None
            try:
                state = channel_storage.fail_webhook_update(
                    update_id,
                    error=_safe_error_text(exc),
                    now=moment,
                    retry_after=retry_after,
                )
            except Exception:  # noqa: BLE001 - lease will expire and re-deliver the row.
                logger.exception(
                    "Telegram webhook failure state could not be persisted",
                    extra={"update_id": update_id},
                )
                continue
            if state == "retrying":
                result["retrying"] += 1
            elif state == "failed":
                result["failed"] += 1
                telegram_webhook_failed_total.labels(reason="retry_exhausted").inc()
                current = channel_storage.get_webhook_update(update_id)
                attempts = (
                    int(current["attempts"])
                    if current
                    else get_notification_setting_int("TELEGRAM_WEBHOOK_MAX_ATTEMPTS")
                )
                _register_failed_problem_event(update_id, _safe_error_text(exc), attempts)
        else:
            if outcome == "processed":
                result["processed"] += 1
            elif outcome == "lease_lost":
                result["lease_lost"] += 1
    return result


def run_webhook_worker(
    stop_event: threading.Event,
    *,
    worker_id: str | None = None,
    poll_interval: float = 0.5,
    send_fn=send_telegram_message,
) -> None:
    owner = worker_id or f"oms4-webhook-{socket.gethostname()}-{uuid4()}"
    logger.info("Started Telegram webhook worker", extra={"lease_owner": owner})
    while not stop_event.is_set():
        try:
            stats = run_webhook_worker_once(owner, send_fn=send_fn)
        except Exception:  # noqa: BLE001 - reconnect on the next loop iteration.
            logger.warning("Telegram webhook worker iteration failed", exc_info=True)
            stop_event.wait(min(2.0, poll_interval * 4))
            continue
        if stats["claimed"] == 0:
            stop_event.wait(poll_interval)
    logger.info("Stopped Telegram webhook worker", extra={"lease_owner": owner})


def _main() -> None:
    stop_event = threading.Event()

    def _stop(_signum: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    channel_storage.migrate()
    migrate_notification_settings()
    run_webhook_worker(stop_event)


if __name__ == "__main__":
    _main()
