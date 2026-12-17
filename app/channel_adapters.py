from __future__ import annotations

import json
import logging
import string
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from app.channel_storage import decrypt_value, normalize_channel_address
from app.email_delivery import send_email_message
from app.settings import settings

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeliveryResult:
    provider_message_id: str | None
    status: str
    error_code: str | None = None
    retry_after_seconds: int | None = None


@dataclass(frozen=True)
class RenderedMessage:
    subject: str
    text: str


class ChannelAdapter:
    code: str = ""

    def send(self, binding: dict[str, Any], message: RenderedMessage) -> DeliveryResult:
        raise NotImplementedError


def _binding_address(binding: dict[str, Any], channel_code: str) -> str | None:
    encrypted = binding.get("address_encrypted")
    if encrypted:
        try:
            return normalize_channel_address(channel_code, decrypt_value(str(encrypted)))
        except Exception:  # noqa: BLE001 - malformed binding is a configuration problem.
            logger.error(
                "Channel binding address cannot be decrypted",
                extra={"error_code": "binding_address_invalid"},
            )
            return None
    external_id = binding.get("external_id")
    if external_id:
        return normalize_channel_address(channel_code, external_id)
    return None


class EmailAdapter(ChannelAdapter):
    code = "email"

    def send(self, binding: dict[str, Any], message: RenderedMessage) -> DeliveryResult:
        to = _binding_address(binding, "email")
        if not to:
            return DeliveryResult(None, "permanent_error", "email_address_missing")
        result = send_email_message(
            to=to,
            subject=message.subject,
            body=message.text,
            notification_id=str(binding.get("notification_id") or uuid4()),
        )
        if result.get("status") == "sent":
            return DeliveryResult(f"email-{uuid4().hex}", "sent")
        error_code = "smtp_permanent_error" if result.get("permanent") else "smtp_retryable_error"
        status = "permanent_error" if result.get("permanent") else "retryable_error"
        return DeliveryResult(None, status, error_code)


class TelegramAdapter(ChannelAdapter):
    code = "telegram"

    def send(self, binding: dict[str, Any], message: RenderedMessage) -> DeliveryResult:
        chat_id = _binding_address(binding, "telegram")
        if not chat_id:
            return DeliveryResult(None, "permanent_error", "telegram_chat_missing")
        bot_token = settings.telegram_bot_token.strip()
        if not bot_token:
            return DeliveryResult(None, "permanent_error", "telegram_bot_token_missing")
        base_url = settings.telegram_api_base_url.rstrip("/")
        url = f"{base_url}/bot{bot_token}/sendMessage"
        body = json.dumps({"chat_id": chat_id, "text": message.text[:4096]}).encode("utf-8")
        request = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(
                request,
                timeout=settings.oms4_delivery_request_timeout_seconds,
            ) as response:
                payload = json.loads(response.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as exc:
            try:
                payload = json.loads(exc.read().decode("utf-8") or "{}")
            except (ValueError, OSError):
                payload = {}
            if exc.code == 403:
                return DeliveryResult(None, "permanent_error", "bot_blocked")
            if exc.code == 429:
                retry_after = None
                parameters = payload.get("parameters") if isinstance(payload, dict) else None
                if isinstance(parameters, dict):
                    candidate = parameters.get("retry_after")
                    if isinstance(candidate, int) and candidate > 0:
                        retry_after = candidate
                return DeliveryResult(
                    None,
                    "retryable_error",
                    "telegram_rate_limited",
                    retry_after,
                )
            if exc.code >= 500 or exc.code == 408:
                return DeliveryResult(None, "retryable_error", f"telegram_http_{exc.code}")
            return DeliveryResult(None, "permanent_error", f"telegram_http_{exc.code}")
        except (urllib.error.URLError, TimeoutError, OSError):
            return DeliveryResult(None, "retryable_error", "telegram_unreachable")
        except ValueError:
            return DeliveryResult(None, "retryable_error", "telegram_bad_response")

        if not isinstance(payload, dict) or not payload.get("ok", False):
            return DeliveryResult(None, "permanent_error", "telegram_bad_response")
        result = payload.get("result")
        provider_id = None
        if isinstance(result, dict) and result.get("message_id") is not None:
            provider_id = str(result["message_id"])
        return DeliveryResult(provider_id, "sent")


class _SafeParams(dict):
    def __missing__(self, key: str) -> str:
        return "{" + key + "}"


def _format_pay(value: Any) -> str:
    if isinstance(value, dict):
        rate = value.get("rate")
        currency = value.get("currency")
        unit = value.get("unit")
        total = value.get("total")
        parts = []
        if rate is not None:
            suffix = ""
            if currency:
                suffix += f" {currency}"
            if unit:
                suffix += f"/{unit}"
            parts.append(f"{rate}{suffix}")
        if total is not None:
            parts.append(f"итого {total}" + (f" {currency}" if currency else ""))
        if parts:
            return ", ".join(parts)
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    if value is None:
        return ""
    return str(value)


def render_offer_message(
    template: dict[str, Any],
    params: dict[str, Any],
    *,
    channel_code: str,
) -> RenderedMessage:
    formatted_params = dict(params)
    formatted_params["pay"] = _format_pay(params.get("pay"))
    safe = _SafeParams(formatted_params)
    subject = template.get("subject") or ""
    body = template.get("body") or ""
    subject_text = string.Formatter().vformat(str(subject), (), safe)
    body_text = string.Formatter().vformat(str(body), (), safe)
    if channel_code == "telegram":
        body_text = body_text[:4096]
    return RenderedMessage(subject=subject_text, text=body_text)


ADAPTERS: dict[str, ChannelAdapter] = {
    "email": EmailAdapter(),
    "telegram": TelegramAdapter(),
}


def get_adapter(channel_code: str) -> ChannelAdapter:
    adapter = ADAPTERS.get(channel_code)
    if adapter is None:
        raise ValueError(f"Unsupported channel: {channel_code}")
    return adapter


class TelegramRateLimiter:
    """In-process limiter: about 30 messages/sec globally and 1 message/sec per chat."""

    def __init__(
        self,
        *,
        messages_per_second: int | None = None,
        chat_messages_per_second: int | None = None,
        clock=time.monotonic,
        sleep=time.sleep,
    ) -> None:
        self.global_interval = 1.0 / max(
            1, int(messages_per_second or settings.telegram_bot_messages_per_second)
        )
        self.chat_interval = 1.0 / max(
            1, int(chat_messages_per_second or settings.telegram_chat_messages_per_second)
        )
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._last_global: float | None = None
        self._last_by_chat: dict[str, float] = {}

    def acquire(self, chat_id: str) -> None:
        while True:
            with self._lock:
                now = self._clock()
                delay = 0.0
                if self._last_global is not None:
                    delay = max(delay, self._last_global + self.global_interval - now)
                last_chat = self._last_by_chat.get(chat_id)
                if last_chat is not None:
                    delay = max(delay, last_chat + self.chat_interval - now)
                if delay <= 0:
                    self._last_global = now
                    self._last_by_chat[chat_id] = now
                    return
            self._sleep(delay)
