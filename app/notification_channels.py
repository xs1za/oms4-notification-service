from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Response, status
from pydantic import BaseModel

from app.auth import (
    PerformerContext,
    get_performer_context,
    require_offer_notifications_consent,
)
from app.channel_storage import (
    ChannelStorage,
    LinkRateLimited,
    NotificationChannelError,
    channel_storage,
)
from app.settings import settings

logger = logging.getLogger(__name__)

router = APIRouter()


class PreferredChannelRequest(BaseModel):
    channel_code: str


@dataclass(frozen=True)
class TelegramSendResult:
    status: str
    retry_after: int | None = None
    error_code: str | None = None


def _error(exc: NotificationChannelError, headers: dict[str, str] | None = None) -> HTTPException:
    return HTTPException(
        status_code=exc.status_code,
        detail={"code": exc.code, "message": exc.message},
        headers=headers,
    )


def send_telegram_message(chat_id: str, text: str) -> TelegramSendResult:
    """Send a Telegram message without logging token, chat id or message text."""
    bot_token = settings.telegram_bot_token.strip()
    if not bot_token:
        return TelegramSendResult(status="permanent", error_code="telegram_bot_token_missing")
    url = f"{settings.telegram_api_base_url.rstrip('/')}/bot{bot_token}/sendMessage"
    body = json.dumps({"chat_id": chat_id, "text": text}).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as response:
            payload = json.loads(response.read().decode("utf-8") or "{}")
            if response.status == 200 and isinstance(payload, dict) and payload.get("ok", True):
                return TelegramSendResult(status="sent")
            return TelegramSendResult(status="retryable", error_code="telegram_bad_response")
    except urllib.error.HTTPError as exc:
        try:
            payload = json.loads(exc.read().decode("utf-8") or "{}")
        except (ValueError, OSError):
            payload = {}
        if exc.code == 403:
            return TelegramSendResult(status="blocked", error_code="telegram_bot_blocked")
        if exc.code == 429:
            retry_after = None
            parameters = payload.get("parameters") if isinstance(payload, dict) else None
            if isinstance(parameters, dict):
                candidate = parameters.get("retry_after")
                if isinstance(candidate, int) and candidate > 0:
                    retry_after = candidate
            return TelegramSendResult(
                status="retryable",
                retry_after=retry_after,
                error_code="telegram_rate_limited",
            )
        if exc.code >= 500:
            return TelegramSendResult(status="retryable", error_code=f"telegram_http_{exc.code}")
        return TelegramSendResult(status="permanent", error_code=f"telegram_http_{exc.code}")
    except (urllib.error.URLError, TimeoutError, OSError):
        return TelegramSendResult(status="retryable", error_code="telegram_unreachable")


def _storage() -> ChannelStorage:
    return channel_storage


@router.get("/notification-channels")
def get_notification_channels(
    performer: Annotated[PerformerContext, Depends(get_performer_context)],
) -> dict[str, Any]:
    return _storage().list_channels(performer.person_id)


@router.put("/notification-channels/preferred")
def update_preferred_channel(
    payload: PreferredChannelRequest,
    performer: Annotated[PerformerContext, Depends(require_offer_notifications_consent)],
) -> dict[str, Any]:
    try:
        return _storage().set_preferred_channel(performer.person_id, payload.channel_code)
    except NotificationChannelError as exc:
        raise _error(exc) from exc


@router.post("/notification-channels/telegram/link", status_code=status.HTTP_201_CREATED)
def create_telegram_link(
    performer: Annotated[PerformerContext, Depends(require_offer_notifications_consent)],
) -> dict[str, Any]:
    try:
        return _storage().create_telegram_link(performer.person_id)
    except LinkRateLimited as exc:
        raise _error(exc, headers={"Retry-After": str(exc.retry_after)}) from exc
    except NotificationChannelError as exc:
        raise _error(exc) from exc


@router.post("/notification-channels/telegram/link/{link_id}/confirm")
def confirm_telegram_link(
    link_id: str,
    performer: Annotated[PerformerContext, Depends(require_offer_notifications_consent)],
) -> dict[str, Any]:
    try:
        return _storage().confirm_telegram_link(performer.person_id, link_id)
    except NotificationChannelError as exc:
        raise _error(exc) from exc


@router.delete("/notification-channels/telegram", status_code=status.HTTP_204_NO_CONTENT)
def delete_telegram_link(
    performer: Annotated[PerformerContext, Depends(get_performer_context)],
) -> Response:
    try:
        _storage().delete_telegram(performer.person_id)
    except NotificationChannelError as exc:
        raise _error(exc) from exc
    return Response(status_code=status.HTTP_204_NO_CONTENT)
