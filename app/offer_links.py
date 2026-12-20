from __future__ import annotations

import ipaddress
import logging
import math
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from fastapi import APIRouter, HTTPException, Request, status
from fastapi.responses import RedirectResponse
from prometheus_client import Counter

from app.channel_storage import channel_storage, sha256_hex, utcnow
from app.notification_settings import get_notification_setting_int
from app.offer_delivery import decrypt_offer_url, offer_delivery_storage
from app.problem_events import METRICS_REGISTRY

logger = logging.getLogger(__name__)

router = APIRouter()

offer_link_rate_limited_total = Counter(
    "oms4_offer_link_rate_limited_total",
    "Offer tracking link requests rejected by rate limit.",
    registry=METRICS_REGISTRY,
)

WINDOW_SECONDS = 60


class OfferLinkNotFound(Exception):
    def __init__(self) -> None:
        super().__init__("offer_link_not_found")


class OfferLinkRateLimited(Exception):
    def __init__(self, retry_after: int) -> None:
        super().__init__("offer_link_rate_limited")
        self.retry_after = max(1, int(retry_after))


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def normalize_ip(value: str | None) -> str:
    raw = (value or "").strip()
    if not raw:
        return "unknown"
    try:
        return str(ipaddress.ip_address(raw))
    except ValueError:
        return raw.lower()


def append_track_parameter(offer_url: str, token: str) -> str:
    parts = urlsplit(offer_url)
    query = [(key, value) for key, value in parse_qsl(parts.query, keep_blank_values=True) if key != "track"]
    query.append(("track", token))
    return urlunsplit(
        (parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment)
    )


class OfferLinkService:
    def __init__(self, storage=None) -> None:
        self.storage = storage or offer_delivery_storage

    def _connection(self):
        if hasattr(self.storage, "connection"):
            return self.storage.connection()
        return channel_storage.connection()

    def resolve_redirect(
        self,
        token: str,
        client_ip: str | None,
        *,
        now: datetime | None = None,
    ) -> str:
        moment = now or utcnow()
        token_hash = sha256_hex(token)
        if not token or len(token) > 512:
            raise OfferLinkNotFound()
        ip_hash = sha256_hex(normalize_ip(client_ip))
        rate_limit = max(
            1,
            get_notification_setting_int("OFFER_LINK_RATE_LIMIT_PER_MINUTE"),
        )
        try:
            with self._connection() as connection:
                with connection.transaction():
                    attempt = connection.execute(
                        """
                        SELECT a.*, n.offer_url_encrypted, n.status AS notification_status,
                               n.expires_at
                        FROM notification_attempts a
                        JOIN offer_notifications n ON n.id = a.notification_id
                        WHERE a.tracking_token_hash = %s
                        FOR UPDATE OF a
                        """,
                        (token_hash,),
                    ).fetchone()
                    if attempt is None:
                        raise OfferLinkNotFound()
                    expires_at = _as_utc(attempt.get("expires_at"))
                    if (
                        attempt.get("status") in {"cancelled", "failed"}
                        or attempt.get("notification_status") in {"cancelled", "expired", "failed"}
                        or (expires_at is not None and expires_at <= moment)
                    ):
                        raise OfferLinkNotFound()

                    dimensions = sorted(
                        [("ip", ip_hash), ("token", token_hash)],
                        key=lambda item: (item[0], item[1]),
                    )
                    records: list[dict[str, Any]] = []
                    for dimension, key_hash in dimensions:
                        connection.execute(
                            """
                            INSERT INTO offer_link_rate_limits (
                                dimension, key_hash, window_started_at, request_count, updated_at
                            ) VALUES (%s, %s, %s, 0, %s)
                            ON CONFLICT (dimension, key_hash) DO NOTHING
                            """,
                            (dimension, key_hash, moment, moment),
                        )
                        row = connection.execute(
                            """
                            SELECT * FROM offer_link_rate_limits
                            WHERE dimension = %s AND key_hash = %s
                            FOR UPDATE
                            """,
                            (dimension, key_hash),
                        ).fetchone()
                        window_started_at = _as_utc(row["window_started_at"])
                        request_count = int(row["request_count"] or 0)
                        reset = (moment - window_started_at) >= timedelta(seconds=WINDOW_SECONDS)
                        if reset:
                            window_started_at = moment
                            request_count = 0
                        records.append(
                            {
                                "dimension": dimension,
                                "key_hash": key_hash,
                                "window_started_at": window_started_at,
                                "request_count": request_count,
                            }
                        )
                    limited = next(
                        (item for item in records if item["request_count"] >= rate_limit),
                        None,
                    )
                    if limited is not None:
                        next_window = limited["window_started_at"] + timedelta(seconds=WINDOW_SECONDS)
                        retry_after = max(
                            1, math.ceil((next_window - moment).total_seconds())
                        )
                        raise OfferLinkRateLimited(retry_after)
                    for item in records:
                        connection.execute(
                            """
                            UPDATE offer_link_rate_limits
                            SET window_started_at = %s, request_count = %s, updated_at = %s
                            WHERE dimension = %s AND key_hash = %s
                            """,
                            (
                                item["window_started_at"],
                                item["request_count"] + 1,
                                moment,
                                item["dimension"],
                                item["key_hash"],
                            ),
                        )
                    connection.execute(
                        """
                        UPDATE notification_attempts
                        SET first_clicked_at = coalesce(first_clicked_at, %s)
                        WHERE id = %s
                        """,
                        (moment, attempt["id"]),
                    )
                    encrypted_url = attempt.get("offer_url_encrypted")
                    if not encrypted_url:
                        raise OfferLinkNotFound()
                    try:
                        offer_url = decrypt_offer_url(str(encrypted_url))
                    except Exception as exc:  # noqa: BLE001 - never log URL or ciphertext.
                        raise OfferLinkNotFound() from exc
        except OfferLinkRateLimited:
            offer_link_rate_limited_total.inc()
            raise
        return append_track_parameter(offer_url, token)

    def confirm(self, token: str, *, now: datetime | None = None) -> dict[str, Any]:
        if not token or len(token) > 512:
            raise OfferLinkNotFound()
        confirmer = getattr(self.storage, "confirm_tracking_link", None)
        if confirmer is None:
            confirmer = offer_delivery_storage.confirm_tracking_link
        result = confirmer(token, now=now)
        if result is None:
            raise OfferLinkNotFound()
        return result


offer_link_service = OfferLinkService()


def _client_ip(request: Request) -> str | None:
    if request.client is None:
        return None
    return request.client.host


@router.get("/offer-links/{token}")
def follow_offer_link(token: str, request: Request) -> RedirectResponse:
    try:
        location = offer_link_service.resolve_redirect(token, _client_ip(request))
    except OfferLinkNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "offer_link_not_found", "message": "Offer link was not found"},
        ) from exc
    except OfferLinkRateLimited as exc:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={
                "code": "offer_link_rate_limited",
                "message": "Too many offer link requests",
            },
            headers={"Retry-After": str(exc.retry_after)},
        ) from exc
    return RedirectResponse(url=location, status_code=status.HTTP_302_FOUND)


@router.post("/offer-links/{token}/confirm")
def confirm_offer_link(token: str) -> dict[str, bool]:
    try:
        offer_link_service.confirm(token)
    except OfferLinkNotFound as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "offer_link_not_found", "message": "Offer link was not found"},
        ) from exc
    return {"confirmed": True}
