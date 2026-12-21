from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

os.environ.setdefault("DATABASE_URL", "postgresql://oms4:oms4@localhost:5432/oms4")
os.environ.setdefault(
    "NOTIFICATION_ENCRYPTION_KEY",
    "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
)
os.environ.setdefault(
    "OFFER_URL_ENCRYPTION_KEY",
    "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
)

from app.channel_storage import ChannelStorage, encrypt_value, sha256_hex  # noqa: E402
from app.notification_settings import migrate_notification_settings  # noqa: E402
from app.notification_storage import NotificationStorage  # noqa: E402
from app.offer_delivery import (  # noqa: E402
    OfferDeliveryStorage,
    encrypt_tracking_token,
    new_tracking_token,
    tracking_token_hash,
)
from app.problem_event_store import ProblemEventStore  # noqa: E402
from app.settings import settings  # noqa: E402
from psycopg.types.json import Jsonb  # noqa: E402

TEST_ENCRYPTION_KEY = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def migrate_all() -> None:
    settings.notification_encryption_key = TEST_ENCRYPTION_KEY
    settings.offer_url_encryption_key = TEST_ENCRYPTION_KEY
    NotificationStorage().migrate()
    ProblemEventStore().migrate()
    ChannelStorage().migrate()
    OfferDeliveryStorage().migrate()
    migrate_notification_settings()


def new_person_id() -> int:
    return 900_000_000 + int(uuid4().hex[:8], 16)


def insert_binding(
    connection,
    person_id: int,
    channel_code: str,
    *,
    status: str = "active",
    address: str | None = None,
) -> object:
    binding_id = uuid4()
    if address is None:
        address = f"{channel_code}-{person_id}@example.com" if channel_code == "email" else f"-100{person_id}"
    normalized = address.strip().lower() if channel_code == "email" else address.strip()
    connection.execute(
        """
        INSERT INTO person_channel_bindings (
            id, person_id, channel_code, address_encrypted, address_hash,
            external_id, status, verified_at, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, NULL, %s, now(), now(), now())
        """,
        (
            binding_id,
            person_id,
            channel_code,
            encrypt_value(normalized),
            sha256_hex(normalized),
            status,
        ),
    )
    return binding_id


def cleanup_person(
    person_id: int,
    *,
    offer_ids: list | None = None,
    event_ids: list | None = None,
) -> None:
    storage = OfferDeliveryStorage()
    with storage.connection() as connection:
        attempts = connection.execute(
            """
            SELECT a.id, a.tracking_token_hash
            FROM notification_attempts a
            JOIN offer_notifications n ON n.id = a.notification_id
            WHERE n.person_id = %s
            """,
            (person_id,),
        ).fetchall()
        token_hashes = [row["tracking_token_hash"] for row in attempts if row.get("tracking_token_hash")]
        connection.execute(
            """
            DELETE FROM notification_attempts
            WHERE notification_id IN (
                SELECT id FROM offer_notifications WHERE person_id = %s
            )
            """,
            (person_id,),
        )
        connection.execute("DELETE FROM offer_notifications WHERE person_id = %s", (person_id,))
        if offer_ids:
            connection.execute("DELETE FROM offer_event_inbox WHERE aggregate_id = ANY(%s)", ([str(item) for item in offer_ids],))
        if event_ids:
            connection.execute("DELETE FROM offer_event_inbox WHERE event_id = ANY(%s)", ([str(item) for item in event_ids],))
        if token_hashes:
            connection.execute(
                "DELETE FROM offer_link_rate_limits WHERE dimension = 'token' AND key_hash = ANY(%s)",
                (token_hashes,),
            )
        connection.execute("DELETE FROM person_channel_preferences WHERE person_id = %s", (person_id,))
        connection.execute("DELETE FROM person_channel_stats WHERE person_id = %s", (person_id,))
        connection.execute("DELETE FROM person_channel_bindings WHERE person_id = %s", (person_id,))
        connection.execute(
            "DELETE FROM telegram_link_tokens WHERE person_id = %s",
            (person_id,),
        )


def delivery_requested_event(
    *,
    offer_id: str | None = None,
    person_id: int,
    event_id: str | None = None,
    version: int = 1,
    expires_at: datetime | None = None,
    extra_payload: dict | None = None,
) -> dict:
    offer_uuid = offer_id or str(uuid4())
    moment = utcnow()
    expires = expires_at or (moment + timedelta(hours=2))
    payload = {
        "offer_id": offer_uuid,
        "campaign_id": str(uuid4()),
        "shift_id": str(uuid4()),
        "performer_id": str(uuid4()),
        "person_id": person_id,
        "expires_at": expires.isoformat().replace("+00:00", "Z"),
        "template_code": "offer.invitation.v1",
        "shift": {
            "starts_at": (moment + timedelta(days=1)).isoformat().replace("+00:00", "Z"),
            "ends_at": (moment + timedelta(days=1, hours=8)).isoformat().replace("+00:00", "Z"),
            "timezone": "Europe/Moscow",
            "client_name": "ООО Ромашка",
            "object_name": "Кофейня на Ленина",
            "address": "Москва, ул. Ленина, 1",
            "pay": {"rate": "400.00", "currency": "RUB", "unit": "hour", "total": "3200.00"},
        },
    }
    if extra_payload:
        payload.update(extra_payload)
    return {
        "event_id": event_id or str(uuid4()),
        "event_type": "operations.offer.delivery_requested",
        "schema_version": 1,
        "occurred_at": moment.isoformat().replace("+00:00", "Z"),
        "producer": "OMS5",
        "aggregate_type": "offer",
        "aggregate_id": offer_uuid,
        "aggregate_version": version,
        "payload": payload,
    }


def response_event(
    event_type: str,
    *,
    offer_id: str,
    person_id: int,
    responded_at: datetime,
    version: int = 2,
    event_id: str | None = None,
) -> dict:
    return {
        "event_id": event_id or str(uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "occurred_at": responded_at.isoformat().replace("+00:00", "Z"),
        "producer": "OMS5",
        "aggregate_type": "offer",
        "aggregate_id": offer_id,
        "aggregate_version": version,
        "payload": {
            "offer_id": offer_id,
            "shift_id": str(uuid4()),
            "performer_id": str(uuid4()),
            "person_id": person_id,
            "responded_at": responded_at.isoformat().replace("+00:00", "Z"),
        },
    }


def lost_event(
    *,
    offer_id: str,
    person_id: int,
    responded_at: datetime | None = None,
    version: int = 2,
    reason: str = "won_by_other",
) -> dict:
    moment = responded_at or utcnow()
    return {
        "event_id": str(uuid4()),
        "event_type": "operations.offer.lost",
        "schema_version": 1,
        "occurred_at": moment.isoformat().replace("+00:00", "Z"),
        "producer": "OMS5",
        "aggregate_type": "offer",
        "aggregate_id": offer_id,
        "aggregate_version": version,
        "payload": {
            "offer_id": offer_id,
            "shift_id": str(uuid4()),
            "performer_id": str(uuid4()),
            "person_id": person_id,
            "responded_at": moment.isoformat().replace("+00:00", "Z"),
            "reason": reason,
        },
    }


def seed_offer_notification(
    connection,
    *,
    person_id: int,
    channels: list[str] | None = None,
    expires_at: datetime | None = None,
    offer_id: str | None = None,
    status: str = "queued",
) -> dict:
    channels = channels or ["email", "telegram"]
    offer_uuid = offer_id or str(uuid4())
    notification_id = uuid4()
    moment = utcnow()
    expires = expires_at or (moment + timedelta(hours=2))
    bindings: dict[str, object] = {}
    for channel in channels:
        binding = connection.execute(
            """
            SELECT id FROM person_channel_bindings
            WHERE person_id = %s AND channel_code = %s AND status = 'active'
            ORDER BY updated_at DESC LIMIT 1
            """,
            (person_id, channel),
        ).fetchone()
        if binding is None:
            raise AssertionError(f"missing active binding for {channel}")
        bindings[channel] = binding["id"]
    payload = {
        "offer_id": offer_uuid,
        "person_id": person_id,
        "shift": {
            "starts_at": (moment + timedelta(days=1)).isoformat().replace("+00:00", "Z"),
            "ends_at": (moment + timedelta(days=1, hours=8)).isoformat().replace("+00:00", "Z"),
            "timezone": "Europe/Moscow",
            "client_name": "ООО Ромашка",
            "object_name": "Кофейня на Ленина",
            "address": "Москва, ул. Ленина, 1",
            "pay": {"rate": "400.00", "currency": "RUB", "unit": "hour"},
        },
        "channel_order": channels,
    }
    connection.execute(
        """
        INSERT INTO offer_notifications (
            id, event_id, offer_id, person_id, performer_id, shift_id, template_code,
            payload, offer_url_encrypted, expires_at, status, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, 'offer.invitation.v1', %s, NULL, %s, %s, %s, %s)
        """,
        (
            notification_id,
            uuid4(),
            offer_uuid,
            person_id,
            str(uuid4()),
            str(uuid4()),
            Jsonb(payload),
            expires,
            status,
            moment,
            moment,
        ),
    )
    attempts: list[dict] = []
    for channel in channels:
        attempt_id = uuid4()
        token = new_tracking_token()
        token_hash = tracking_token_hash(token)
        connection.execute(
            """
            INSERT INTO notification_attempts (
                id, notification_id, channel_code, binding_id, attempt_no,
                tracking_token_hash, tracking_token_encrypted, status, send_count, queued_at
            ) VALUES (%s, %s, %s, %s, 1, %s, %s, 'queued', 0, %s)
            """,
            (
                attempt_id,
                notification_id,
                channel,
                bindings[channel],
                token_hash,
                encrypt_tracking_token(token),
                moment,
            ),
        )
        attempts.append(
            {
                "id": attempt_id,
                "channel_code": channel,
                "token": token,
                "token_hash": token_hash,
                "binding_id": bindings[channel],
            }
        )
    return {
        "notification_id": notification_id,
        "offer_id": offer_uuid,
        "attempts": attempts,
    }
