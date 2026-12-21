from __future__ import annotations

import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Any

from app.notification_settings import (
    get_notification_setting_int,
    migrate_notification_settings,
)
from app.offer_delivery import (
    _as_utc,
    _command_for_attempt,
    notification_attempt_total,
    offer_delivery_storage,
)
from app.rabbitmq import publish_channel_command
from app.settings import settings

logger = logging.getLogger(__name__)

BATCH_LIMIT = 200


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class OfferDeliveryReconciler:
    def __init__(self, *, storage=None, publisher=None) -> None:
        self.storage = storage or offer_delivery_storage
        self.publisher = publisher or publish_channel_command

    def _publish(self, commands: list[tuple[str, dict[str, Any]]]) -> None:
        for channel_code, command in commands:
            try:
                self.publisher(channel_code, command)
            except Exception:  # noqa: BLE001 - queued attempts are retried on the next tick.
                logger.warning(
                    "Failed to publish reconciled channel command",
                    extra={
                        "error_code": "publish_failed",
                        "queue": f"oms4.channel.{channel_code}.send",
                        "routing_key": f"channel.{channel_code}.send",
                    },
                )

    def reconcile_once(self, now: datetime | None = None) -> dict[str, int]:
        moment = now or utcnow()
        counts = {
            "expired_notifications": 0,
            "cancelled_expired_attempts": 0,
            "expired_urls": 0,
            "deleted_rate_limits": 0,
            "requeued_attempts": 0,
            "requeued_leasing_attempts": 0,
            "ambiguous_failed": 0,
        }
        commands: list[tuple[str, dict[str, Any]]] = []
        with self.storage.connection() as connection:
            with connection.transaction():
                expired_rows = connection.execute(
                    """
                    SELECT n.id
                    FROM offer_notifications n
                    WHERE n.status IN ('queued', 'delivering')
                      AND n.expires_at IS NOT NULL
                      AND n.expires_at <= %s
                      AND NOT EXISTS (
                          SELECT 1 FROM notification_attempts a
                          WHERE a.notification_id = n.id AND a.status IN ('sent', 'delivered')
                      )
                    ORDER BY n.expires_at
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (moment, BATCH_LIMIT),
                ).fetchall()
                for item in expired_rows:
                    if self.storage._expire_notification(connection, item["id"], moment):
                        counts["expired_notifications"] += 1

                expired_attempts = connection.execute(
                    """
                    UPDATE notification_attempts a
                    SET status = 'cancelled', error_code = 'offer_expired',
                        lease_owner = NULL, lease_expires_at = NULL
                    FROM offer_notifications n
                    WHERE a.notification_id = n.id
                      AND a.status = 'queued'
                      AND n.status IN ('queued', 'delivering', 'delivered')
                      AND n.expires_at IS NOT NULL
                      AND n.expires_at <= %s
                    RETURNING a.channel_code
                    """,
                    (moment,),
                ).fetchall()
                for item in expired_attempts:
                    notification_attempt_total.labels(
                        channel=str(item["channel_code"]), status="cancelled"
                    ).inc()
                counts["cancelled_expired_attempts"] = len(expired_attempts)

                url_result = connection.execute(
                    """
                    UPDATE offer_notifications
                    SET offer_url_encrypted = NULL, updated_at = %s
                    WHERE offer_url_encrypted IS NOT NULL
                      AND expires_at IS NOT NULL
                      AND expires_at + make_interval(days => %s) <= %s
                    """,
                    (
                        moment,
                        int(get_notification_setting_int("OFFER_URL_RETENTION_DAYS")),
                        moment,
                    ),
                )
                counts["expired_urls"] = max(0, int(url_result.rowcount or 0))

                rate_limit_result = connection.execute(
                    """
                    DELETE FROM offer_link_rate_limits
                    WHERE window_started_at <= %s
                    """,
                    (
                        moment
                        - timedelta(
                            seconds=int(settings.offer_link_rate_limit_retention_seconds)
                        ),
                    ),
                )
                counts["deleted_rate_limits"] = max(
                    0, int(rate_limit_result.rowcount or 0)
                )

                stale_queued = connection.execute(
                    """
                    SELECT a.id, a.notification_id, a.channel_code
                    FROM notification_attempts a
                    JOIN offer_notifications n ON n.id = a.notification_id
                    WHERE a.status = 'queued'
                      AND a.lease_owner IS NULL
                      AND a.queued_at <= %s
                      AND n.status IN ('queued', 'delivering', 'delivered')
                      AND (n.expires_at IS NULL OR n.expires_at > %s)
                    ORDER BY a.queued_at, a.id
                    LIMIT %s
                    FOR UPDATE OF a SKIP LOCKED
                    """,
                    (
                        moment - timedelta(seconds=settings.notification_requeue_after_seconds),
                        moment,
                        BATCH_LIMIT,
                    ),
                ).fetchall()
                for item in stale_queued:
                    connection.execute(
                        "UPDATE notification_attempts SET queued_at = %s WHERE id = %s",
                        (moment, item["id"]),
                    )
                    commands.append(
                        (
                            str(item["channel_code"]),
                            _command_for_attempt(item["id"], item["notification_id"], str(item["channel_code"])),
                        )
                    )
                    counts["requeued_attempts"] += 1

                expired_leases = connection.execute(
                    """
                    SELECT a.id, a.notification_id, a.channel_code, a.send_count,
                           n.status AS notification_status
                    FROM notification_attempts a
                    JOIN offer_notifications n ON n.id = a.notification_id
                    WHERE a.status = 'sending'
                      AND a.lease_expires_at IS NOT NULL
                      AND a.lease_expires_at <= %s
                    ORDER BY a.lease_expires_at, a.id
                    LIMIT %s
                    FOR UPDATE OF a SKIP LOCKED
                    """,
                    (moment, BATCH_LIMIT),
                ).fetchall()
                for item in expired_leases:
                    notification = connection.execute(
                        "SELECT * FROM offer_notifications WHERE id = %s FOR UPDATE",
                        (item["notification_id"],),
                    ).fetchone()
                    if notification is None:
                        continue
                    notif_status = str(notification["status"])
                    if notif_status in {"cancelled", "expired", "failed"}:
                        error_code = (
                            "offer_lost"
                            if notif_status == "cancelled"
                            else "offer_expired"
                            if notif_status == "expired"
                            else "notification_failed"
                        )
                        connection.execute(
                            """
                            UPDATE notification_attempts
                            SET status = 'cancelled', error_code = %s,
                                lease_owner = NULL, lease_expires_at = NULL
                            WHERE id = %s AND status = 'sending'
                            """,
                            (error_code, item["id"]),
                        )
                        notification_attempt_total.labels(
                            channel=str(item["channel_code"]), status="cancelled"
                        ).inc()
                        continue
                    if int(item["send_count"] or 0) < get_notification_setting_int(
                        "NOTIFICATION_MAX_SEND_ATTEMPTS"
                    ):
                        connection.execute(
                            """
                            UPDATE notification_attempts
                            SET status = 'queued', lease_owner = NULL, lease_expires_at = NULL,
                                queued_at = %s
                            WHERE id = %s AND status = 'sending'
                            """,
                            (moment, item["id"]),
                        )
                        notification_attempt_total.labels(
                            channel=str(item["channel_code"]), status="queued"
                        ).inc()
                        commands.append(
                            (
                                str(item["channel_code"]),
                                _command_for_attempt(
                                    item["id"], item["notification_id"], str(item["channel_code"])
                                ),
                            )
                        )
                        counts["requeued_leasing_attempts"] += 1
                    else:
                        connection.execute(
                            """
                            UPDATE notification_attempts
                            SET status = 'failed', error_code = 'send_ambiguous',
                                lease_owner = NULL, lease_expires_at = NULL
                            WHERE id = %s AND status = 'sending'
                            """,
                            (item["id"],),
                        )
                        notification_attempt_total.labels(
                            channel=str(item["channel_code"]), status="failed"
                        ).inc()
                        counts["ambiguous_failed"] += 1
                        fallback = self.storage.launch_next_channel(
                            connection, item["notification_id"], now=moment
                        )
                        if fallback:
                            commands.append((fallback["channel_code"], fallback["command"]))
        self._publish(commands)
        return counts


def reconcile_once(now: datetime | None = None) -> dict[str, int]:
    return OfferDeliveryReconciler().reconcile_once(now)


def run_reconciler(
    stop_event: threading.Event,
    *,
    reconciler: OfferDeliveryReconciler | None = None,
    interval_seconds: float | None = None,
) -> None:
    instance = reconciler or OfferDeliveryReconciler()
    interval = (
        float(interval_seconds)
        if interval_seconds is not None
        else float(settings.notification_reconciler_interval_seconds)
    )
    logger.info("Offer delivery reconciler started", extra={"result": "started"})
    while not stop_event.is_set():
        try:
            instance.reconcile_once()
        except Exception:  # noqa: BLE001 - reconciler must survive transient errors.
            logger.exception("Offer delivery reconciler iteration failed")
        stop_event.wait(max(0.1, interval))
    logger.info("Offer delivery reconciler stopped", extra={"result": "stopped"})


def main() -> None:
    from app.channel_storage import channel_storage
    from app.logging_config import configure_logging

    configure_logging()
    channel_storage.migrate()
    offer_delivery_storage.migrate()
    migrate_notification_settings()
    stop_event = threading.Event()
    run_reconciler(stop_event)


if __name__ == "__main__":
    main()
