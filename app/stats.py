from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from prometheus_client import Counter, Gauge
from psycopg.rows import dict_row

from app.notification_settings import get_notification_setting_int
from app.problem_events import METRICS_REGISTRY
from app.settings import settings

if __name__ == "__main__":
    # ``python -m app.stats`` executes this file twice (as __main__ and app.stats);
    # delegate before registering process-wide Prometheus collectors.
    from app.stats import main as _stats_main

    raise SystemExit(_stats_main())

logger = logging.getLogger(__name__)

STATS_RECALC_ADVISORY_LOCK_KEY = 7304006

stats_lag_seconds = Gauge(
    "oms4_stats_lag_seconds",
    "Age in seconds of the last successful daily channel statistics recalculation.",
    registry=METRICS_REGISTRY,
)
stats_recalc_rows_total = Counter(
    "oms4_stats_recalc_rows_total",
    "Channel statistics rows recalculated by the daily job.",
    ["result"],
    registry=METRICS_REGISTRY,
)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def compute_channel_stats(
    delivered_count: int,
    responded_count: int,
    median_response_seconds: float | None,
) -> dict[str, Any]:
    """Pure implementation of channel ranking formulas."""
    delivered = max(0, int(delivered_count or 0))
    responded = max(0, int(responded_count or 0))
    if delivered == 0:
        response_rate = 0.0
    else:
        response_rate = round(min(1.0, responded / delivered), 4)
    if median_response_seconds is None:
        median = None
        speed_score = 0.0
    else:
        median = float(median_response_seconds)
        speed_score = round(1.0 / (1.0 + median / 3600.0), 4)
    score = round(0.6 * response_rate + 0.4 * speed_score, 4)
    return {
        "delivered_count": delivered,
        "responded_count": responded,
        "response_rate": response_rate,
        "median_response_seconds": median,
        "speed_score": speed_score,
        "score": score,
    }


def resolve_channels_in_tx(
    connection: Any,
    person_id: int,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Resolve primary/backup using the last persisted daily statistics snapshot."""
    del now
    from app.channel_storage import resolve_channels_from_rows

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
    person_id: int,
    now: datetime | None = None,
) -> dict[str, Any]:
    from app.channel_storage import channel_storage

    return channel_storage.resolve_notification_channels(person_id, now)


def _epoch_seconds(value: datetime | None) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return float(value)


class ChannelStatsRecalculator:
    """Daily recalculation job using advisory lock and per-batch transactions."""

    def __init__(self, *, connection_factory=None, batch_size: int | None = None) -> None:
        self._connection_factory = connection_factory
        self.batch_size = batch_size
        self._run_batch_limit: int | None = None
        self._run_window_days: int | None = None

    def connection(self):
        if self._connection_factory is not None:
            return self._connection_factory()
        import psycopg

        return psycopg.connect(settings.database_url, row_factory=dict_row)

    def _batch_limit(self) -> int:
        if self.batch_size is not None:
            return max(1, int(self.batch_size))
        if self._run_batch_limit is not None:
            return self._run_batch_limit
        return max(1, get_notification_setting_int("NOTIFICATION_STATS_RECALC_BATCH"))

    @staticmethod
    def _exclusion_sql(failed_keys: set[tuple[int, str]]) -> tuple[str, list[Any]]:
        if not failed_keys:
            return "", []
        clauses = []
        params: list[Any] = []
        for person_id, channel_code in sorted(failed_keys):
            clauses.append("(person_id = %s AND channel_code = %s)")
            params.extend([person_id, channel_code])
        return " AND NOT (" + " OR ".join(clauses) + ")", params

    def _fetch_batch(
        self,
        connection: Any,
        failed_keys: set[tuple[int, str]],
        now: datetime,
    ) -> list[dict[str, Any]]:
        exclusion_sql, exclusion_params = self._exclusion_sql(failed_keys)
        query = f"""
            SELECT person_id, channel_code, window_days, calculated_at
            FROM person_channel_stats
            WHERE (
                calculated_at IS NULL
                OR (calculated_at AT TIME ZONE 'UTC')::date < (%s AT TIME ZONE 'UTC')::date
            ){exclusion_sql}
            ORDER BY calculated_at NULLS FIRST, person_id, channel_code
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        """
        params = [now, *exclusion_params, self._batch_limit()]
        return list(connection.execute(query, params).fetchall())

    def _recalculate_row(self, connection: Any, row: dict[str, Any], now: datetime) -> None:
        person_id = int(row["person_id"])
        channel_code = str(row["channel_code"])
        window_days = (
            self._run_window_days
            if self._run_window_days is not None
            else get_notification_setting_int("NOTIFICATION_STATS_WINDOW_DAYS")
        )
        aggregate = connection.execute(
            """
            WITH bounds AS (
                SELECT (%s::timestamptz - make_interval(days => %s)) AS cutoff
            )
            SELECT
                count(*) FILTER (
                    WHERE a.status IN ('sent', 'delivered')
                      AND a.sent_at IS NOT NULL
                      AND a.sent_at >= bounds.cutoff
                ) AS delivered_count,
                count(*) FILTER (
                    WHERE a.status IN ('sent', 'delivered')
                      AND a.sent_at IS NOT NULL
                      AND a.sent_at >= bounds.cutoff
                      AND a.responded_at IS NOT NULL
                      AND a.response_type IS NOT NULL
                      AND a.response_source IN ('tracking_link', 'single_delivery_fallback')
                ) AS responded_count,
                percentile_cont(0.5) WITHIN GROUP (
                    ORDER BY extract(epoch from (a.responded_at - a.sent_at))
                ) FILTER (
                    WHERE a.status IN ('sent', 'delivered')
                      AND a.sent_at IS NOT NULL
                      AND a.sent_at >= bounds.cutoff
                      AND a.responded_at IS NOT NULL
                      AND a.response_type IS NOT NULL
                      AND a.response_source IN ('tracking_link', 'single_delivery_fallback')
                ) AS median_response_seconds
            FROM notification_attempts a
            JOIN offer_notifications n ON n.id = a.notification_id
            CROSS JOIN bounds
            WHERE n.person_id = %s AND a.channel_code = %s
            """,
            (now, window_days, person_id, channel_code),
        ).fetchone()
        delivered = int(aggregate["delivered_count"] or 0)
        responded = int(aggregate["responded_count"] or 0)
        median = _epoch_seconds(aggregate["median_response_seconds"])
        computed = compute_channel_stats(delivered, responded, median)
        connection.execute(
            """
            UPDATE person_channel_stats
            SET window_days = %s,
                delivered_count = %s,
                responded_count = %s,
                response_rate = %s,
                median_response_seconds = %s,
                speed_score = %s,
                score = %s,
                calculated_at = %s
            WHERE person_id = %s AND channel_code = %s
            """,
            (
                window_days,
                computed["delivered_count"],
                computed["responded_count"],
                computed["response_rate"],
                computed["median_response_seconds"],
                computed["speed_score"],
                computed["score"],
                now,
                person_id,
                channel_code,
            ),
        )

    def run(self, now: datetime | None = None) -> dict[str, Any]:
        moment = now or utcnow()
        failed_keys: set[tuple[int, str]] = set()
        failed_batches_count = 0
        batches = 0
        rows_updated = 0
        with self.connection() as lock_connection:
            acquired_row = lock_connection.execute(
                "SELECT pg_try_advisory_lock(%s) AS acquired",
                (STATS_RECALC_ADVISORY_LOCK_KEY,),
            ).fetchone()
            acquired = bool(acquired_row and acquired_row["acquired"])
            if not acquired:
                logger.info("Channel stats recalculation skipped: advisory lock is held")
                return {"acquired": False, "batches": 0, "rows_updated": 0, "failed_batches": 0}
            self._run_batch_limit = max(
                1,
                int(
                    self.batch_size
                    if self.batch_size is not None
                    else get_notification_setting_int(
                        "NOTIFICATION_STATS_RECALC_BATCH"
                    )
                ),
            )
            self._run_window_days = int(
                get_notification_setting_int("NOTIFICATION_STATS_WINDOW_DAYS")
            )
            try:
                while True:
                    batch_keys: list[tuple[int, str]] | None = None
                    try:
                        with self.connection() as connection:
                            with connection.transaction():
                                rows = self._fetch_batch(connection, failed_keys, moment)
                                if not rows:
                                    break
                                batch_keys = [
                                    (int(item["person_id"]), str(item["channel_code"]))
                                    for item in rows
                                ]
                                for item in rows:
                                    self._recalculate_row(connection, item, moment)
                        batches += 1
                        rows_updated += len(rows)
                        stats_recalc_rows_total.labels(result="updated").inc(len(rows))
                    except Exception:  # noqa: BLE001 - one failed batch must not stop the run.
                        newly_failed = 0
                        if batch_keys:
                            for key in batch_keys:
                                if key not in failed_keys:
                                    failed_keys.add(key)
                                    newly_failed += 1
                        stats_recalc_rows_total.labels(result="failed").inc(max(1, newly_failed))
                        failed_batches_count += 1
                        logger.exception(
                            "Channel stats batch failed; rows remain for the next daily run",
                            extra={"result": "failed", "attempt_count": max(1, newly_failed)},
                        )
                        if batch_keys is None:
                            # Selection failed before rows were known; break to avoid a tight loop.
                            break
                stats_lag_seconds.set(0.0)
                return {
                    "acquired": True,
                    "batches": batches,
                    "rows_updated": rows_updated,
                    "failed_batches": failed_batches_count,
                }
            finally:
                self._run_batch_limit = None
                self._run_window_days = None
                try:
                    lock_connection.execute(
                        "SELECT pg_advisory_unlock(%s)",
                        (STATS_RECALC_ADVISORY_LOCK_KEY,),
                    )
                except Exception:  # noqa: BLE001 - releasing lock must not mask result.
                    logger.warning("Failed to release channel stats advisory lock", exc_info=True)


def refresh_stats_lag_metrics(now: datetime | None = None) -> None:
    try:
        from app.channel_storage import channel_storage

        moment = now or utcnow()
        with channel_storage.connection() as connection:
            row = connection.execute(
                "SELECT max(calculated_at) AS latest FROM person_channel_stats"
            ).fetchone()
        latest = row["latest"] if row else None
        if latest is None:
            stats_lag_seconds.set(0.0)
        else:
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            stats_lag_seconds.set(
                max(0.0, (moment - latest.astimezone(timezone.utc)).total_seconds())
            )
    except Exception:  # noqa: BLE001 - metrics must not break scraping.
        logger.warning("Failed to refresh channel stats lag metric", exc_info=True)


def main() -> int:
    from app.channel_storage import channel_storage
    from app.logging_config import configure_logging
    from app.notification_settings import migrate_notification_settings
    from app.offer_delivery import offer_delivery_storage

    configure_logging()
    channel_storage.migrate()
    offer_delivery_storage.migrate()
    migrate_notification_settings()
    result = ChannelStatsRecalculator().run()
    logger.info(
        "Channel stats recalculation finished",
        extra={"result": "processed" if result.get("acquired") else "skipped"},
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
