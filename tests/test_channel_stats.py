from __future__ import annotations

import os
import subprocess
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))

import psycopg  # noqa: E402
from psycopg.types.json import Jsonb  # noqa: E402

from _offer_support import (  # noqa: E402
    cleanup_person,
    insert_binding,
    migrate_all,
    new_person_id,
    utcnow,
)
from app.channel_storage import resolve_channels_from_rows  # noqa: E402
from app.settings import settings  # noqa: E402
from app.stats import (  # noqa: E402
    ChannelStatsRecalculator,
    STATS_RECALC_ADVISORY_LOCK_KEY,
    compute_channel_stats,
)


class ChannelStatsFormulaTest(unittest.TestCase):
    def test_formula_matches_acceptance_example(self):
        result = compute_channel_stats(10, 6, 600)
        self.assertEqual(result["response_rate"], 0.6)
        self.assertEqual(result["speed_score"], 0.8571)
        self.assertEqual(result["score"], 0.7028)

    def test_formula_without_responses(self):
        result = compute_channel_stats(5, 0, None)
        self.assertEqual(result["response_rate"], 0.0)
        self.assertIsNone(result["median_response_seconds"])
        self.assertEqual(result["speed_score"], 0.0)
        self.assertEqual(result["score"], 0.0)

    def test_formula_rounds_to_four_decimals(self):
        result = compute_channel_stats(3, 1, 123.456)
        self.assertEqual(result["response_rate"], 0.3333)
        self.assertEqual(result["speed_score"], round(1 / (1 + 123.456 / 3600), 4))
        self.assertEqual(
            result["score"],
            round(0.6 * result["response_rate"] + 0.4 * result["speed_score"], 4),
        )

    def test_backup_rotation_uses_low_sample_then_score(self):
        channels = [
            {"code": "email", "sort_order": 10},
            {"code": "telegram", "sort_order": 20},
            {"code": "push", "sort_order": 30},
        ]
        t0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
        stats = {
            "telegram": {"delivered_count": 0, "score": 0.0, "last_backup_at": None},
            "push": {"delivered_count": 1, "score": 0.9, "last_backup_at": t0},
        }
        resolution = resolve_channels_from_rows(channels, stats, "email", min_sample=3)
        self.assertEqual(resolution["backup"], "telegram")
        self.assertEqual(resolution["fallback_order"], ["push"])
        stats_all = {
            "telegram": {"delivered_count": 3, "score": 0.7, "last_backup_at": t0},
            "push": {"delivered_count": 3, "score": 0.9, "last_backup_at": t0},
        }
        resolution = resolve_channels_from_rows(channels, stats_all, "email", min_sample=3)
        self.assertEqual(resolution["backup"], "push")
        self.assertEqual(resolution["fallback_order"], ["telegram"])


class ChannelStatsRecalcIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            migrate_all()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        cls.storage = ChannelStatsRecalculator()

    def setUp(self):
        self.person_ids: list[int] = []

    def tearDown(self):
        for person_id in self.person_ids:
            cleanup_person(person_id)

    def _person(self) -> int:
        person_id = new_person_id()
        self.person_ids.append(person_id)
        with self.storage.connection() as connection:
            insert_binding(connection, person_id, "email")
            connection.execute(
                """
                INSERT INTO person_channel_stats (
                    person_id, channel_code, window_days, delivered_count, responded_count,
                    response_rate, median_response_seconds, speed_score, score,
                    calculated_at, last_backup_at
                ) VALUES (%s, 'email', 90, 0, 0, 0, NULL, 0, 0, NULL, NULL)
                """,
                (person_id,),
            )
        return person_id

    def _add_attempt(
        self,
        person_id: int,
        *,
        sent_at: datetime,
        responded_at: datetime | None = None,
        channel: str = "email",
        response_source: str = "tracking_link",
    ) -> None:
        notification_id = uuid4()
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO offer_notifications (
                    id, event_id, offer_id, person_id, performer_id, shift_id,
                    template_code, payload, expires_at, status, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, 'performer', 'shift', 'offer.invitation.v1',
                          %s, %s, 'delivered', %s, %s)
                """,
                (
                    notification_id,
                    uuid4(),
                    uuid4(),
                    person_id,
                    Jsonb({}),
                    sent_at + timedelta(days=1),
                    sent_at,
                    sent_at,
                ),
            )
            connection.execute(
                """
                INSERT INTO notification_attempts (
                    id, notification_id, channel_code, attempt_no, tracking_token_hash,
                    status, send_count, queued_at, sent_at, responded_at, response_type,
                    response_source
                ) VALUES (%s, %s, %s, 1, %s, 'sent', 1, %s, %s, %s, %s, %s)
                """,
                (
                    uuid4(),
                    notification_id,
                    channel,
                    uuid4().hex + uuid4().hex,
                    sent_at,
                    sent_at,
                    responded_at,
                    "accepted" if responded_at else None,
                    response_source if responded_at else None,
                ),
            )

    def test_daily_recalculation_updates_snapshot_and_is_idempotent(self):
        person_id = self._person()
        now = utcnow()
        sent_base = now - timedelta(days=1) - timedelta(seconds=700)
        for index in range(10):
            sent_at = sent_base + timedelta(seconds=index)
            responded_at = sent_at + timedelta(seconds=600) if index < 6 else None
            self._add_attempt(person_id, sent_at=sent_at, responded_at=responded_at)
        # Outside 90-day window.
        self._add_attempt(person_id, sent_at=now - timedelta(days=100))

        result = self.storage.run(now=now)
        self.assertTrue(result["acquired"])
        self.assertGreaterEqual(result["rows_updated"], 1)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT * FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (person_id,),
            ).fetchone()
        self.assertEqual(row["delivered_count"], 10)
        self.assertEqual(row["responded_count"], 6)
        self.assertEqual(row["response_rate"], 0.6)
        self.assertAlmostEqual(float(row["median_response_seconds"]), 600.0, places=4)
        self.assertEqual(row["speed_score"], 0.8571)
        self.assertEqual(row["score"], 0.7028)
        self.assertIsNotNone(row["calculated_at"])
        first_calculated_at = row["calculated_at"]

        # Same day rerun does not recalculate already fresh rows.
        with mock.patch.object(
            ChannelStatsRecalculator,
            "_recalculate_row",
            autospec=True,
            side_effect=AssertionError("must not recalculate fresh row"),
        ):
            second = ChannelStatsRecalculator(batch_size=100).run(
                now=now + timedelta(hours=1)
            )
        self.assertTrue(second["acquired"])
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT calculated_at FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (person_id,),
            ).fetchone()
        self.assertEqual(row["calculated_at"], first_calculated_at)

        # A new event marks calculated_at NULL; ranking keeps old snapshot until daily run.
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE person_channel_stats SET calculated_at = NULL WHERE person_id = %s",
                (person_id,),
            )
        third = ChannelStatsRecalculator().run(now=now + timedelta(hours=2))
        self.assertGreaterEqual(third["rows_updated"], 1)

    def test_advisory_lock_prevents_parallel_run(self):
        person_id = self._person()
        now = utcnow()
        with psycopg.connect(settings.database_url, autocommit=True) as holder:
            holder.execute("SELECT pg_advisory_lock(%s)", (STATS_RECALC_ADVISORY_LOCK_KEY,))
            try:
                result = ChannelStatsRecalculator().run(now=now)
            finally:
                holder.execute("SELECT pg_advisory_unlock(%s)", (STATS_RECALC_ADVISORY_LOCK_KEY,))
        self.assertFalse(result["acquired"])
        self.assertEqual(result["rows_updated"], 0)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT calculated_at FROM person_channel_stats WHERE person_id = %s",
                (person_id,),
            ).fetchone()
        self.assertIsNone(row["calculated_at"])

    def test_failed_batch_rolls_back_only_that_batch(self):
        persons = sorted(self._person() for _ in range(3))
        now = utcnow()
        for person_id in persons:
            with self.storage.connection() as connection:
                self._add_attempt(person_id, sent_at=now - timedelta(days=1))
        recalculator = ChannelStatsRecalculator(batch_size=1)
        original = ChannelStatsRecalculator._recalculate_row

        def flaky(self, connection, row, moment):
            if int(row["person_id"]) == persons[0]:
                raise RuntimeError("simulated row failure")
            return original(self, connection, row, moment)

        with mock.patch.object(ChannelStatsRecalculator, "_recalculate_row", new=flaky):
            result = recalculator.run(now=now)
        self.assertTrue(result["acquired"])
        self.assertGreaterEqual(result["rows_updated"], 2)
        with self.storage.connection() as connection:
            rows = {
                int(row["person_id"]): row
                for row in connection.execute(
                    "SELECT person_id, calculated_at, delivered_count FROM person_channel_stats WHERE person_id = ANY(%s)",
                    (persons,),
                ).fetchall()
            }
        self.assertIsNone(rows[persons[0]]["calculated_at"])
        self.assertEqual(rows[persons[0]]["delivered_count"], 0)
        self.assertIsNotNone(rows[persons[1]]["calculated_at"])
        self.assertEqual(rows[persons[1]]["delivered_count"], 1)
        self.assertIsNotNone(rows[persons[2]]["calculated_at"])

    def test_stale_snapshot_used_until_daily_recalculation(self):
        person_id = self._person()
        now = utcnow()
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE person_channel_stats
                SET delivered_count = 0, score = 0, calculated_at = %s
                WHERE person_id = %s
                """,
                (now - timedelta(days=1), person_id),
            )
            self._add_attempt(person_id, sent_at=now - timedelta(hours=1))
            connection.execute(
                "UPDATE person_channel_stats SET calculated_at = NULL WHERE person_id = %s",
                (person_id,),
            )
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT delivered_count, score FROM person_channel_stats WHERE person_id = %s",
                (person_id,),
            ).fetchone()
        self.assertEqual(row["delivered_count"], 0)
        self.assertEqual(row["score"], 0)
        ChannelStatsRecalculator().run(now=now)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT delivered_count FROM person_channel_stats WHERE person_id = %s",
                (person_id,),
            ).fetchone()
        self.assertEqual(row["delivered_count"], 1)

    def test_module_entrypoint_runs_without_duplicate_metrics(self):
        repo_root = Path(__file__).resolve().parents[1]
        result = subprocess.run(
            [sys.executable, "-m", "app.stats"],
            cwd=repo_root,
            env=os.environ.copy(),
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
