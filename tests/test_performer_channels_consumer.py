import json
import os
import threading
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock
from uuid import uuid4

os.environ.setdefault("DATABASE_URL", "postgresql://oms4:oms4@localhost:5432/oms4")
os.environ.setdefault(
    "NOTIFICATION_ENCRYPTION_KEY",
    "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
)

from app import kafka  # noqa: E402
from app import performer_consumer  # noqa: E402
from app.channel_storage import ChannelStorage, decrypt_value, encrypt_value, sha256_hex  # noqa: E402
from app.settings import settings  # noqa: E402


class FakeMessage:
    def __init__(self, payload):
        self._value = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
        self._topic = "people.performer.v1"
        self._partition = 0
        self._offset = 1

    def error(self):
        return None

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def key(self):
        return None


class FakeConsumer:
    messages_to_return = None

    def __init__(self, _config):
        messages = self.messages_to_return or [{"event_id": "kafka-1"}]
        self.messages = [FakeMessage(item) for item in messages]
        self.committed = []
        self.closed = False
        self.polls = 0

    def subscribe(self, _topics):
        return None

    def poll(self, _timeout):
        self.polls += 1
        if self.messages:
            return self.messages.pop(0)
        return None

    def commit(self, *, message, asynchronous):
        self.committed.append(message.offset())

    def close(self):
        self.closed = True


class KafkaConsumerOffsetTest(unittest.TestCase):
    def setUp(self):
        self.old_attempts = settings.kafka_handler_max_attempts
        settings.kafka_handler_max_attempts = 1

    def tearDown(self):
        settings.kafka_handler_max_attempts = self.old_attempts

    def test_successful_handler_commits_after_handler(self):
        created = []

        class Consumer(FakeConsumer):
            def __init__(self, config):
                super().__init__(config)
                created.append(self)

        stop_event = threading.Event()

        def handler(_payload, _metadata):
            stop_event.set()

        with mock.patch.object(kafka, "Consumer", Consumer):
            kafka.consume_events("people.performer.v1", "group", handler, stop_event=stop_event)
        consumer = created[0]
        self.assertEqual(consumer.committed, [1])
        self.assertTrue(consumer.closed)

    def test_handler_exception_does_not_commit_offset_when_record_fails(self):
        created = []

        class Consumer(FakeConsumer):
            def __init__(self, config):
                super().__init__(config)
                created.append(self)

        calls = []

        def handler(_payload, _metadata):
            calls.append(1)
            raise RuntimeError("boom")

        with (
            mock.patch.object(kafka, "Consumer", Consumer),
            mock.patch.object(kafka, "register_problem_event", side_effect=RuntimeError("db down")),
        ):
            kafka.consume_events("people.performer.v1", "group", handler)
        consumer = created[0]
        self.assertEqual(len(calls), 1)
        self.assertEqual(consumer.committed, [])
        self.assertTrue(consumer.closed)

    def test_handler_exception_records_problem_event_before_commit(self):
        created = []

        class Consumer(FakeConsumer):
            def __init__(self, config):
                super().__init__(config)
                created.append(self)

        stop_event = threading.Event()

        def handler(_payload, _metadata):
            raise RuntimeError("boom")

        def record(*_args, **_kwargs):
            stop_event.set()
            return {}

        with (
            mock.patch.object(kafka, "Consumer", Consumer),
            mock.patch.object(kafka, "register_problem_event", side_effect=record) as register,
        ):
            kafka.consume_events("people.performer.v1", "group", handler, stop_event=stop_event)
        consumer = created[0]
        self.assertEqual(register.call_count, 1)
        self.assertEqual(consumer.committed, [1])
        self.assertTrue(consumer.closed)

    def test_malformed_message_records_problem_event_before_commit(self):
        FakeConsumer.messages_to_return = [b"not-json"]
        try:
            created = []

            class Consumer(FakeConsumer):
                def __init__(self, config):
                    super().__init__(config)
                    created.append(self)

            stop_event = threading.Event()

            def record(*_args, **_kwargs):
                stop_event.set()
                return {}

            with (
                mock.patch.object(kafka, "Consumer", Consumer),
                mock.patch.object(kafka, "register_problem_event", side_effect=record) as register,
            ):
                kafka.consume_events(
                    "people.performer.v1",
                    "group",
                    lambda _payload, _meta: None,
                    stop_event=stop_event,
                )
            consumer = created[0]
            self.assertEqual(register.call_count, 1)
            self.assertEqual(consumer.committed, [1])
            self.assertTrue(consumer.closed)
        finally:
            FakeConsumer.messages_to_return = None

    def test_retry_then_success_commits_once(self):
        created = []
        settings.kafka_handler_max_attempts = 2

        class Consumer(FakeConsumer):
            def __init__(self, config):
                super().__init__(config)
                created.append(self)

        stop_event = threading.Event()
        calls = []

        def handler(_payload, _metadata):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("temporary")
            stop_event.set()

        with mock.patch.object(kafka, "Consumer", Consumer):
            kafka.consume_events("people.performer.v1", "group", handler, stop_event=stop_event)
        consumer = created[0]
        self.assertEqual(len(calls), 2)
        self.assertEqual(consumer.committed, [1])


class PerformerPayloadUnitTest(unittest.TestCase):
    def test_event_person_id_uses_duplicate_for_merged(self):
        self.assertEqual(
            performer_consumer._event_person_id(
                {"duplicate_person_id": "10", "canonical_person_id": "20"},
                "10",
                "people.merged",
            ),
            10,
        )
        self.assertEqual(
            performer_consumer._event_person_id({"person_id": "11"}, "11", "profile"), 11
        )
        self.assertIsNone(performer_consumer._event_person_id({}, None, "profile"))


class PerformerConsumerPostgresIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.storage = ChannelStorage()
        settings.notification_encryption_key = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
        try:
            cls.storage.migrate()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        from app.notification_storage import NotificationStorage
        from app.problem_event_store import ProblemEventStore

        NotificationStorage().migrate()
        ProblemEventStore().migrate()
        cls.storage.migrate()

    def setUp(self):
        settings.performer_consumer_max_attempts = 1
        self.person_id = 820_000_000 + int(uuid4().hex[:8], 16)
        self.other_person_id = self.person_id + 1
        self.event_ids: list[str] = []
        self.offer_ids: list[str] = []
        self._cleanup()

    def tearDown(self):
        self._cleanup()

    def _cleanup(self):
        person_ids = (self.person_id, self.other_person_id)
        with self.storage.connection() as connection:
            if self.event_ids:
                connection.execute(
                    "DELETE FROM performer_event_inbox WHERE event_id = ANY(%s)", (self.event_ids,)
                )
                connection.execute(
                    "DELETE FROM problem_events WHERE event_id = ANY(%s)", (self.event_ids,)
                )
            connection.execute(
                "DELETE FROM offer_notifications WHERE person_id IN (%s, %s)",
                person_ids,
            )
            connection.execute(
                "DELETE FROM telegram_link_tokens WHERE person_id IN (%s, %s)", person_ids
            )
            connection.execute(
                "DELETE FROM person_channel_preferences WHERE person_id IN (%s, %s)", person_ids
            )
            connection.execute(
                "DELETE FROM person_channel_stats WHERE person_id IN (%s, %s)", person_ids
            )
            connection.execute(
                "DELETE FROM person_channel_bindings WHERE person_id IN (%s, %s)", person_ids
            )

    def _profile_event(self, person_id, email, version=1, event_id=None):
        event_id = event_id or str(uuid4())
        self.event_ids.append(event_id)
        return {
            "event_id": event_id,
            "event_type": "people.performer_profile.changed",
            "schema_version": 1,
            "occurred_at": "2026-12-15T09:00:00Z",
            "aggregate_type": "person",
            "aggregate_id": str(person_id),
            "aggregate_version": version,
            "payload": {
                "person_id": str(person_id),
                "email": email,
                "profile_status": "active",
            },
        }

    def _merge_event(self, duplicate, canonical, version=1):
        event_id = str(uuid4())
        self.event_ids.append(event_id)
        return {
            "event_id": event_id,
            "event_type": "people.merged",
            "schema_version": 1,
            "occurred_at": "2026-12-15T10:00:00Z",
            "aggregate_type": "person",
            "aggregate_id": str(duplicate),
            "aggregate_version": version,
            "payload": {
                "duplicate_person_id": str(duplicate),
                "canonical_person_id": str(canonical),
                "merged_at": "2026-12-15T10:00:00Z",
            },
        }

    def _bindings(self, person_id):
        with self.storage.connection() as connection:
            return connection.execute(
                "SELECT * FROM person_channel_bindings WHERE person_id = %s ORDER BY created_at",
                (person_id,),
            ).fetchall()

    def test_email_sync_create_change_conflict_missing_and_repeat(self):
        first = self._profile_event(self.person_id, "First@Example.com", version=1)
        self.assertEqual(performer_consumer.process_performer_event(first), "processed")
        bindings = self._bindings(self.person_id)
        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0]["status"], "active")
        self.assertEqual(bindings[0]["address_hash"], sha256_hex("first@example.com"))
        self.assertEqual(decrypt_value(bindings[0]["address_encrypted"]), "first@example.com")
        with self.storage.connection() as connection:
            inbox_payload = connection.execute(
                "SELECT payload::text AS payload FROM performer_event_inbox WHERE event_id = %s",
                (first["event_id"],),
            ).fetchone()["payload"]
        self.assertNotIn("first@example.com", inbox_payload.lower())

        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO person_channel_stats (
                    person_id, channel_code, delivered_count, responded_count,
                    response_rate, median_response_seconds, speed_score, score, calculated_at
                ) VALUES (%s, 'email', 4, 2, 0.5, 300, 0.9, 0.66, now())
                """,
                (self.person_id,),
            )

        second = self._profile_event(self.person_id, "second@example.com", version=2)
        self.assertEqual(performer_consumer.process_performer_event(second), "processed")
        bindings = self._bindings(self.person_id)
        active = [row for row in bindings if row["status"] == "active"]
        disabled = [row for row in bindings if row["status"] == "disabled"]
        self.assertEqual(len(active), 1)
        self.assertEqual(len(disabled), 1)
        self.assertEqual(active[0]["address_hash"], sha256_hex("second@example.com"))
        self.assertIsNone(disabled[0]["address_encrypted"])
        self.assertIsNone(disabled[0]["address_hash"])
        with self.storage.connection() as connection:
            stats = connection.execute(
                "SELECT delivered_count FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(stats["delivered_count"], 4)

        # Same email is a no-op.
        same = self._profile_event(self.person_id, "second@example.com", version=3)
        self.assertEqual(performer_consumer.process_performer_event(same), "processed")
        self.assertEqual(len([r for r in self._bindings(self.person_id) if r["status"] == "active"]), 1)

        # Repeat of the same event_id is a no-op.
        self.assertEqual(performer_consumer.process_performer_event(second), "duplicate")

        # Conflict with another person keeps both existing bindings intact.
        other_event = self._profile_event(self.other_person_id, "other@example.com", version=1)
        self.assertEqual(performer_consumer.process_performer_event(other_event), "processed")
        conflict_event = self._profile_event(self.person_id, "other@example.com", version=4)
        self.assertEqual(performer_consumer.process_performer_event(conflict_event), "conflict")
        with self.storage.connection() as connection:
            inbox = connection.execute(
                "SELECT status, last_error FROM performer_event_inbox WHERE event_id = %s",
                (conflict_event["event_id"],),
            ).fetchone()
            problem = connection.execute(
                "SELECT error_code FROM problem_events WHERE event_id = %s",
                (conflict_event["event_id"],),
            ).fetchone()
        self.assertEqual(inbox["status"], "conflict")
        self.assertEqual(inbox["last_error"], "email_address_conflict")
        self.assertEqual(problem["error_code"], "email_address_conflict")
        active_self = [r for r in self._bindings(self.person_id) if r["status"] == "active"]
        self.assertEqual(active_self[0]["address_hash"], sha256_hex("second@example.com"))
        active_other = [r for r in self._bindings(self.other_person_id) if r["status"] == "active"]
        self.assertEqual(active_other[0]["address_hash"], sha256_hex("other@example.com"))

        # Missing email disables the active email binding.
        missing = self._profile_event(self.person_id, None, version=5)
        self.assertEqual(performer_consumer.process_performer_event(missing), "processed")
        self.assertEqual([r for r in self._bindings(self.person_id) if r["status"] == "active"], [])

    def test_stale_version_is_ignored(self):
        newer = self._profile_event(self.person_id, "newer@example.com", version=5)
        self.assertEqual(performer_consumer.process_performer_event(newer), "processed")
        stale = self._profile_event(self.person_id, "stale@example.com", version=4)
        self.assertEqual(performer_consumer.process_performer_event(stale), "ignored")
        active = [r for r in self._bindings(self.person_id) if r["status"] == "active"]
        self.assertEqual(len(active), 1)
        self.assertEqual(active[0]["address_hash"], sha256_hex("newer@example.com"))
        with self.storage.connection() as connection:
            inbox = connection.execute(
                "SELECT status FROM performer_event_inbox WHERE event_id = %s",
                (stale["event_id"],),
            ).fetchone()
        self.assertEqual(inbox["status"], "ignored")

    def test_people_merged_moves_bindings_preference_and_merges_stats_for_recalc(self):
        now = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
        t1 = now - timedelta(days=2)
        t2 = now - timedelta(days=1)
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO person_channel_bindings (
                    id, person_id, channel_code, address_encrypted, address_hash,
                    status, verified_at, created_at, updated_at
                ) VALUES
                    (%s, %s, 'email', %s, %s, 'active', now(), now(), now()),
                    (%s, %s, 'email', %s, %s, 'active', now(), now(), now()),
                    (%s, %s, 'telegram', %s, %s, 'active', now(), now(), now())
                """,
                (
                    uuid4(), self.person_id, encrypt_value("canonical@example.com"),
                    sha256_hex("canonical@example.com"),
                    uuid4(), self.other_person_id, encrypt_value("duplicate@example.com"),
                    sha256_hex("duplicate@example.com"),
                    uuid4(), self.other_person_id, encrypt_value("-1001234567890"),
                    sha256_hex("-1001234567890"),
                ),
            )
            connection.execute(
                """
                INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at)
                VALUES (%s, 'email', now()), (%s, 'telegram', now())
                """,
                (self.person_id, self.other_person_id),
            )
            connection.execute(
                """
                INSERT INTO person_channel_stats (
                    person_id, channel_code, delivered_count, responded_count,
                    response_rate, median_response_seconds, speed_score, score,
                    calculated_at, last_backup_at
                ) VALUES
                    (%s, 'email', 5, 2, 0.4, 600, 0.8, 0.56, now(), %s),
                    (%s, 'email', 2, 1, 0.5, 300, 0.9, 0.66, now(), %s),
                    (%s, 'telegram', 4, 2, 0.5, 200, 0.9, 0.66, now(), NULL)
                """,
                (self.person_id, t1, self.other_person_id, t2, self.other_person_id),
            )
            offer_id = uuid4()
            notification_id = uuid4()
            connection.execute(
                """
                INSERT INTO offer_notifications (
                    id, event_id, offer_id, person_id, performer_id, shift_id,
                    payload, expires_at, status, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, 'perf-1', 'shift-1', '{}'::jsonb,
                          now() + interval '1 day', 'delivered', now(), now())
                """,
                (notification_id, uuid4(), offer_id, self.other_person_id),
            )
            connection.execute(
                """
                INSERT INTO notification_attempts (
                    id, notification_id, channel_code, attempt_no, status, sent_at
                ) VALUES (%s, %s, 'email', 1, 'sent', now())
                """,
                (uuid4(), notification_id),
            )

        event = self._merge_event(self.other_person_id, self.person_id, version=1)
        self.assertEqual(performer_consumer.process_performer_event(event), "processed")

        canonical_bindings = self._bindings(self.person_id)
        self.assertEqual(len(canonical_bindings), 2)
        self.assertEqual(
            {row["channel_code"] for row in canonical_bindings if row["status"] == "active"},
            {"email", "telegram"},
        )
        self.assertEqual(self._bindings(self.other_person_id), [])
        with self.storage.connection() as connection:
            pref = connection.execute(
                "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
            duplicate_pref = connection.execute(
                "SELECT * FROM person_channel_preferences WHERE person_id = %s",
                (self.other_person_id,),
            ).fetchone()
            email_stats = connection.execute(
                "SELECT * FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (self.person_id,),
            ).fetchone()
            duplicate_email_stats = connection.execute(
                "SELECT * FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (self.other_person_id,),
            ).fetchone()
            telegram_stats = connection.execute(
                "SELECT * FROM person_channel_stats WHERE person_id = %s AND channel_code = 'telegram'",
                (self.person_id,),
            ).fetchone()
            duplicate_stats = connection.execute(
                "SELECT count(*) AS c FROM person_channel_stats WHERE person_id = %s",
                (self.other_person_id,),
            ).fetchone()["c"]
            moved_offer = connection.execute(
                "SELECT person_id FROM offer_notifications WHERE id = %s",
                (notification_id,),
            ).fetchone()
            inbox = connection.execute(
                "SELECT status FROM performer_event_inbox WHERE event_id = %s",
                (event["event_id"],),
            ).fetchone()
        self.assertEqual(pref["preferred_channel_code"], "email")
        self.assertIsNone(duplicate_pref)
        self.assertEqual(email_stats["delivered_count"], 7)
        self.assertEqual(email_stats["responded_count"], 3)
        self.assertEqual(email_stats["response_rate"], 0.4)
        self.assertEqual(email_stats["score"], 0.56)
        self.assertIsNone(email_stats["calculated_at"])
        self.assertEqual(email_stats["last_backup_at"], t2)
        self.assertIsNone(duplicate_email_stats)
        self.assertEqual(telegram_stats["delivered_count"], 4)
        self.assertEqual(telegram_stats["responded_count"], 2)
        self.assertIsNone(telegram_stats["calculated_at"])
        self.assertIsNone(telegram_stats["last_backup_at"])
        self.assertEqual(duplicate_stats, 0)
        self.assertEqual(moved_offer["person_id"], self.person_id)
        self.assertEqual(inbox["status"], "processed")

        # Repeat event_id is a no-op.
        self.assertEqual(performer_consumer.process_performer_event(event), "duplicate")
        self.assertEqual(len(self._bindings(self.person_id)), 2)

    def test_merge_applies_duplicate_preference_when_target_has_none(self):
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO person_channel_bindings (
                    id, person_id, channel_code, address_encrypted, address_hash,
                    status, verified_at, created_at, updated_at
                ) VALUES (%s, %s, 'telegram', %s, %s, 'active', now(), now(), now())
                """,
                (
                    uuid4(), self.other_person_id, encrypt_value("-1005555666677"),
                    sha256_hex("-1005555666677"),
                ),
            )
            connection.execute(
                "INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at) "
                "VALUES (%s, 'telegram', now())",
                (self.other_person_id,),
            )
        event = self._merge_event(self.other_person_id, self.person_id, version=1)
        self.assertEqual(performer_consumer.process_performer_event(event), "processed")
        with self.storage.connection() as connection:
            pref = connection.execute(
                "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(pref["preferred_channel_code"], "telegram")

    def test_failed_event_records_inbox_failed_and_problem_event(self):
        event_id = str(uuid4())
        self.event_ids.append(event_id)
        bad_event = {
            "event_id": event_id,
            "event_type": "people.performer_profile.changed",
            "aggregate_version": "not-a-number",
            "payload": {"email": "missing-person@example.com"},
        }
        self.assertEqual(performer_consumer.handle_performer_event(bad_event), "failed")
        with self.storage.connection() as connection:
            inbox = connection.execute(
                "SELECT status, last_error FROM performer_event_inbox WHERE event_id = %s",
                (event_id,),
            ).fetchone()
            problem = connection.execute(
                "SELECT error_code FROM problem_events WHERE event_id = %s",
                (event_id,),
            ).fetchone()
        self.assertEqual(inbox["status"], "failed")
        self.assertIn("PerformerEventError", inbox["last_error"])
        self.assertEqual(problem["error_code"], "performer_event_processing_failed")


if __name__ == "__main__":
    unittest.main()
