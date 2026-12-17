from __future__ import annotations

import base64
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))

import psycopg  # noqa: E402

from _offer_support import (  # noqa: E402
    cleanup_person,
    delivery_requested_event,
    insert_binding,
    lost_event,
    migrate_all,
    new_person_id,
    response_event,
    seed_offer_notification,
    utcnow,
)
from app import offer_delivery  # noqa: E402
from app.offer_delivery import (  # noqa: E402
    OfferContractError,
    OfferDeliveryStorage,
    OfferGapError,
    decrypt_offer_url,
    decrypt_tracking_token,
    encrypt_offer_url,
    encrypt_tracking_token,
    new_tracking_token,
    resolve_tracking_token,
    sanitize_offer_payload,
    tracking_token_for_attempt,
    tracking_token_hash,
    tracking_token_hash_for_attempt,
    validate_offer_envelope,
)
from app.reconciler import OfferDeliveryReconciler  # noqa: E402
from app.settings import settings  # noqa: E402


class OfferDeliveryUnitTest(unittest.TestCase):
    def test_token_and_url_crypto(self):
        first_token = new_tracking_token()
        second_token = new_tracking_token()
        self.assertNotEqual(first_token, second_token)
        self.assertEqual(tracking_token_hash(first_token), tracking_token_hash(first_token))
        self.assertEqual(len(tracking_token_hash(first_token)), 64)
        encrypted_token = encrypt_tracking_token(first_token)
        self.assertNotIn(first_token, encrypted_token)
        self.assertEqual(decrypt_tracking_token(encrypted_token), first_token)

        encrypted = encrypt_offer_url("https://api.oms.test/v1/shift-offers/secret-token")
        self.assertNotIn("secret-token", encrypted)
        self.assertEqual(
            decrypt_offer_url(encrypted),
            "https://api.oms.test/v1/shift-offers/secret-token",
        )

        legacy_first = uuid4()
        legacy_second = uuid4()
        self.assertNotEqual(
            tracking_token_for_attempt(legacy_first),
            tracking_token_for_attempt(legacy_second),
        )
        self.assertEqual(
            tracking_token_hash_for_attempt(legacy_first),
            tracking_token_hash_for_attempt(legacy_first),
        )
        legacy_token = tracking_token_for_attempt(legacy_first)
        self.assertEqual(
            resolve_tracking_token(
                {
                    "id": legacy_first,
                    "tracking_token_hash": tracking_token_hash_for_attempt(legacy_first),
                    "tracking_token_encrypted": None,
                }
            ),
            legacy_token,
        )

    def test_previous_key_decrypts_rotated_url_and_token(self):
        old_key = settings.offer_url_encryption_key
        new_key = base64.urlsafe_b64encode(b"n" * 32).decode("ascii")
        token = new_tracking_token()
        with mock.patch.object(settings, "offer_url_encryption_key", old_key), mock.patch.object(
            settings, "offer_url_encryption_key_previous", ""
        ):
            rotated_url = encrypt_offer_url("https://api.oms.test/v1/shift-offers/old")
            rotated_token = encrypt_tracking_token(token)
        with mock.patch.object(settings, "offer_url_encryption_key", new_key), mock.patch.object(
            settings, "offer_url_encryption_key_previous", old_key
        ):
            self.assertEqual(
                decrypt_offer_url(rotated_url),
                "https://api.oms.test/v1/shift-offers/old",
            )
            self.assertEqual(decrypt_tracking_token(rotated_token), token)
            self.assertEqual(
                resolve_tracking_token({"tracking_token_encrypted": rotated_token}),
                token,
            )

    def test_envelope_rejects_capability_url_and_sanitizes(self):
        person_id = new_person_id()
        event = delivery_requested_event(
            person_id=person_id,
            extra_payload={"offer_url": "https://api.oms.test/v1/shift-offers/secret"},
        )
        with self.assertRaises(OfferContractError) as raised:
            validate_offer_envelope(event)
        self.assertEqual(raised.exception.error_code, "capability_url_in_payload")
        sanitized = sanitize_offer_payload(event["payload"])
        self.assertNotIn("offer_url", sanitized)
        self.assertNotIn("secret", str(sanitized))

        event2 = delivery_requested_event(person_id=person_id)
        event2["payload"]["shift"]["address"] = "https://api.oms.test/v1/shift-offers/leak"
        with self.assertRaises(OfferContractError):
            validate_offer_envelope(event2)

    def test_envelope_contract_errors(self):
        person_id = new_person_id()
        event = delivery_requested_event(person_id=person_id)
        event["schema_version"] = 2
        with self.assertRaises(OfferContractError):
            validate_offer_envelope(event)
        event = delivery_requested_event(person_id=person_id)
        event["event_type"] = "operations.shift.assigned"
        with self.assertRaises(OfferContractError):
            validate_offer_envelope(event)
        event = delivery_requested_event(person_id=person_id)
        event["aggregate_version"] = True
        with self.assertRaises(OfferContractError):
            validate_offer_envelope(event)


class OfferDeliveryIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            migrate_all()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        cls.storage = OfferDeliveryStorage()

    def setUp(self):
        self.person_id = new_person_id()
        self.offer_ids: list[str] = []
        self.event_ids: list[str] = []
        with self.storage.connection() as connection:
            insert_binding(connection, self.person_id, "email")
            insert_binding(connection, self.person_id, "telegram")

    def tearDown(self):
        cleanup_person(
            self.person_id,
            offer_ids=self.offer_ids,
            event_ids=self.event_ids,
        )

    def _track(self, event: dict) -> dict:
        self.event_ids.append(event["event_id"])
        self.offer_ids.append(event.get("aggregate_id") or event["payload"].get("offer_id"))
        return event

    def _process(self, event: dict, *, publisher=None, now=None):
        if publisher is None:
            publisher = lambda *_args, **_kwargs: None
        return self.storage.process_event(event, now=now, publisher=publisher)

    def test_delivery_requested_creates_notification_two_attempts_and_commands(self):
        commands: list[tuple[str, dict]] = []
        event = self._track(delivery_requested_event(person_id=self.person_id))
        result = self._process(event, publisher=lambda code, command: commands.append((code, command)))
        self.assertEqual(result, "processed")
        self.assertEqual([code for code, _ in commands], ["email", "telegram"])
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY channel_code",
                (notification["id"],),
            ).fetchall()
            stats = connection.execute(
                "SELECT * FROM person_channel_stats WHERE person_id = %s AND channel_code = 'telegram'",
                (self.person_id,),
            ).fetchone()
            inbox = connection.execute(
                "SELECT * FROM offer_event_inbox WHERE event_id = %s",
                (event["event_id"],),
            ).fetchone()
        self.assertEqual(notification["status"], "queued")
        self.assertIsNone(notification["offer_url_encrypted"])
        self.assertEqual(notification["payload"]["channel_order"], ["email", "telegram"])
        self.assertEqual(len(attempts), 2)
        self.assertEqual({row["channel_code"] for row in attempts}, {"email", "telegram"})
        self.assertEqual(len({row["tracking_token_hash"] for row in attempts}), 2)
        self.assertTrue(all(len(row["tracking_token_hash"]) == 64 for row in attempts))
        self.assertTrue(all(row["status"] == "queued" and row["send_count"] == 0 for row in attempts))
        self.assertIsNotNone(stats["last_backup_at"])
        self.assertEqual(inbox["status"], "processed")

        # Duplicate event_id is a no-op.
        duplicate_commands: list[tuple[str, dict]] = []
        self.assertEqual(
            self._process(event, publisher=lambda code, command: duplicate_commands.append((code, command))),
            "duplicate",
        )
        self.assertEqual(duplicate_commands, [])
        # Repeated delivery_requested for the same offer with a new event id is also a no-op.
        repeat = self._track(
            delivery_requested_event(
                offer_id=event["payload"]["offer_id"],
                person_id=self.person_id,
                version=2,
            )
        )
        self._process(repeat)
        with self.storage.connection() as connection:
            count = connection.execute(
                "SELECT count(*) AS count FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()["count"]
            attempt_count = connection.execute(
                "SELECT count(*) AS count FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            ).fetchone()["count"]
        self.assertEqual(count, 1)
        self.assertEqual(attempt_count, 2)

    def test_single_channel_and_no_active_channel(self):
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE person_channel_bindings SET status = 'disabled' WHERE person_id = %s AND channel_code = 'telegram'",
                (self.person_id,),
            )
        event = self._track(delivery_requested_event(person_id=self.person_id))
        self._process(event)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            ).fetchall()
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0]["channel_code"], "email")

        no_channel_person = new_person_id()
        try:
            with self.storage.connection() as connection:
                insert_binding(connection, no_channel_person, "email", status="pending")
            event2 = self._track(delivery_requested_event(person_id=no_channel_person))
            self._process(event2)
            with self.storage.connection() as connection:
                notification = connection.execute(
                    "SELECT * FROM offer_notifications WHERE offer_id = %s",
                    (event2["payload"]["offer_id"],),
                ).fetchone()
                attempts = connection.execute(
                    "SELECT * FROM notification_attempts WHERE notification_id = %s",
                    (notification["id"],),
                ).fetchall()
            self.assertEqual(notification["status"], "failed")
            self.assertEqual(notification["error_code"], "no_active_channel")
            self.assertEqual(attempts, [])
        finally:
            cleanup_person(no_channel_person, offer_ids=[self.offer_ids[-1]], event_ids=[self.event_ids[-1]])

    def test_delivery_requested_fails_if_binding_disappears_before_attempt_creation(self):
        event = self._track(delivery_requested_event(person_id=self.person_id))
        with mock.patch.object(self.storage, "_active_binding_id", return_value=None):
            self._process(event)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            ).fetchall()
        self.assertEqual(notification["status"], "failed")
        self.assertEqual(notification["error_code"], "no_active_channel")
        self.assertEqual(attempts, [])

    def test_lost_cancels_queued_notification_and_attempts(self):
        event = self._track(delivery_requested_event(person_id=self.person_id))
        self._process(event)
        lost = self._track(lost_event(offer_id=event["payload"]["offer_id"], person_id=self.person_id))
        self._process(lost)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            ).fetchall()
        self.assertEqual(notification["status"], "cancelled")
        self.assertIsNotNone(notification["cancelled_at"])
        self.assertTrue(all(row["status"] == "cancelled" for row in attempts))
        self.assertTrue(all(row["error_code"] == "offer_lost" for row in attempts))

    def test_lost_after_delivery_keeps_sent_attempt_fact(self):
        event = self._track(delivery_requested_event(person_id=self.person_id))
        self._process(event)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT id FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sent', send_count = 1, sent_at = now()
                WHERE notification_id = %s AND channel_code = 'email'
                """,
                (notification["id"],),
            )
            connection.execute(
                "UPDATE offer_notifications SET status = 'delivered', first_delivered_at = now() WHERE id = %s",
                (notification["id"],),
            )
        lost = self._track(lost_event(offer_id=event["payload"]["offer_id"], person_id=self.person_id, version=2))
        self._process(lost)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE offer_id = %s",
                (event["payload"]["offer_id"],),
            ).fetchone()
            sent = connection.execute(
                "SELECT status FROM notification_attempts WHERE notification_id = %s AND channel_code = 'email'",
                (notification["id"],),
            ).fetchone()
            cancelled = connection.execute(
                "SELECT status, error_code FROM notification_attempts WHERE notification_id = %s AND channel_code = 'telegram'",
                (notification["id"],),
            ).fetchone()
        self.assertEqual(notification["status"], "cancelled")
        self.assertEqual(sent["status"], "sent")
        self.assertEqual(cancelled["status"], "cancelled")
        self.assertEqual(cancelled["error_code"], "offer_lost")

    def test_reconciler_expires_notification_and_cancels_queued_attempts(self):
        now = utcnow()
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email", "telegram"],
                expires_at=now - timedelta(seconds=1),
            )
            # ensure it is not expired yet by resetting expires_at after seed
            connection.execute(
                "UPDATE offer_notifications SET status = 'queued', expires_at = %s WHERE id = %s",
                (now + timedelta(seconds=1), seeded["notification_id"]),
            )
        self.offer_ids.append(seeded["offer_id"])
        result = OfferDeliveryReconciler(publisher=lambda *_args, **_kwargs: None).reconcile_once(
            now=now + timedelta(seconds=2)
        )
        self.assertGreaterEqual(result["expired_notifications"], 1)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT status, error_code FROM notification_attempts WHERE notification_id = %s",
                (seeded["notification_id"],),
            ).fetchall()
        self.assertEqual(notification["status"], "expired")
        self.assertTrue(all(row["status"] == "cancelled" for row in attempts))
        self.assertTrue(all(row["error_code"] == "offer_expired" for row in attempts))

    def test_reconciler_cancels_queued_attempt_of_delivered_notification_after_expiry(self):
        now = utcnow()
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email", "telegram"],
                expires_at=now + timedelta(seconds=1),
            )
            connection.execute(
                "UPDATE offer_notifications SET status = 'delivered', first_delivered_at = %s WHERE id = %s",
                (now, seeded["notification_id"]),
            )
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sent', send_count = 1, sent_at = %s
                WHERE notification_id = %s AND channel_code = 'email'
                """,
                (now, seeded["notification_id"]),
            )
        self.offer_ids.append(seeded["offer_id"])
        result = OfferDeliveryReconciler(publisher=lambda *_args, **_kwargs: None).reconcile_once(
            now=now + timedelta(seconds=2)
        )
        self.assertGreaterEqual(result["cancelled_expired_attempts"], 1)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
            telegram = connection.execute(
                "SELECT status, error_code FROM notification_attempts WHERE notification_id = %s AND channel_code = 'telegram'",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertEqual(notification["status"], "delivered")
        self.assertEqual(telegram["status"], "cancelled")
        self.assertEqual(telegram["error_code"], "offer_expired")

    def test_launch_next_channel_marks_no_active_channel_when_candidate_binding_inactive(self):
        now = utcnow()
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email"],
            )
            connection.execute(
                "UPDATE offer_notifications SET payload = jsonb_set(payload, '{channel_order}', '[\"email\", \"telegram\"]'::jsonb, true) WHERE id = %s",
                (seeded["notification_id"],),
            )
            connection.execute(
                "UPDATE notification_attempts SET status = 'failed', error_code = 'provider_error' WHERE notification_id = %s",
                (seeded["notification_id"],),
            )
            connection.execute(
                "UPDATE person_channel_bindings SET status = 'disabled' WHERE person_id = %s AND channel_code = 'telegram'",
                (self.person_id,),
            )
        self.offer_ids.append(seeded["offer_id"])
        with self.storage.connection() as connection:
            with connection.transaction():
                fallback = self.storage.launch_next_channel(
                    connection, seeded["notification_id"], now=now
                )
                notification = connection.execute(
                    "SELECT status, error_code FROM offer_notifications WHERE id = %s",
                    (seeded["notification_id"],),
                ).fetchone()
        self.assertIsNone(fallback)
        self.assertEqual(notification["status"], "failed")
        self.assertEqual(notification["error_code"], "no_active_channel")

    def test_first_response_attribution_single_delivery_and_unattributed(self):
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email", "telegram"],
            )
            attempt = seeded["attempts"][0]["id"]
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sent', send_count = 1, sent_at = %s
                WHERE id = %s
                """,
                (utcnow() - timedelta(minutes=10), attempt),
            )
        self.offer_ids.append(seeded["offer_id"])
        responded_at = utcnow()
        event = self._track(
            response_event(
                "operations.offer.won",
                offer_id=seeded["offer_id"],
                person_id=self.person_id,
                responded_at=responded_at,
                version=1,
            )
        )
        self._process(event)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY channel_code",
                (seeded["notification_id"],),
            ).fetchall()
        self.assertEqual(notification["first_response_type"], "accepted")
        self.assertEqual(notification["first_response_source"], "single_delivery_fallback")
        email_attempt = next(row for row in attempts if row["channel_code"] == "email")
        telegram_attempt = next(row for row in attempts if row["channel_code"] == "telegram")
        self.assertEqual(email_attempt["response_source"], "single_delivery_fallback")
        self.assertEqual(email_attempt["response_type"], "accepted")
        self.assertIsNone(telegram_attempt["response_source"])

    def test_two_delivered_attempts_unattributed_and_confirm_recalculates_within_grace(self):
        sent_at = utcnow() - timedelta(minutes=10)
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=["email", "telegram"],
            )
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sent', send_count = 1, sent_at = %s
                WHERE notification_id = %s
                """,
                (sent_at, seeded["notification_id"]),
            )
            connection.execute(
                "UPDATE offer_notifications SET status = 'delivered', first_delivered_at = %s WHERE id = %s",
                (sent_at, seeded["notification_id"]),
            )
        self.offer_ids.append(seeded["offer_id"])
        responded_at = utcnow()
        event = self._track(
            response_event(
                "operations.offer.declined",
                offer_id=seeded["offer_id"],
                person_id=self.person_id,
                responded_at=responded_at,
                version=1,
            )
        )
        self._process(event)
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
            attempts = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s",
                (seeded["notification_id"],),
            ).fetchall()
        self.assertEqual(notification["first_response_source"], "in_app_unattributed")
        self.assertTrue(all(row["response_source"] is None for row in attempts))

        email_attempt = next(row for row in seeded["attempts"] if row["channel_code"] == "email")
        # Confirm at first_response_at - 1s (within grace and confirmed_at <= first_response_at).
        confirm_time = responded_at - timedelta(seconds=1)
        result = self.storage.confirm_tracking_link(email_attempt["token"], now=confirm_time)
        self.assertEqual(result, {"confirmed": True})
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT * FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
            email_row = connection.execute(
                "SELECT * FROM notification_attempts WHERE id = %s",
                (email_attempt["id"],),
            ).fetchone()
            stats = connection.execute(
                "SELECT calculated_at FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(notification["first_response_source"], "tracking_link")
        self.assertEqual(email_row["response_source"], "tracking_link")
        self.assertEqual(email_row["response_type"], "declined")
        self.assertEqual(email_row["responded_at"], responded_at)
        self.assertIsNotNone(stats)
        self.assertIsNone(stats["calculated_at"])

        # Confirm after grace does not change the fixed result.
        with self.storage.connection() as connection:
            seeded2 = seed_offer_notification(connection, person_id=self.person_id, channels=["email", "telegram"])
            connection.execute(
                """
                UPDATE notification_attempts SET status = 'sent', send_count = 1, sent_at = %s
                WHERE notification_id = %s
                """,
                (sent_at, seeded2["notification_id"]),
            )
        self.offer_ids.append(seeded2["offer_id"])
        responded2 = utcnow()
        event2 = self._track(
            response_event(
                "operations.offer.viewed",
                offer_id=seeded2["offer_id"],
                person_id=self.person_id,
                responded_at=responded2,
                version=1,
            )
        )
        self._process(event2)
        email_attempt2 = next(row for row in seeded2["attempts"] if row["channel_code"] == "email")
        self.storage.confirm_tracking_link(
            email_attempt2["token"], now=responded2 + timedelta(seconds=301)
        )
        with self.storage.connection() as connection:
            notification2 = connection.execute(
                "SELECT first_response_source FROM offer_notifications WHERE id = %s",
                (seeded2["notification_id"],),
            ).fetchone()
        self.assertEqual(notification2["first_response_source"], "in_app_unattributed")

    def test_attribution_tie_breaks_by_first_clicked_at(self):
        sent_at = utcnow() - timedelta(minutes=10)
        confirmed_at = sent_at + timedelta(seconds=30)
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(connection, person_id=self.person_id, channels=["email", "telegram"])
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sent', send_count = 1, sent_at = %s,
                    confirmed_at = %s, first_clicked_at = %s
                WHERE notification_id = %s AND channel_code = 'email'
                """,
                (sent_at, confirmed_at, confirmed_at, seeded["notification_id"]),
            )
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sent', send_count = 1, sent_at = %s,
                    confirmed_at = %s, first_clicked_at = %s
                WHERE notification_id = %s AND channel_code = 'telegram'
                """,
                (sent_at, confirmed_at, confirmed_at - timedelta(seconds=5), seeded["notification_id"]),
            )
        self.offer_ids.append(seeded["offer_id"])
        responded_at = utcnow()
        event = self._track(
            response_event(
                "operations.offer.declined",
                offer_id=seeded["offer_id"],
                person_id=self.person_id,
                responded_at=responded_at,
                version=1,
            )
        )
        self._process(event)
        with self.storage.connection() as connection:
            attempts = connection.execute(
                "SELECT channel_code, response_source FROM notification_attempts WHERE notification_id = %s",
                (seeded["notification_id"],),
            ).fetchall()
        by_channel = {row["channel_code"]: row["response_source"] for row in attempts}
        self.assertEqual(by_channel["telegram"], "tracking_link")
        self.assertIsNone(by_channel["email"])

    def test_gap_is_bounded_and_stale_version_is_ignored(self):
        gap_event = self._track(delivery_requested_event(person_id=self.person_id, version=2))
        with mock.patch.object(settings, "offer_consumer_max_attempts", 2), mock.patch.object(
            offer_delivery, "register_problem_event", return_value={}
        ) as register:
            with self.assertRaises(OfferGapError):
                self._process(gap_event)
            with self.storage.connection() as connection:
                row = connection.execute(
                    "SELECT * FROM offer_event_inbox WHERE event_id = %s",
                    (gap_event["event_id"],),
                ).fetchone()
            self.assertEqual(row["status"], "received")
            self.assertEqual(row["attempts"], 1)
            self.assertEqual(row["last_error"], "aggregate_version_gap")
            self.assertEqual(self._process(gap_event), "failed")
            self.assertEqual(register.call_count, 1)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT * FROM offer_event_inbox WHERE event_id = %s",
                (gap_event["event_id"],),
            ).fetchone()
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["attempts"], 2)

        delivery = self._track(delivery_requested_event(person_id=self.person_id))
        self._process(delivery)
        offered = delivery["payload"]["offer_id"]
        responded_at = utcnow()
        won = self._track(
            response_event(
                "operations.offer.won",
                offer_id=offered,
                person_id=self.person_id,
                responded_at=responded_at,
                version=2,
            )
        )
        self._process(won)
        stale = self._track(
            response_event(
                "operations.offer.viewed",
                offer_id=offered,
                person_id=self.person_id,
                responded_at=responded_at + timedelta(seconds=10),
                version=1,
            )
        )
        self.assertEqual(self._process(stale), "stale")
        with self.storage.connection() as connection:
            notification = connection.execute(
                "SELECT first_response_type FROM offer_notifications WHERE offer_id = %s",
                (offered,),
            ).fetchone()
            stale_inbox = connection.execute(
                "SELECT status, last_error FROM offer_event_inbox WHERE event_id = %s",
                (stale["event_id"],),
            ).fetchone()
        self.assertEqual(notification["first_response_type"], "accepted")
        self.assertEqual(stale_inbox["status"], "processed")
        self.assertEqual(stale_inbox["last_error"], "stale")

    def test_contract_error_with_capability_url_is_rejected_and_sanitized(self):
        event = delivery_requested_event(
            person_id=self.person_id,
            extra_payload={"capability_url": "https://api.oms.test/v1/shift-offers/secret-token"},
        )
        self.event_ids.append(event["event_id"])
        with mock.patch.object(offer_delivery, "register_problem_event", return_value={}) as register:
            result = self._process(event)
        self.assertEqual(result, "failed")
        self.assertEqual(register.call_count, 1)
        problem_event = register.call_args.args[0]
        self.assertNotIn("secret-token", str(problem_event))
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT * FROM offer_event_inbox WHERE event_id = %s",
                (event["event_id"],),
            ).fetchone()
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["last_error"], "capability_url_in_payload")
        self.assertNotIn("secret-token", str(row["payload"]))


if __name__ == "__main__":
    unittest.main()
