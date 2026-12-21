import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock
from uuid import uuid4

from fastapi import HTTPException

os.environ.setdefault("DATABASE_URL", "postgresql://oms4:oms4@localhost:5432/oms4")
os.environ.setdefault(
    "NOTIFICATION_ENCRYPTION_KEY",
    "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
)

from app import notification_channels  # noqa: E402
from app.auth import (  # noqa: E402
    PerformerContext,
    performer_context_from_claims,
    require_offer_notifications_consent,
)
from app.channel_storage import (  # noqa: E402
    ChannelBindingNotFound,
    ChannelNotActive,
    ChannelStorage,
    LinkRateLimited,
    TelegramUnavailable,
    UnknownChannel,
    decrypt_value,
    encrypt_value,
    sha256_hex,
    resolve_channels_from_rows,
)
from app.settings import settings  # noqa: E402


TEST_ENCRYPTION_KEY = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="


class CryptoAndResolutionTest(unittest.TestCase):
    def setUp(self):
        self.old_encryption_key = settings.notification_encryption_key
        settings.notification_encryption_key = TEST_ENCRYPTION_KEY

    def tearDown(self):
        settings.notification_encryption_key = self.old_encryption_key

    def test_encrypt_decrypt_and_hash(self):
        encrypted = encrypt_value("Ivan@Example.com")
        self.assertNotIn("Ivan", encrypted)
        self.assertNotEqual(encrypted, encrypt_value("Ivan@Example.com"))
        self.assertEqual(decrypt_value(encrypted), "Ivan@Example.com")
        self.assertEqual(len(sha256_hex("ivan@example.com")), 64)

    def test_performer_claims_require_person_id_and_parse_consents(self):
        context = performer_context_from_claims(
            {"person_id": "123", "consents": ["offer_notifications"]}
        )
        self.assertEqual(context.person_id, 123)
        self.assertTrue(context.has_offer_notifications_consent)
        no_consent = performer_context_from_claims({"person_id": "124"})
        self.assertFalse(no_consent.has_offer_notifications_consent)
        with self.assertRaises(HTTPException) as missing:
            performer_context_from_claims({})
        self.assertEqual(missing.exception.status_code, 403)
        self.assertEqual(missing.exception.detail["code"], "performer_account_not_linked")
        with self.assertRaises(HTTPException):
            performer_context_from_claims({"person_id": "abc"})

    def test_consent_dependency_rejects_without_claim(self):
        with self.assertRaises(HTTPException) as raised:
            require_offer_notifications_consent(PerformerContext(person_id=1, consents=frozenset()))
        self.assertEqual(raised.exception.status_code, 409)
        self.assertEqual(raised.exception.detail["code"], "consent_required")

    def test_resolve_without_active_channels_is_empty(self):
        self.assertEqual(
            resolve_channels_from_rows([], {}, None, min_sample=3),
            {"primary": None, "backup": None, "fallback_order": []},
        )

    def test_resolve_preferred_primary_and_single_channel_backup_null(self):
        channels = [{"code": "email", "sort_order": 10}]
        result = resolve_channels_from_rows(channels, {}, None, min_sample=3)
        self.assertEqual(result, {"primary": "email", "backup": None, "fallback_order": []})
        result = resolve_channels_from_rows(
            [{"code": "email", "sort_order": 10}, {"code": "telegram", "sort_order": 20}],
            {},
            "telegram",
            min_sample=3,
        )
        self.assertEqual(result["primary"], "telegram")
        self.assertEqual(result["backup"], "email")

    def test_resolve_falls_back_when_preferred_unavailable(self):
        channels = [
            {"code": "email", "sort_order": 10},
            {"code": "telegram", "sort_order": 20},
        ]
        result = resolve_channels_from_rows(channels, {}, "sms", min_sample=3)
        self.assertEqual(result["primary"], "email")
        self.assertEqual(result["backup"], "telegram")

    def test_resolve_low_sample_order_uses_delivered_then_last_backup_then_registry(self):
        channels = [
            {"code": "email", "sort_order": 10},
            {"code": "telegram", "sort_order": 20},
            {"code": "push", "sort_order": 30},
            {"code": "sms", "sort_order": 40},
        ]
        t0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
        stats = {
            "telegram": {"delivered_count": 1, "score": 0.9, "last_backup_at": t0},
            "push": {"delivered_count": 1, "score": 0.1, "last_backup_at": None},
            "sms": {"delivered_count": 3, "score": 0.95, "last_backup_at": t0},
        }
        result = resolve_channels_from_rows(channels, stats, "email", min_sample=3)
        self.assertEqual(result["primary"], "email")
        # push: delivered=1, never used; telegram: delivered=1, used; then scored sms.
        self.assertEqual(result["backup"], "push")
        self.assertEqual(result["fallback_order"], ["telegram", "sms"])

    def test_resolve_all_high_sample_orders_by_score_desc(self):
        channels = [
            {"code": "email", "sort_order": 10},
            {"code": "telegram", "sort_order": 20},
            {"code": "push", "sort_order": 30},
        ]
        stats = {
            "telegram": {"delivered_count": 5, "score": 0.4, "last_backup_at": None},
            "push": {"delivered_count": 5, "score": 0.8, "last_backup_at": None},
        }
        result = resolve_channels_from_rows(channels, stats, "email", min_sample=3)
        self.assertEqual(result["backup"], "push")
        self.assertEqual(result["fallback_order"], ["telegram"])

    def test_api_routes_map_errors_and_do_not_require_consent_for_delete(self):
        fake = mock.MagicMock()
        fake.set_preferred_channel.return_value = {"preferred_channel_code": "email"}
        performer = PerformerContext(person_id=7, consents=frozenset({"offer_notifications"}))
        with mock.patch.object(notification_channels, "_storage", return_value=fake):
            self.assertEqual(
                notification_channels.update_preferred_channel(
                    notification_channels.PreferredChannelRequest(channel_code="email"),
                    performer,
                ),
                {"preferred_channel_code": "email"},
            )
            fake.create_telegram_link.side_effect = LinkRateLimited(17)
            with self.assertRaises(HTTPException) as limited:
                notification_channels.create_telegram_link(performer)
            self.assertEqual(limited.exception.status_code, 429)
            self.assertEqual(limited.exception.detail["code"], "link_rate_limited")
            self.assertEqual(limited.exception.headers["Retry-After"], "17")

            fake.create_telegram_link.side_effect = TelegramUnavailable()
            with self.assertRaises(HTTPException) as unavailable:
                notification_channels.create_telegram_link(performer)
            self.assertEqual(unavailable.exception.status_code, 503)

            fake.delete_telegram.return_value = None
            response = notification_channels.delete_telegram_link(
                PerformerContext(person_id=7, consents=frozenset())
            )
            self.assertEqual(response.status_code, 204)

            fake.set_preferred_channel.side_effect = UnknownChannel()
            with self.assertRaises(HTTPException) as unknown:
                notification_channels.update_preferred_channel(
                    notification_channels.PreferredChannelRequest(channel_code="sms"),
                    performer,
                )
            self.assertEqual(unknown.exception.status_code, 422)
            self.assertEqual(unknown.exception.detail["code"], "unknown_channel")

            fake.set_preferred_channel.side_effect = ChannelBindingNotFound()
            with self.assertRaises(HTTPException) as not_found:
                notification_channels.update_preferred_channel(
                    notification_channels.PreferredChannelRequest(channel_code="email"),
                    performer,
                )
            self.assertEqual(not_found.exception.status_code, 404)

            fake.set_preferred_channel.side_effect = ChannelNotActive()
            with self.assertRaises(HTTPException) as not_active:
                notification_channels.update_preferred_channel(
                    notification_channels.PreferredChannelRequest(channel_code="email"),
                    performer,
                )
            self.assertEqual(not_active.exception.status_code, 409)
            self.assertEqual(not_active.exception.detail["code"], "channel_not_active")


class PostgresAvailability:
    @staticmethod
    def check(storage: ChannelStorage):
        try:
            storage.migrate()
        except Exception as exc:  # noqa: BLE001 - local integration dependency may be absent.
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc


class ChannelStorageIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.storage = ChannelStorage()
        settings.notification_encryption_key = TEST_ENCRYPTION_KEY
        PostgresAvailability.check(cls.storage)
        from app.notification_storage import NotificationStorage
        from app.problem_event_store import ProblemEventStore

        NotificationStorage().migrate()
        ProblemEventStore().migrate()
        cls.storage.migrate()

    def setUp(self):
        self.person_id = 800_000_000 + int(uuid4().hex[:8], 16)
        self.other_person_id = self.person_id + 1
        settings.telegram_bot_username = "oms_offer_bot"
        settings.telegram_bot_token = "test-bot-token"
        settings.telegram_link_rate_limit_per_minute = 3
        self._cleanup()

    def tearDown(self):
        self._cleanup()

    def _cleanup(self):
        with self.storage.connection() as connection:
            connection.execute(
                "DELETE FROM notification_attempts WHERE binding_id IN ("
                "SELECT id FROM person_channel_bindings WHERE person_id IN (%s, %s))",
                (self.person_id, self.other_person_id),
            )
            connection.execute(
                "DELETE FROM telegram_link_tokens WHERE person_id IN (%s, %s)",
                (self.person_id, self.other_person_id),
            )
            connection.execute(
                "DELETE FROM person_channel_preferences WHERE person_id IN (%s, %s)",
                (self.person_id, self.other_person_id),
            )
            connection.execute(
                "DELETE FROM person_channel_stats WHERE person_id IN (%s, %s)",
                (self.person_id, self.other_person_id),
            )
            connection.execute(
                "DELETE FROM person_channel_bindings WHERE person_id IN (%s, %s)",
                (self.person_id, self.other_person_id),
            )

    def _insert_binding(self, person_id, code, status, address=None):
        binding_id = uuid4()
        encrypted = encrypt_value(address) if address else None
        address_hash = sha256_hex(address.strip().lower()) if address else None
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO person_channel_bindings (
                    id, person_id, channel_code, address_encrypted, address_hash,
                    external_id, status, verified_at, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, NULL, %s, now(), now(), now())
                """,
                (binding_id, person_id, code, encrypted, address_hash, status),
            )
        return binding_id

    def test_list_channels_masks_addresses_and_uses_daily_stats_snapshot(self):
        self._insert_binding(self.person_id, "email", "active", "ivan@example.com")
        self._insert_binding(self.person_id, "telegram", "pending", "-1001234567890")
        with self.storage.connection() as connection:
            connection.execute(
                "INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at) "
                "VALUES (%s, 'email', now())",
                (self.person_id,),
            )
            connection.execute(
                """
                INSERT INTO person_channel_stats (
                    person_id, channel_code, delivered_count, responded_count,
                    response_rate, median_response_seconds, speed_score, score,
                    calculated_at, last_backup_at
                ) VALUES (%s, 'email', 12, 7, 0.58, 540, 0.85, 0.70, now(), NULL)
                """,
                (self.person_id,),
            )
        payload = self.storage.list_channels(self.person_id)
        items = {item["channel_code"]: item for item in payload["items"]}
        email = items["email"]
        self.assertEqual(email["status"], "active")
        self.assertTrue(email["is_preferred"])
        self.assertEqual(email["address"], "i***@example.com")
        self.assertEqual(email["rank"], 1)
        self.assertEqual(email["stats"]["delivered"], 12)
        self.assertAlmostEqual(email["stats"]["score"], 0.70)
        telegram = items["telegram"]
        self.assertEqual(telegram["status"], "pending")
        self.assertFalse(telegram["is_preferred"])
        self.assertIsNone(telegram["address"])
        self.assertIsNone(telegram["rank"])
        self.assertIsNone(telegram["stats"])

    def test_list_channels_neutral_score_below_min_sample_and_telegram_mask(self):
        self._insert_binding(self.person_id, "telegram", "active", "-1001234567890")
        with self.storage.connection() as connection:
            connection.execute(
                """
                INSERT INTO person_channel_stats (
                    person_id, channel_code, delivered_count, responded_count,
                    response_rate, median_response_seconds, speed_score, score,
                    calculated_at, last_backup_at
                ) VALUES (%s, 'telegram', 2, 1, 0.5, 100, 0.9, 0.9, now(), NULL)
                """,
                (self.person_id,),
            )
        payload = self.storage.list_channels(self.person_id)
        items = {item["channel_code"]: item for item in payload["items"]}
        telegram = items["telegram"]
        self.assertEqual(telegram["address"], "чат 7890")
        self.assertEqual(telegram["rank"], 1)
        # Neutral score is explicitly 0.5 rather than stored 0.9.
        self.assertEqual(telegram["stats"]["score"], 0.5)

    def test_set_preferred_requires_existing_active_binding(self):
        with self.assertRaises(UnknownChannel):
            self.storage.set_preferred_channel(self.person_id, "sms")
        with self.assertRaises(ChannelBindingNotFound):
            self.storage.set_preferred_channel(self.person_id, "email")
        self._insert_binding(self.person_id, "email", "pending", "a@example.com")
        with self.assertRaises(ChannelNotActive):
            self.storage.set_preferred_channel(self.person_id, "email")
        self._insert_binding(self.person_id, "telegram", "active", "-1001234567890")
        result = self.storage.set_preferred_channel(self.person_id, "telegram")
        self.assertEqual(result, {"preferred_channel_code": "telegram"})
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(row["preferred_channel_code"], "telegram")

    def test_create_link_stores_only_hash_and_enforces_rate_limit(self):
        now = datetime(2026, 12, 16, 10, 0, tzinfo=timezone.utc)
        created = self.storage.create_telegram_link(self.person_id, now=now)
        token = created["deep_link"].split("start=")[1]
        self.assertTrue(created["deep_link"].startswith("https://t.me/oms_offer_bot?start="))
        self.assertEqual(created["expires_at"], "2026-12-16T10:15:00Z")
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT * FROM telegram_link_tokens WHERE id = %s",
                (created["link_id"],),
            ).fetchone()
        self.assertEqual(row["status"], "issued")
        self.assertEqual(row["token_hash"], sha256_hex(token))
        self.assertNotIn(token, str(row))
        self.storage.create_telegram_link(self.person_id, now=now + timedelta(seconds=1))
        self.storage.create_telegram_link(self.person_id, now=now + timedelta(seconds=2))
        with self.assertRaises(LinkRateLimited) as limited:
            self.storage.create_telegram_link(self.person_id, now=now + timedelta(seconds=3))
        self.assertGreaterEqual(limited.exception.retry_after, 57)

    def test_create_link_requires_bot_and_enabled_channel(self):
        settings.telegram_bot_token = ""
        with self.assertRaises(TelegramUnavailable):
            self.storage.create_telegram_link(self.person_id)
        settings.telegram_bot_token = "test-bot-token"
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE notification_channel_types SET enabled = false WHERE code = 'telegram'"
            )
        try:
            with self.assertRaises(TelegramUnavailable):
                self.storage.create_telegram_link(self.person_id)
        finally:
            with self.storage.connection() as connection:
                connection.execute(
                    "UPDATE notification_channel_types SET enabled = true WHERE code = 'telegram'"
                )

    def test_delete_telegram_disables_binding_rejects_tokens_and_clears_preference(self):
        binding_id = self._insert_binding(self.person_id, "telegram", "active", "-1001234567890")
        with self.storage.connection() as connection:
            connection.execute(
                "INSERT INTO person_channel_preferences (person_id, preferred_channel_code, updated_at) "
                "VALUES (%s, 'telegram', now())",
                (self.person_id,),
            )
            token_id = uuid4()
            connection.execute(
                """
                INSERT INTO telegram_link_tokens (id, person_id, token_hash, status, expires_at)
                VALUES (%s, %s, %s, 'issued', now() + interval '10 minutes')
                """,
                (token_id, self.person_id, sha256_hex("pending-token")),
            )
        self.storage.delete_telegram(self.person_id)
        self.storage.delete_telegram(self.person_id)
        with self.storage.connection() as connection:
            binding = connection.execute(
                "SELECT * FROM person_channel_bindings WHERE id = %s", (binding_id,)
            ).fetchone()
            token = connection.execute(
                "SELECT * FROM telegram_link_tokens WHERE id = %s", (token_id,)
            ).fetchone()
            pref = connection.execute(
                "SELECT preferred_channel_code FROM person_channel_preferences WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(binding["status"], "disabled")
        self.assertIsNone(binding["address_encrypted"])
        self.assertIsNone(binding["address_hash"])
        self.assertEqual(token["status"], "rejected")
        self.assertIsNone(pref["preferred_channel_code"])


if __name__ == "__main__":
    unittest.main()
