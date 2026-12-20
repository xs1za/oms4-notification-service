from __future__ import annotations

import json
import os
import sys
import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock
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

sys.path.insert(0, str(Path(__file__).parent))

from pydantic import ValidationError  # noqa: E402

from _offer_support import (  # noqa: E402
    cleanup_person,
    insert_binding,
    migrate_all,
    new_person_id,
    utcnow,
)
from app import notification_settings  # noqa: E402
from app.notification_settings import (  # noqa: E402
    APPLY_COMMENTS,
    NotificationSettingsError,
    SETTINGS_BY_KEY,
    SETTINGS_REGISTRY,
    cache_age_seconds,
    get_notification_setting,
    get_notification_setting_int,
    get_notification_settings,
    migrate_notification_settings,
    patch_notification_settings,
    refresh_cache_age_metrics,
)
from app.settings import Settings, settings  # noqa: E402
from app.stats import ChannelStatsRecalculator  # noqa: E402

EXPECTED_KEYS = [
    "NOTIFICATION_STATS_MIN_SAMPLE",
    "NOTIFICATION_MAX_ACTIVE_ATTEMPTS",
    "NOTIFICATION_MAX_SEND_ATTEMPTS",
    "NOTIFICATION_SEND_LEASE_SECONDS",
    "NOTIFICATION_ATTRIBUTION_GRACE_SECONDS",
    "TELEGRAM_LINK_TTL_SECONDS",
    "TELEGRAM_WEBHOOK_MAX_ATTEMPTS",
    "TELEGRAM_BOT_USERNAME",
    "OFFER_LINK_BASE_URL",
    "OFFER_LINK_RATE_LIMIT_PER_MINUTE",
    "OFFER_URL_RETENTION_DAYS",
    "NOTIFICATION_PROVIDER_MAX_RETRIES",
    "NOTIFICATION_PROVIDER_RETRY_DELAY_MS",
    "NOTIFICATION_STATS_WINDOW_DAYS",
    "NOTIFICATION_STATS_RECALC_BATCH",
    "NOTIFICATION_STATS_RECALC_SCHEDULE",
    "TELEGRAM_WEBHOOK_PATH_SECRET",
    "TELEGRAM_BOT_TOKEN",
    "NOTIFICATION_ENCRYPTION_KEY",
    "OFFER_URL_ENCRYPTION_KEY",
]

RUNTIME_KEYS = EXPECTED_KEYS[:13]
NEXT_RUN_KEYS = EXPECTED_KEYS[13:15]
READ_ONLY_KEYS = EXPECTED_KEYS[15:]
SECRET_KEYS = EXPECTED_KEYS[16:]


def _override_row(
    key: str,
    value,
    *,
    updated_at: datetime | None = None,
    user_id: str = "admin-1",
    user_name: str | None = "admin@example.com",
) -> dict:
    return {
        "key": key,
        "value": value,
        "updated_at": updated_at
        or datetime(2026, 12, 16, 10, 0, 0, tzinfo=timezone.utc),
        "updated_by_user_id": user_id,
        "updated_by_user_name": user_name,
    }


def _item(response: dict, key: str) -> dict:
    return next(item for item in response["items"] if item["key"] == key)


class NotificationSettingsRegistryTest(unittest.TestCase):
    def test_registry_order_keys_types_and_apply_modes(self):
        self.assertEqual([item.key for item in SETTINGS_REGISTRY], EXPECTED_KEYS)
        descriptors = SETTINGS_BY_KEY

        for key in RUNTIME_KEYS:
            descriptor = descriptors[key]
            self.assertTrue(descriptor.editable, key)
            self.assertFalse(descriptor.secret, key)
            self.assertEqual(descriptor.apply_mode, "runtime", key)
            self.assertEqual(
                descriptor.apply_comment,
                "Применяется к новым операциям в течение 30 секунд без перезапуска OMS4",
            )
            self.assertIsNotNone(descriptor.constraints, key)

        for key in NEXT_RUN_KEYS:
            descriptor = descriptors[key]
            self.assertTrue(descriptor.editable, key)
            self.assertFalse(descriptor.secret, key)
            self.assertEqual(descriptor.apply_mode, "next_run", key)
            self.assertEqual(
                descriptor.apply_comment,
                "Применяется при следующем запуске CronJob; перезапуск OMS4 не требуется",
            )
            self.assertIsNotNone(descriptor.constraints, key)

        cron = descriptors["NOTIFICATION_STATS_RECALC_SCHEDULE"]
        self.assertEqual(cron.type, "cron")
        self.assertFalse(cron.editable)
        self.assertFalse(cron.secret)
        self.assertEqual(cron.apply_mode, "kubernetes_manifest")
        self.assertIsNone(cron.constraints)
        self.assertEqual(
            cron.apply_comment,
            "Меняется в CronJob oms4-channel-stats-recalc через kubectl apply; "
            "API только показывает значение",
        )

        for key in SECRET_KEYS:
            descriptor = descriptors[key]
            self.assertEqual(descriptor.type, "secret", key)
            self.assertFalse(descriptor.editable, key)
            self.assertTrue(descriptor.secret, key)
            self.assertEqual(descriptor.apply_mode, "secret_restart", key)
            self.assertIsNone(descriptor.constraints, key)
            self.assertEqual(
                descriptor.apply_comment,
                "Хранится в Secret oms4-secret; измените Secret и перезапустите pod OMS4",
            )

        self.assertEqual(
            APPLY_COMMENTS,
            {
                "runtime": "Применяется к новым операциям в течение 30 секунд без перезапуска OMS4",
                "next_run": "Применяется при следующем запуске CronJob; перезапуск OMS4 не требуется",
                "kubernetes_manifest": "Меняется в CronJob oms4-channel-stats-recalc через kubectl apply; API только показывает значение",
                "secret_restart": "Хранится в Secret oms4-secret; измените Secret и перезапустите pod OMS4",
            },
        )

    def test_registry_constraints_and_defaults(self):
        expected = {
            "NOTIFICATION_STATS_MIN_SAMPLE": ({"min": 1, "max": 100}, 3),
            "NOTIFICATION_MAX_ACTIVE_ATTEMPTS": ({"min": 1, "max": 2}, 2),
            "NOTIFICATION_MAX_SEND_ATTEMPTS": ({"min": 1, "max": 5}, 2),
            "NOTIFICATION_SEND_LEASE_SECONDS": ({"min": 30, "max": 3600}, 60),
            "NOTIFICATION_ATTRIBUTION_GRACE_SECONDS": (
                {"min": 0, "max": 86400},
                300,
            ),
            "TELEGRAM_LINK_TTL_SECONDS": ({"min": 60, "max": 86400}, 900),
            "TELEGRAM_WEBHOOK_MAX_ATTEMPTS": ({"min": 1, "max": 20}, 5),
            "TELEGRAM_BOT_USERNAME": (
                {"min_length": 1, "max_length": 64},
                "oms_offer_bot",
            ),
            "OFFER_LINK_BASE_URL": (
                {
                    "format": "uri",
                    "schemes": ["http", "https"],
                    "allow_trailing_slash": False,
                },
                "https://api.oms.test",
            ),
            "OFFER_LINK_RATE_LIMIT_PER_MINUTE": ({"min": 1, "max": 10000}, 60),
            "OFFER_URL_RETENTION_DAYS": ({"min": 1, "max": 365}, 7),
            "NOTIFICATION_PROVIDER_MAX_RETRIES": ({"min": 0, "max": 5}, 1),
            "NOTIFICATION_PROVIDER_RETRY_DELAY_MS": (
                {"min": 0, "max": 600000},
                30000,
            ),
            "NOTIFICATION_STATS_WINDOW_DAYS": ({"min": 1, "max": 365}, 90),
            "NOTIFICATION_STATS_RECALC_BATCH": ({"min": 1, "max": 1000}, 100),
        }
        for key, (constraints, default) in expected.items():
            with self.subTest(key=key):
                descriptor = SETTINGS_BY_KEY[key]
                self.assertEqual(descriptor.constraints, constraints)
                self.assertEqual(descriptor.default, default)

        self.assertEqual(
            SETTINGS_BY_KEY["NOTIFICATION_STATS_RECALC_SCHEDULE"].default,
            "0 4 * * *",
        )
        for key in SECRET_KEYS:
            self.assertEqual(SETTINGS_BY_KEY[key].default, "")

    def test_settings_defaults_and_cache_ttl_validation(self):
        loaded = Settings(
            app_env="local",
            ops_auth_mode="local_header",
            notification_settings_cache_ttl_seconds=30,
            notification_max_active_attempts=2,
            notification_max_send_attempts=5,
            telegram_bot_username="oms_offer_bot",
        )
        self.assertEqual(loaded.notification_settings_cache_ttl_seconds, 30)
        self.assertEqual(loaded.notification_max_active_attempts, 2)
        self.assertEqual(loaded.notification_max_send_attempts, 5)
        self.assertEqual(loaded.telegram_bot_username, "oms_offer_bot")

        for kwargs in (
            {"notification_settings_cache_ttl_seconds": -1},
            {"notification_max_active_attempts": 0},
            {"notification_max_active_attempts": 3},
            {"notification_max_send_attempts": 0},
            {"notification_max_send_attempts": 6},
        ):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValidationError):
                Settings(
                    app_env="local",
                    ops_auth_mode="local_header",
                    **kwargs,
                )


class NotificationSettingsResolverUnitTest(unittest.TestCase):
    def setUp(self):
        notification_settings.reset_clock()
        self.fetch = mock.patch.object(
            notification_settings.notification_settings_storage,
            "fetch_overrides",
            return_value=[],
        )
        self.fetch_mock = self.fetch.start()
        self.addCleanup(self.fetch.stop)
        self.addCleanup(notification_settings.reset_clock)

    def test_precedence_override_env_default_and_get_shape(self):
        with mock.patch.object(settings, "notification_stats_min_sample", 7):
            response = get_notification_settings()
            item = _item(response, "NOTIFICATION_STATS_MIN_SAMPLE")
            self.assertEqual(item["value"], 7)
            self.assertEqual(item["default_value"], 7)
            self.assertEqual(item["source"], "default")
            self.assertEqual(item["type"], "integer")
            self.assertTrue(item["editable"])
            self.assertEqual(item["apply_mode"], "runtime")
            self.assertEqual(
                item["apply_comment"],
                APPLY_COMMENTS["runtime"],
            )
            self.assertEqual(item["constraints"], {"min": 1, "max": 100})
            self.assertIsNone(item["updated_at"])
            self.assertIsNone(item["updated_by"])
            self.assertEqual(get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 7)

            self.fetch_mock.return_value = [
                _override_row("NOTIFICATION_STATS_MIN_SAMPLE", 5)
            ]
            notification_settings.reset_cache()
            item = _item(
                get_notification_settings(),
                "NOTIFICATION_STATS_MIN_SAMPLE",
            )
            self.assertEqual(item["value"], 5)
            self.assertEqual(item["default_value"], 7)
            self.assertEqual(item["source"], "override")
            self.assertEqual(item["updated_at"], "2026-12-16T10:00:00Z")
            self.assertEqual(item["updated_by"], "admin@example.com")
            self.assertEqual(get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 5)

            self.fetch_mock.return_value = [
                _override_row(
                    "NOTIFICATION_STATS_MIN_SAMPLE",
                    4,
                    user_name=None,
                    user_id="admin-id-only",
                )
            ]
            notification_settings.reset_cache()
            item = _item(
                get_notification_settings(),
                "NOTIFICATION_STATS_MIN_SAMPLE",
            )
            self.assertEqual(item["updated_by"], "admin-id-only")

    def test_get_masks_secrets_and_reports_configured_flag(self):
        with ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(settings, "telegram_bot_token", "bot-secret-value")
            )
            stack.enter_context(
                mock.patch.object(settings, "telegram_webhook_path_secret", "")
            )
            stack.enter_context(
                mock.patch.object(settings, "telegram_webhook_secret", "legacy-hook-secret")
            )
            stack.enter_context(
                mock.patch.object(settings, "notification_encryption_key", "encryption-secret")
            )
            stack.enter_context(
                mock.patch.object(settings, "offer_url_encryption_key", "")
            )
            response = get_notification_settings()
            runtime_secret = get_notification_setting("TELEGRAM_BOT_TOKEN")

        secret_items = {
            item["key"]: item
            for item in response["items"]
            if item["key"] in SECRET_KEYS
        }
        self.assertEqual(set(secret_items), set(SECRET_KEYS))
        self.assertTrue(secret_items["TELEGRAM_BOT_TOKEN"]["configured"])
        self.assertTrue(secret_items["TELEGRAM_WEBHOOK_PATH_SECRET"]["configured"])
        self.assertTrue(secret_items["NOTIFICATION_ENCRYPTION_KEY"]["configured"])
        self.assertFalse(secret_items["OFFER_URL_ENCRYPTION_KEY"]["configured"])
        for key, item in secret_items.items():
            with self.subTest(key=key):
                self.assertEqual(
                    set(item),
                    {
                        "key",
                        "value",
                        "configured",
                        "type",
                        "editable",
                        "apply_mode",
                        "apply_comment",
                    },
                )
                self.assertIsNone(item["value"])
                self.assertEqual(item["type"], "secret")
                self.assertFalse(item["editable"])
                self.assertEqual(item["apply_mode"], "secret_restart")
                self.assertNotIn("default_value", item)
                self.assertNotIn("source", item)
                self.assertNotIn("updated_at", item)
                self.assertNotIn("updated_by", item)
                self.assertNotIn("constraints", item)

        serialized = json.dumps(response, ensure_ascii=False)
        for leaked in (
            "bot-secret-value",
            "legacy-hook-secret",
            "encryption-secret",
        ):
            self.assertNotIn(leaked, serialized)
        self.assertEqual(runtime_secret, "bot-secret-value")

    def test_cron_item_is_read_only_and_has_no_update_metadata(self):
        response = get_notification_settings()
        item = _item(response, "NOTIFICATION_STATS_RECALC_SCHEDULE")
        self.assertEqual(item["type"], "cron")
        self.assertFalse(item["editable"])
        self.assertEqual(item["source"], "default")
        self.assertEqual(item["apply_mode"], "kubernetes_manifest")
        self.assertNotIn("updated_at", item)
        self.assertNotIn("updated_by", item)
        self.assertNotIn("constraints", item)
        self.assertEqual(item["value"], item["default_value"])

    def test_invalid_stored_override_falls_back_to_default_with_warning(self):
        with mock.patch.object(settings, "notification_stats_min_sample", 3):
            for invalid_value in ("not-an-integer", 0, 101, True, 3.0):
                with self.subTest(value=invalid_value):
                    self.fetch_mock.return_value = [
                        _override_row("NOTIFICATION_STATS_MIN_SAMPLE", invalid_value)
                    ]
                    notification_settings.reset_cache()
                    with self.assertLogs(
                        "app.notification_settings", level="WARNING"
                    ) as logs:
                        response = get_notification_settings()
                    item = _item(response, "NOTIFICATION_STATS_MIN_SAMPLE")
                    self.assertEqual(item["value"], 3)
                    self.assertEqual(item["default_value"], 3)
                    self.assertEqual(item["source"], "default")
                    self.assertIsNone(item["updated_at"])
                    self.assertIsNone(item["updated_by"])
                    self.assertEqual(
                        get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"),
                        3,
                    )
                    self.assertTrue(
                        any(
                            getattr(record, "setting_key", None)
                            == "NOTIFICATION_STATS_MIN_SAMPLE"
                            for record in logs.records
                        )
                    )

    def test_invalid_stored_url_override_is_ignored_by_get(self):
        with mock.patch.object(settings, "offer_link_base_url", "https://api.oms.test"):
            for invalid_value in (
                "ftp://example.com",
                "https://example.com/",
                "not-a-url",
                "",
            ):
                with self.subTest(value=invalid_value):
                    self.fetch_mock.return_value = [
                        _override_row("OFFER_LINK_BASE_URL", invalid_value)
                    ]
                    notification_settings.reset_cache()
                    with self.assertLogs("app.notification_settings", level="WARNING"):
                        item = _item(
                            get_notification_settings(),
                            "OFFER_LINK_BASE_URL",
                        )
                    self.assertEqual(item["value"], "https://api.oms.test")
                    self.assertEqual(item["source"], "default")
                    self.assertIsNone(item["updated_at"])
                    self.assertIsNone(item["updated_by"])

    def test_cache_ttl_and_injected_clock_and_metric(self):
        now = [100.0]
        notification_settings.set_clock(lambda: now[0])
        rows = [_override_row("NOTIFICATION_STATS_MIN_SAMPLE", 4)]

        def fetch():
            self.fetch_mock.call_count  # keep mock call accounting
            return list(rows)

        self.fetch_mock.side_effect = fetch
        with mock.patch.object(settings, "notification_settings_cache_ttl_seconds", 30):
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 4
            )
            self.assertEqual(self.fetch_mock.call_count, 1)
            self.assertEqual(cache_age_seconds(), 0.0)

            now[0] = 129.999
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 4
            )
            self.assertEqual(self.fetch_mock.call_count, 1)

            rows[:] = [_override_row("NOTIFICATION_STATS_MIN_SAMPLE", 6)]
            now[0] = 130.0
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 6
            )
            self.assertEqual(self.fetch_mock.call_count, 2)
            self.assertEqual(cache_age_seconds(), 0.0)

            now[0] = 145.0
            self.assertEqual(cache_age_seconds(), 15.0)
            refresh_cache_age_metrics()
            self.assertEqual(
                notification_settings.notification_settings_cache_age_seconds._value.get(),
                15.0,
            )

            rows[:] = [_override_row("NOTIFICATION_STATS_MIN_SAMPLE", 8)]
            notification_settings.reset_cache()
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 8
            )
            self.assertEqual(self.fetch_mock.call_count, 3)

    def test_patch_validation_rejects_bad_payloads_before_database(self):
        with mock.patch.object(
            notification_settings,
            "_connection",
            side_effect=AssertionError("database must not be touched"),
        ):
            cases = [
                ({}, "empty_patch", None),
                (None, "empty_patch", None),
                ([], "invalid_setting", "body"),
                ({"UNKNOWN_KEY": 1}, "unknown_setting", None),
                ({"TELEGRAM_BOT_TOKEN": "x"}, "setting_not_editable", None),
                ({"TELEGRAM_WEBHOOK_PATH_SECRET": None}, "setting_not_editable", None),
                (
                    {"NOTIFICATION_STATS_RECALC_SCHEDULE": "0 5 * * *"},
                    "setting_not_editable",
                    None,
                ),
                ({"NOTIFICATION_STATS_MIN_SAMPLE": True}, "invalid_setting", "NOTIFICATION_STATS_MIN_SAMPLE"),
                ({"NOTIFICATION_STATS_MIN_SAMPLE": 3.0}, "invalid_setting", "NOTIFICATION_STATS_MIN_SAMPLE"),
                ({"NOTIFICATION_STATS_MIN_SAMPLE": "3"}, "invalid_setting", "NOTIFICATION_STATS_MIN_SAMPLE"),
                ({"NOTIFICATION_STATS_MIN_SAMPLE": 0}, "invalid_setting", "NOTIFICATION_STATS_MIN_SAMPLE"),
                ({"NOTIFICATION_STATS_MIN_SAMPLE": 101}, "invalid_setting", "NOTIFICATION_STATS_MIN_SAMPLE"),
                ({"NOTIFICATION_MAX_ACTIVE_ATTEMPTS": 3}, "invalid_setting", "NOTIFICATION_MAX_ACTIVE_ATTEMPTS"),
                ({"NOTIFICATION_MAX_SEND_ATTEMPTS": 6}, "invalid_setting", "NOTIFICATION_MAX_SEND_ATTEMPTS"),
                ({"OFFER_LINK_BASE_URL": "ftp://example.com"}, "invalid_setting", "OFFER_LINK_BASE_URL"),
                ({"OFFER_LINK_BASE_URL": "https://example.com/"}, "invalid_setting", "OFFER_LINK_BASE_URL"),
                ({"TELEGRAM_BOT_USERNAME": ""}, "invalid_setting", "TELEGRAM_BOT_USERNAME"),
                ({"TELEGRAM_BOT_USERNAME": "x" * 65}, "invalid_setting", "TELEGRAM_BOT_USERNAME"),
            ]
            for payload, code, field in cases:
                with self.subTest(payload=payload):
                    with self.assertRaises(NotificationSettingsError) as raised:
                        patch_notification_settings(
                            payload,
                            actor_id="admin-1",
                            actor_name=None,
                        )
                    self.assertEqual(raised.exception.code, code)
                    self.assertEqual(raised.exception.status_code, 422)
                    self.assertEqual(raised.exception.field, field)

    def test_validate_patch_accepts_boundaries_and_null_reset(self):
        payload = {
            "NOTIFICATION_STATS_MIN_SAMPLE": 1,
            "NOTIFICATION_MAX_ACTIVE_ATTEMPTS": 2,
            "NOTIFICATION_MAX_SEND_ATTEMPTS": 5,
            "NOTIFICATION_SEND_LEASE_SECONDS": 30,
            "NOTIFICATION_ATTRIBUTION_GRACE_SECONDS": 0,
            "TELEGRAM_LINK_TTL_SECONDS": 86400,
            "TELEGRAM_WEBHOOK_MAX_ATTEMPTS": 20,
            "TELEGRAM_BOT_USERNAME": "a" * 64,
            "OFFER_LINK_BASE_URL": "https://links.example.test/base?x=1",
            "OFFER_LINK_RATE_LIMIT_PER_MINUTE": 10000,
            "OFFER_URL_RETENTION_DAYS": 365,
            "NOTIFICATION_PROVIDER_MAX_RETRIES": 0,
            "NOTIFICATION_PROVIDER_RETRY_DELAY_MS": 600000,
            "NOTIFICATION_STATS_WINDOW_DAYS": 1,
            "NOTIFICATION_STATS_RECALC_BATCH": 1,
        }
        validated = notification_settings._validate_patch(payload)
        self.assertEqual(set(validated), set(payload))
        self.assertEqual(set(validated), set(SETTINGS_BY_KEY) & set(payload))

        reset = notification_settings._validate_patch(
            {key: None for key in payload}
        )
        self.assertTrue(all(value is None for _descriptor, value in reset.values()))

        for key in payload:
            descriptor = SETTINGS_BY_KEY[key]
            if descriptor.type != "integer":
                continue
            minimum = descriptor.constraints["min"]
            maximum = descriptor.constraints["max"]
            notification_settings._validate_patch({key: minimum})
            notification_settings._validate_patch({key: maximum})
            for invalid in (minimum - 1, maximum + 1, True, 1.5, str(minimum)):
                with self.assertRaises(NotificationSettingsError) as raised:
                    notification_settings._validate_patch({key: invalid})
                self.assertEqual(raised.exception.code, "invalid_setting")
                self.assertEqual(raised.exception.field, key)

        for invalid_url in (
            "",
            "relative/path",
            "https://",
            "http://example.com/",
            "ftp://example.com",
            "https://example.com/base/",
        ):
            with self.subTest(url=invalid_url):
                with self.assertRaises(NotificationSettingsError) as raised:
                    notification_settings._validate_patch(
                        {"OFFER_LINK_BASE_URL": invalid_url}
                    )
                self.assertEqual(raised.exception.code, "invalid_setting")
                self.assertEqual(raised.exception.field, "OFFER_LINK_BASE_URL")


class NotificationSettingsIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            migrate_all()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        cls.storage = notification_settings.notification_settings_storage
        cls.stats_storage = ChannelStatsRecalculator()

    def setUp(self):
        notification_settings.reset_clock()
        self.person_ids: list[int] = []
        self._cleanup()

    def tearDown(self):
        notification_settings.reset_clock()
        for person_id in self.person_ids:
            cleanup_person(person_id)
        self._cleanup()

    def _cleanup(self) -> None:
        notification_settings.reset_cache()
        with self.storage.connection() as connection:
            connection.execute("DELETE FROM notification_settings")
            connection.execute(
                "DELETE FROM audit_outbox WHERE event_type = %s",
                ("notification_settings.updated",),
            )

    def _audit_rows(self, trace_id: str | None = None) -> list[dict]:
        with self.storage.connection() as connection:
            if trace_id is None:
                rows = connection.execute(
                    """
                    SELECT service, event_type, topic, payload
                    FROM audit_outbox
                    WHERE event_type = 'notification_settings.updated'
                    ORDER BY created_at
                    """
                ).fetchall()
            else:
                rows = connection.execute(
                    """
                    SELECT service, event_type, topic, payload
                    FROM audit_outbox
                    WHERE event_type = 'notification_settings.updated'
                      AND payload->>'trace_id' = %s
                    ORDER BY created_at
                    """,
                    (trace_id,),
                ).fetchall()
        return [dict(row) for row in rows]

    def test_migration_creates_table_and_relaxes_send_count_check(self):
        migrate_notification_settings()
        with self.storage.connection() as connection:
            columns = {
                row["column_name"]: dict(row)
                for row in connection.execute(
                    """
                    SELECT column_name, data_type, character_maximum_length, is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = 'public' AND table_name = 'notification_settings'
                    """
                ).fetchall()
            }
            constraint = connection.execute(
                """
                SELECT pg_get_constraintdef(c.oid) AS definition
                FROM pg_constraint c
                JOIN pg_class t ON t.oid = c.conrelid
                WHERE t.relname = 'notification_attempts'
                  AND c.contype = 'c'
                  AND pg_get_constraintdef(c.oid) LIKE '%send_count%'
                """
            ).fetchone()

        self.assertEqual(
            set(columns),
            {
                "key",
                "value",
                "updated_at",
                "updated_by_user_id",
                "updated_by_user_name",
            },
        )
        self.assertEqual(columns["key"]["data_type"], "character varying")
        self.assertEqual(columns["key"]["character_maximum_length"], 64)
        self.assertEqual(columns["key"]["is_nullable"], "NO")
        self.assertEqual(columns["value"]["data_type"], "jsonb")
        self.assertEqual(columns["value"]["is_nullable"], "NO")
        self.assertEqual(columns["updated_at"]["data_type"], "timestamp with time zone")
        self.assertEqual(columns["updated_at"]["is_nullable"], "NO")
        self.assertEqual(columns["updated_by_user_id"]["character_maximum_length"], 64)
        self.assertEqual(columns["updated_by_user_id"]["is_nullable"], "NO")
        self.assertEqual(columns["updated_by_user_name"]["character_maximum_length"], 255)
        self.assertEqual(columns["updated_by_user_name"]["is_nullable"], "YES")
        self.assertIsNotNone(constraint)
        self.assertIn("send_count <= 5", constraint["definition"])

    def test_patch_persists_overrides_invalidates_cache_and_writes_audit(self):
        notification_settings.set_clock(lambda: 100.0)
        with ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(settings, "notification_stats_min_sample", 3)
            )
            stack.enter_context(
                mock.patch.object(settings, "notification_stats_recalc_batch", 100)
            )
            stack.enter_context(
                mock.patch.object(settings, "offer_link_base_url", "https://api.oms.test")
            )
            stack.enter_context(
                mock.patch.object(
                    settings,
                    "telegram_bot_token",
                    "secret-token-value-must-not-leak",
                )
            )
            initial = _item(
                get_notification_settings(),
                "NOTIFICATION_STATS_MIN_SAMPLE",
            )
            self.assertEqual(initial["source"], "default")

            response = patch_notification_settings(
                {
                    "NOTIFICATION_STATS_MIN_SAMPLE": 5,
                    "NOTIFICATION_STATS_RECALC_BATCH": 200,
                    "OFFER_LINK_BASE_URL": "https://links.example.test/base",
                },
                actor_id="admin-1",
                actor_name="admin@example.com",
                trace_id="trace-patch-success",
            )

            min_sample = _item(response, "NOTIFICATION_STATS_MIN_SAMPLE")
            self.assertEqual(min_sample["value"], 5)
            self.assertEqual(min_sample["default_value"], 3)
            self.assertEqual(min_sample["source"], "override")
            self.assertEqual(min_sample["updated_by"], "admin@example.com")
            self.assertRegex(min_sample["updated_at"], r"Z$")
            batch = _item(response, "NOTIFICATION_STATS_RECALC_BATCH")
            self.assertEqual(batch["value"], 200)
            self.assertEqual(batch["default_value"], 100)
            self.assertEqual(batch["apply_mode"], "next_run")
            self.assertEqual(batch["source"], "override")
            url = _item(response, "OFFER_LINK_BASE_URL")
            self.assertEqual(url["value"], "https://links.example.test/base")
            self.assertEqual(url["source"], "override")

            # Local cache was invalidated after commit, without advancing the clock.
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 5
            )
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_RECALC_BATCH"), 200
            )
            self.assertEqual(
                get_notification_setting("OFFER_LINK_BASE_URL"),
                "https://links.example.test/base",
            )

        with self.storage.connection() as connection:
            rows = {
                row["key"]: dict(row)
                for row in connection.execute(
                    "SELECT key, value, updated_by_user_id, updated_by_user_name FROM notification_settings"
                ).fetchall()
            }
        self.assertEqual(set(rows), {
            "NOTIFICATION_STATS_MIN_SAMPLE",
            "NOTIFICATION_STATS_RECALC_BATCH",
            "OFFER_LINK_BASE_URL",
        })
        self.assertEqual(rows["NOTIFICATION_STATS_MIN_SAMPLE"]["value"], 5)
        self.assertEqual(rows["NOTIFICATION_STATS_RECALC_BATCH"]["value"], 200)
        self.assertEqual(
            rows["OFFER_LINK_BASE_URL"]["value"],
            "https://links.example.test/base",
        )
        self.assertEqual(rows["NOTIFICATION_STATS_MIN_SAMPLE"]["updated_by_user_id"], "admin-1")
        self.assertEqual(
            rows["NOTIFICATION_STATS_MIN_SAMPLE"]["updated_by_user_name"],
            "admin@example.com",
        )

        audit = self._audit_rows("trace-patch-success")
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0]["service"], "OMS4")
        self.assertEqual(audit[0]["event_type"], "notification_settings.updated")
        self.assertEqual(audit[0]["topic"], settings.oms_audit_topic)
        payload = audit[0]["payload"]
        self.assertEqual(payload["action"], "notification_settings.updated")
        self.assertEqual(payload["actor_id"], "admin-1")
        self.assertEqual(payload["actor_name"], "admin@example.com")
        self.assertEqual(payload["trace_id"], "trace-patch-success")
        self.assertEqual(
            payload["requested_keys"],
            [
                "NOTIFICATION_STATS_MIN_SAMPLE",
                "NOTIFICATION_STATS_RECALC_BATCH",
                "OFFER_LINK_BASE_URL",
            ],
        )
        self.assertEqual(payload["changed_keys"], payload["requested_keys"])
        changes = {item["key"]: item for item in payload["changes"]}
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["old_value"], 3)
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["new_value"], 5)
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["old_source"], "default")
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["new_source"], "override")
        self.assertEqual(changes["NOTIFICATION_STATS_RECALC_BATCH"]["old_value"], 100)
        self.assertEqual(changes["NOTIFICATION_STATS_RECALC_BATCH"]["new_value"], 200)
        self.assertEqual(
            changes["OFFER_LINK_BASE_URL"]["new_value"],
            "https://links.example.test/base",
        )
        serialized = json.dumps(audit, ensure_ascii=False)
        self.assertNotIn("secret-token-value-must-not-leak", serialized)
        self.assertNotIn("Bearer", serialized)

    def test_patch_null_deletes_override_and_restores_default(self):
        with ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(settings, "notification_stats_min_sample", 3)
            )
            first = patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": 7},
                actor_id="admin-reset",
                actor_name="admin@example.com",
                trace_id="trace-reset-1",
            )
            self.assertEqual(
                _item(first, "NOTIFICATION_STATS_MIN_SAMPLE")["source"],
                "override",
            )
            with self.storage.connection() as connection:
                count = connection.execute(
                    "SELECT count(*) AS total FROM notification_settings WHERE key = 'NOTIFICATION_STATS_MIN_SAMPLE'"
                ).fetchone()["total"]
            self.assertEqual(count, 1)

            reset = patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": None},
                actor_id="admin-reset",
                actor_name="admin@example.com",
                trace_id="trace-reset-2",
            )
            item = _item(reset, "NOTIFICATION_STATS_MIN_SAMPLE")
            self.assertEqual(item["value"], 3)
            self.assertEqual(item["default_value"], 3)
            self.assertEqual(item["source"], "default")
            self.assertIsNone(item["updated_at"])
            self.assertIsNone(item["updated_by"])
            self.assertEqual(
                get_notification_setting_int("NOTIFICATION_STATS_MIN_SAMPLE"), 3
            )

            with self.storage.connection() as connection:
                count = connection.execute(
                    "SELECT count(*) AS total FROM notification_settings WHERE key = 'NOTIFICATION_STATS_MIN_SAMPLE'"
                ).fetchone()["total"]
            self.assertEqual(count, 0)

            again = patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": None},
                actor_id="admin-reset",
                actor_name="admin@example.com",
                trace_id="trace-reset-3",
            )
            self.assertEqual(
                _item(again, "NOTIFICATION_STATS_MIN_SAMPLE")["source"],
                "default",
            )

        changes = {
            item["key"]: item
            for item in self._audit_rows("trace-reset-2")[0]["payload"]["changes"]
        }
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["old_value"], 7)
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["new_value"], 3)
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["old_source"], "override")
        self.assertEqual(changes["NOTIFICATION_STATS_MIN_SAMPLE"]["new_source"], "default")

    def test_repeated_patch_with_same_value_is_audited(self):
        with mock.patch.object(settings, "notification_stats_min_sample", 3):
            first = patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": 4},
                actor_id="admin-1",
                actor_name="admin@example.com",
                trace_id="trace-same-1",
            )
            second = patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": 4},
                actor_id="admin-2",
                actor_name="admin-2@example.com",
                trace_id="trace-same-2",
            )
            self.assertEqual(
                _item(first, "NOTIFICATION_STATS_MIN_SAMPLE")["updated_by"],
                "admin@example.com",
            )
            self.assertEqual(
                _item(second, "NOTIFICATION_STATS_MIN_SAMPLE")["updated_by"],
                "admin-2@example.com",
            )
        first_audit = self._audit_rows("trace-same-1")[0]["payload"]
        second_audit = self._audit_rows("trace-same-2")[0]["payload"]
        self.assertEqual(first_audit["changed_keys"], ["NOTIFICATION_STATS_MIN_SAMPLE"])
        self.assertEqual(second_audit["requested_keys"], ["NOTIFICATION_STATS_MIN_SAMPLE"])
        self.assertEqual(second_audit["changed_keys"], [])
        self.assertEqual(
            second_audit["changes"][0]["old_value"],
            4,
        )
        self.assertEqual(
            second_audit["changes"][0]["new_value"],
            4,
        )

    def test_invalid_patch_is_atomic_and_writes_no_audit(self):
        with mock.patch.object(settings, "notification_stats_min_sample", 3):
            patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": 6},
                actor_id="admin-atomic",
                actor_name=None,
                trace_id="trace-existing",
            )
        before_audit = len(self._audit_rows())
        invalid_cases = [
            (
                {"NOTIFICATION_STATS_MIN_SAMPLE": 8, "UNKNOWN_KEY": 1},
                "unknown_setting",
                None,
            ),
            (
                {
                    "NOTIFICATION_STATS_MIN_SAMPLE": 8,
                    "OFFER_LINK_BASE_URL": "ftp://bad.example",
                },
                "invalid_setting",
                "OFFER_LINK_BASE_URL",
            ),
            (
                {"NOTIFICATION_STATS_MIN_SAMPLE": 8, "TELEGRAM_BOT_TOKEN": "x"},
                "setting_not_editable",
                None,
            ),
            (
                {
                    "NOTIFICATION_STATS_MIN_SAMPLE": 8,
                    "NOTIFICATION_STATS_RECALC_SCHEDULE": "0 5 * * *",
                },
                "setting_not_editable",
                None,
            ),
            (
                {"NOTIFICATION_STATS_MIN_SAMPLE": 8, "NOTIFICATION_STATS_RECALC_BATCH": 0},
                "invalid_setting",
                "NOTIFICATION_STATS_RECALC_BATCH",
            ),
        ]
        for payload, code, field in invalid_cases:
            with self.subTest(payload=payload):
                with self.assertRaises(NotificationSettingsError) as raised:
                    patch_notification_settings(
                        payload,
                        actor_id="admin-atomic",
                        actor_name=None,
                        trace_id="trace-invalid",
                    )
                self.assertEqual(raised.exception.code, code)
                self.assertEqual(raised.exception.field, field)

        with self.storage.connection() as connection:
            rows = {
                row["key"]: row["value"]
                for row in connection.execute(
                    "SELECT key, value FROM notification_settings"
                ).fetchall()
            }
        self.assertEqual(rows, {"NOTIFICATION_STATS_MIN_SAMPLE": 6})
        self.assertEqual(len(self._audit_rows()), before_audit)

    def test_database_error_rolls_back_override_and_audit(self):
        with mock.patch.object(
            notification_settings,
            "record_audit_event",
            side_effect=RuntimeError("audit write failed"),
        ):
            with self.assertRaises(RuntimeError):
                patch_notification_settings(
                    {"NOTIFICATION_STATS_MIN_SAMPLE": 9},
                    actor_id="admin-rollback",
                    actor_name=None,
                    trace_id="trace-rollback",
                )
        with self.storage.connection() as connection:
            count = connection.execute(
                "SELECT count(*) AS total FROM notification_settings"
            ).fetchone()["total"]
        self.assertEqual(count, 0)
        self.assertEqual(self._audit_rows(), [])

    def test_patch_real_auth_headers_and_secret_values_are_absent_from_audit(self):
        with mock.patch.object(settings, "notification_stats_min_sample", 3):
            patch_notification_settings(
                {"NOTIFICATION_STATS_MIN_SAMPLE": 5},
                actor_id="42",
                actor_name="admin@example.com",
                trace_id="trace-audit-clean",
            )
        payload = self._audit_rows("trace-audit-clean")[0]["payload"]
        serialized = json.dumps(payload, ensure_ascii=False)
        for forbidden in (
            "Authorization",
            "Bearer",
            "TELEGRAM_BOT_TOKEN",
            "TELEGRAM_WEBHOOK_PATH_SECRET",
            "NOTIFICATION_ENCRYPTION_KEY",
            "OFFER_URL_ENCRYPTION_KEY",
            "secret",
        ):
            self.assertNotIn(forbidden, serialized)

    def test_next_stats_run_uses_window_and_batch_overrides(self):
        now = utcnow()
        persons = [new_person_id(), new_person_id()]
        self.person_ids.extend(persons)
        with self.storage.connection() as connection:
            for person_id in persons:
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
        self._add_stats_attempt(persons[0], sent_at=now - timedelta(days=10))
        self._add_stats_attempt(persons[0], sent_at=now - timedelta(days=60))
        self._add_stats_attempt(persons[1], sent_at=now - timedelta(days=5))

        with ExitStack() as stack:
            stack.enter_context(
                mock.patch.object(settings, "notification_stats_window_days", 90)
            )
            stack.enter_context(
                mock.patch.object(settings, "notification_stats_recalc_batch", 100)
            )
            patched = patch_notification_settings(
                {
                    "NOTIFICATION_STATS_WINDOW_DAYS": 30,
                    "NOTIFICATION_STATS_RECALC_BATCH": 1,
                },
                actor_id="admin-stats",
                actor_name=None,
                trace_id="trace-stats",
            )
            self.assertEqual(
                _item(patched, "NOTIFICATION_STATS_WINDOW_DAYS")["value"], 30
            )
            self.assertEqual(
                _item(patched, "NOTIFICATION_STATS_RECALC_BATCH")["value"], 1
            )
            result = ChannelStatsRecalculator().run(now=now)

        self.assertTrue(result["acquired"])
        self.assertGreaterEqual(result["batches"], 2)
        with self.storage.connection() as connection:
            rows = {
                int(row["person_id"]): dict(row)
                for row in connection.execute(
                    """
                    SELECT person_id, window_days, delivered_count
                    FROM person_channel_stats
                    WHERE person_id = ANY(%s)
                    """,
                    (persons,),
                ).fetchall()
            }
        self.assertEqual(rows[persons[0]]["window_days"], 30)
        self.assertEqual(rows[persons[0]]["delivered_count"], 1)
        self.assertEqual(rows[persons[1]]["window_days"], 30)
        self.assertEqual(rows[persons[1]]["delivered_count"], 1)

    def _add_stats_attempt(self, person_id: int, *, sent_at: datetime) -> None:
        notification_id = uuid4()
        with self.stats_storage.connection() as connection:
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
                    notification_settings.Jsonb({})
                    if hasattr(notification_settings, "Jsonb")
                    else _jsonb({}),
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
                ) VALUES (%s, %s, 'email', 1, %s, 'sent', 1, %s, %s, NULL, NULL, NULL)
                """,
                (
                    uuid4(),
                    notification_id,
                    uuid4().hex + uuid4().hex,
                    sent_at,
                    sent_at,
                ),
            )


def _jsonb(value):
    from psycopg.types.json import Jsonb

    return Jsonb(value)


if __name__ == "__main__":
    unittest.main()
