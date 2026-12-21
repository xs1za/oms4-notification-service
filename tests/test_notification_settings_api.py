from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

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

from cryptography.hazmat.primitives import hashes  # noqa: E402
from cryptography.hazmat.primitives.asymmetric import padding, rsa  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from _offer_support import migrate_all  # noqa: E402
from app import auth  # noqa: E402
from app import notification_settings  # noqa: E402
from app.channel_storage import channel_storage  # noqa: E402
from app.main import app  # noqa: E402
from app.notification_settings import (  # noqa: E402
    SETTINGS_REGISTRY,
    notification_settings_patch_total,
    reset_cache,
)
from app.settings import settings  # noqa: E402

PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
KID = "api-test-key-1"
TRACEPARENT = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
TRACE_ID = "0123456789abcdef0123456789abcdef"
SETTINGS_URL = "/admin/notification-settings"
REGISTRY_KEYS = [item.key for item in SETTINGS_REGISTRY]


def _b64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _claims(roles: list[str]) -> dict:
    return {
        "iss": "urn:it-spectr:oms1",
        "aud": "oms-api",
        "typ": "user",
        "sub": "qa.user",
        "uid": "42",
        "roles": roles,
        "iat": int(time.time()),
        "exp": int(time.time()) + 300,
        "jti": "api-test-jti",
    }


def _token(roles: list[str]) -> str:
    header = {"alg": "RS256", "typ": "JWT", "kid": KID}
    signing_input = ".".join(
        [
            _b64url(json.dumps(header).encode("utf-8")),
            _b64url(json.dumps(_claims(roles)).encode("utf-8")),
        ]
    )
    signature = PRIVATE_KEY.sign(
        signing_input.encode("ascii"),
        padding.PKCS1v15(),
        hashes.SHA256(),
    )
    return f"{signing_input}.{_b64url(signature)}"


def _item(response: dict, key: str) -> dict:
    return next(item for item in response["items"] if item["key"] == key)


def _patch_metric(result: str) -> float:
    return notification_settings_patch_total.labels(result=result)._value.get()


class NotificationSettingsApiAuthTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)
        cls.jwks = {KID: PRIVATE_KEY.public_key()}

    def setUp(self):
        auth.reset_jwks_cache()
        reset_cache()
        self.fetch = mock.patch.object(
            notification_settings.notification_settings_storage,
            "fetch_overrides",
            return_value=[],
        )
        self.fetch_mock = self.fetch.start()
        self.addCleanup(self.fetch.stop)
        self.addCleanup(auth.reset_jwks_cache)
        self.addCleanup(reset_cache)

    def _auth_patches(self):
        return (
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
        )

    def _request(self, method: str, *, roles: list[str] | None = None, **kwargs):
        auth_patch, jwks_patch = self._auth_patches()
        headers = dict(kwargs.pop("headers", {}))
        if roles is not None:
            headers["Authorization"] = f"Bearer {_token(roles)}"
        with auth_patch, jwks_patch:
            return self.client.request(method, SETTINGS_URL, headers=headers, **kwargs)

    def test_missing_and_invalid_jwt_return_401_invalid_token(self):
        cases = [
            ("get", None),
            ("patch", {"json": {"NOTIFICATION_STATS_MIN_SAMPLE": 5}}),
        ]
        with (
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
        ):
            for method, kwargs in cases:
                with self.subTest(method=method, token="missing"):
                    response = self.client.request(method, SETTINGS_URL, **(kwargs or {}))
                    self.assertEqual(response.status_code, 401)
                    self.assertEqual(response.json()["detail"]["code"], "invalid_token")

                with self.subTest(method=method, token="malformed"):
                    headers = {"Authorization": "Bearer not-a-jwt"}
                    response = self.client.request(
                        method,
                        SETTINGS_URL,
                        headers=headers,
                        **(kwargs or {}),
                    )
                    self.assertEqual(response.status_code, 401)
                    self.assertEqual(response.json()["detail"]["code"], "invalid_token")
        self.assertEqual(self.fetch_mock.call_count, 0)

    def test_get_allows_all_operator_roles_with_masked_secrets(self):
        for role in ("manager", "supervisor", "administrator"):
            with self.subTest(role=role):
                with (
                    mock.patch.object(settings, "telegram_bot_token", "bot-secret"),
                    mock.patch.object(
                        settings,
                        "notification_encryption_key",
                        "encryption-secret",
                    ),
                ):
                    response = self._request("get", roles=[role])
                self.assertEqual(response.status_code, 200)
                body = response.json()
                self.assertEqual(
                    [item["key"] for item in body["items"]],
                    REGISTRY_KEYS,
                )
                token = _item(body, "TELEGRAM_BOT_TOKEN")
                self.assertIsNone(token["value"])
                self.assertTrue(token["configured"])
                self.assertEqual(
                    set(token),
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
                self.assertNotIn("bot-secret", response.text)
                self.assertNotIn("encryption-secret", response.text)

    def test_get_rejects_user_without_operator_role(self):
        response = self._request("get", roles=["external_user"])
        self.assertEqual(response.status_code, 403)
        detail = response.json()["detail"]
        self.assertEqual(detail["code"], "operator_role_required")
        self.assertEqual(set(detail), {"code", "message"})
        self.assertEqual(self.fetch_mock.call_count, 0)

    def test_patch_requires_administrator_role_and_increments_forbidden_metric(self):
        before = _patch_metric("forbidden")
        with mock.patch(
            "app.main.patch_notification_settings",
            side_effect=AssertionError("handler must not run"),
        ):
            for roles in (["manager"], ["supervisor"], []):
                with self.subTest(roles=roles):
                    response = self._request(
                        "patch",
                        roles=roles,
                        json={"NOTIFICATION_STATS_MIN_SAMPLE": 5},
                    )
                    self.assertEqual(response.status_code, 403)
                    detail = response.json()["detail"]
                    self.assertEqual(detail["code"], "administrator_role_required")
                    self.assertEqual(set(detail), {"code", "message"})
        self.assertEqual(_patch_metric("forbidden"), before + 3)
        self.assertEqual(self.fetch_mock.call_count, 0)

    def test_patch_administrator_passes_actor_trace_and_payload_and_returns_full_items(self):
        with (
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
            mock.patch.object(settings, "notification_stats_min_sample", 3),
        ):
            expected = notification_settings.get_notification_settings()
            with mock.patch(
                "app.main.patch_notification_settings",
                return_value=expected,
            ) as patch_mock:
                response = self.client.patch(
                    SETTINGS_URL,
                    headers={
                        "Authorization": f"Bearer {_token(['administrator'])}",
                        "traceparent": TRACEPARENT,
                    },
                    json={"NOTIFICATION_STATS_MIN_SAMPLE": 5},
                )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), expected)
        self.assertEqual(
            [item["key"] for item in response.json()["items"]],
            REGISTRY_KEYS,
        )
        patch_mock.assert_called_once_with(
            {"NOTIFICATION_STATS_MIN_SAMPLE": 5},
            actor_id="42",
            actor_name="qa.user",
            trace_id=TRACE_ID,
        )

    def test_local_header_mode_remains_supported_for_get_and_patch(self):
        with mock.patch.object(
            notification_settings.notification_settings_storage,
            "fetch_overrides",
            return_value=[],
        ):
            expected = notification_settings.get_notification_settings()

        with (
            mock.patch.object(settings, "ops_auth_mode", "local_header"),
            mock.patch.object(settings, "app_env", "local"),
            mock.patch(
                "app.main.patch_notification_settings",
                return_value=expected,
            ) as patch_mock,
        ):
            get_response = self.client.get(
                SETTINGS_URL,
                headers={"X-Operational-Role": "operations"},
            )
            patch_response = self.client.patch(
                SETTINGS_URL,
                headers={"X-Operational-Role": "operations"},
                json={"NOTIFICATION_STATS_MIN_SAMPLE": 5},
            )
            denied_get = self.client.get(SETTINGS_URL)
            denied_patch = self.client.patch(
                SETTINGS_URL,
                headers={"X-Operational-Role": "viewer"},
                json={"NOTIFICATION_STATS_MIN_SAMPLE": 5},
            )

        self.assertEqual(get_response.status_code, 200)
        self.assertEqual(get_response.json(), expected)
        self.assertEqual(patch_response.status_code, 200)
        patch_mock.assert_called_once_with(
            {"NOTIFICATION_STATS_MIN_SAMPLE": 5},
            actor_id="operations",
            actor_name=None,
            trace_id=mock.ANY,
        )
        self.assertEqual(denied_get.status_code, 403)
        self.assertEqual(
            denied_get.json()["detail"]["code"],
            "operator_role_required",
        )
        self.assertEqual(denied_patch.status_code, 403)
        self.assertEqual(
            denied_patch.json()["detail"]["code"],
            "operator_role_required",
        )


class NotificationSettingsApiValidationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)
        cls.jwks = {KID: PRIVATE_KEY.public_key()}

    def setUp(self):
        auth.reset_jwks_cache()
        reset_cache()
        self.addCleanup(auth.reset_jwks_cache)
        self.addCleanup(reset_cache)

    def _patch_as_admin(self, **kwargs):
        headers = {"Authorization": f"Bearer {_token(['administrator'])}"}
        headers.update(kwargs.pop("headers", {}))
        with (
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
        ):
            return self.client.patch(
                SETTINGS_URL,
                headers=headers,
                **kwargs,
            )

    def test_invalid_patch_payloads_return_contract_errors_before_database(self):
        cases = [
            ({"json": {}}, "empty_patch", None),
            ({}, "empty_patch", None),
            ({"json": {"UNKNOWN_KEY": 1}}, "unknown_setting", None),
            ({"json": {"TELEGRAM_BOT_TOKEN": "x"}}, "setting_not_editable", None),
            (
                {"json": {"NOTIFICATION_STATS_RECALC_SCHEDULE": "0 5 * * *"}},
                "setting_not_editable",
                None,
            ),
            (
                {"json": {"OFFER_LINK_BASE_URL": "ftp://example.com"}},
                "invalid_setting",
                "OFFER_LINK_BASE_URL",
            ),
            (
                {"json": {"OFFER_LINK_BASE_URL": "https://example.com/"}},
                "invalid_setting",
                "OFFER_LINK_BASE_URL",
            ),
            (
                {"json": {"NOTIFICATION_STATS_MIN_SAMPLE": 0}},
                "invalid_setting",
                "NOTIFICATION_STATS_MIN_SAMPLE",
            ),
            (
                {"json": {"NOTIFICATION_STATS_MIN_SAMPLE": 101}},
                "invalid_setting",
                "NOTIFICATION_STATS_MIN_SAMPLE",
            ),
            (
                {"json": {"NOTIFICATION_STATS_MIN_SAMPLE": True}},
                "invalid_setting",
                "NOTIFICATION_STATS_MIN_SAMPLE",
            ),
            (
                {
                    "json": {
                        "NOTIFICATION_STATS_MIN_SAMPLE": 8,
                        "NOTIFICATION_STATS_RECALC_BATCH": 0,
                    }
                },
                "invalid_setting",
                "NOTIFICATION_STATS_RECALC_BATCH",
            ),
            (
                {
                    "json": {
                        "NOTIFICATION_STATS_MIN_SAMPLE": 8,
                        "TELEGRAM_BOT_TOKEN": "x",
                    }
                },
                "setting_not_editable",
                None,
            ),
        ]
        before = {
            code: _patch_metric(code)
            for code in (
                "empty_patch",
                "unknown_setting",
                "setting_not_editable",
                "invalid_setting",
            )
        }
        with mock.patch.object(
            notification_settings,
            "_connection",
            side_effect=AssertionError("database must not be touched"),
        ):
            for kwargs, code, field in cases:
                with self.subTest(kwargs=kwargs, code=code):
                    response = self._patch_as_admin(**kwargs)
                    self.assertEqual(response.status_code, 422)
                    detail = response.json()["detail"]
                    self.assertEqual(detail["code"], code)
                    self.assertIsInstance(detail["message"], str)
                    if field is None:
                        self.assertEqual(set(detail), {"code", "message"})
                    else:
                        self.assertEqual(detail["field"], field)
                        self.assertEqual(
                            set(detail),
                            {"code", "message", "field"},
                        )
        for code, count in before.items():
            with self.subTest(code=code):
                self.assertGreater(_patch_metric(code), count)

    def test_patch_unknown_setting_error_format_and_no_partial_write(self):
        with mock.patch.object(
            notification_settings,
            "_connection",
            side_effect=AssertionError("database must not be touched"),
        ):
            response = self._patch_as_admin(
                json={
                    "NOTIFICATION_STATS_MIN_SAMPLE": 5,
                    "UNKNOWN_KEY": 1,
                }
            )
        self.assertEqual(response.status_code, 422)
        self.assertEqual(
            response.json(),
            {
                "detail": {
                    "code": "unknown_setting",
                    "message": "Unknown notification setting: UNKNOWN_KEY",
                }
            },
        )

    def test_malformed_json_uses_notification_settings_error_contract(self):
        before = _patch_metric("invalid_setting")
        with mock.patch(
            "app.main.patch_notification_settings",
            side_effect=AssertionError("handler must not run"),
        ):
            response = self._patch_as_admin(
                content="{bad",
                headers={"Content-Type": "application/json"},
            )

        self.assertEqual(response.status_code, 422)
        self.assertEqual(
            response.json(),
            {
                "detail": {
                    "code": "invalid_setting",
                    "message": "PATCH body must be a valid JSON object",
                    "field": "body",
                }
            },
        )
        self.assertEqual(_patch_metric("invalid_setting"), before + 1)

    def test_malformed_json_still_checks_authentication_and_role_first(self):
        before = _patch_metric("invalid_setting")
        with (
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
        ):
            missing_token = self.client.patch(
                SETTINGS_URL,
                content="{bad",
                headers={"Content-Type": "application/json"},
            )
            manager = self.client.patch(
                SETTINGS_URL,
                content="{bad",
                headers={
                    "Authorization": f"Bearer {_token(['manager'])}",
                    "Content-Type": "application/json",
                },
            )

        self.assertEqual(missing_token.status_code, 401)
        self.assertEqual(missing_token.json()["detail"]["code"], "invalid_token")
        self.assertEqual(manager.status_code, 403)
        self.assertEqual(
            manager.json()["detail"]["code"], "administrator_role_required"
        )
        self.assertEqual(_patch_metric("invalid_setting"), before)

    def test_patch_database_work_runs_outside_event_loop(self):
        offloaded = False

        def fake_patch(payload, **kwargs):
            nonlocal offloaded
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                offloaded = True
            else:
                offloaded = False
            return {"items": []}

        with mock.patch(
            "app.main.patch_notification_settings",
            side_effect=fake_patch,
        ):
            response = self._patch_as_admin(
                json={"NOTIFICATION_STATS_MIN_SAMPLE": 5}
            )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(offloaded)

    def test_generated_openapi_documents_patch_request_body(self):
        operation = app.openapi()["paths"]["/admin/notification-settings"]["patch"]
        request_body = operation.get("requestBody")
        self.assertIsNotNone(request_body)
        self.assertTrue(request_body["required"])
        schema = request_body["content"]["application/json"]["schema"]
        self.assertEqual(schema["type"], "object")
        self.assertEqual(schema["minProperties"], 1)
        self.assertEqual(
            schema["additionalProperties"],
            {
                "oneOf": [
                    {"type": "integer"},
                    {"type": "string"},
                    {"type": "null"},
                ]
            },
        )


class NotificationSettingsApiMetricsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)
        cls.jwks = {KID: PRIVATE_KEY.public_key()}

    def setUp(self):
        auth.reset_jwks_cache()
        notification_settings.reset_clock()
        self.addCleanup(auth.reset_jwks_cache)
        self.addCleanup(notification_settings.reset_clock)

    def test_metrics_reflect_forbidden_patch_validation_and_cache_age(self):
        now = [100.0]
        notification_settings.set_clock(lambda: now[0])
        with (
            mock.patch.object(
                notification_settings.notification_settings_storage,
                "fetch_overrides",
                return_value=[],
            ),
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
        ):
            forbidden_before = _patch_metric("forbidden")
            forbidden_response = self.client.patch(
                SETTINGS_URL,
                headers={"Authorization": f"Bearer {_token(['manager'])}"},
                json={"NOTIFICATION_STATS_MIN_SAMPLE": 5},
            )
            invalid_before = _patch_metric("invalid_setting")
            invalid_response = self.client.patch(
                SETTINGS_URL,
                headers={
                    "Authorization": f"Bearer {_token(['administrator'])}"
                },
                json={"OFFER_LINK_BASE_URL": "ftp://example.com"},
            )
            get_response = self.client.get(
                SETTINGS_URL,
                headers={"Authorization": f"Bearer {_token(['manager'])}"},
            )

            self.assertEqual(forbidden_response.status_code, 403)
            self.assertEqual(invalid_response.status_code, 422)
            self.assertEqual(get_response.status_code, 200)
            self.assertEqual(_patch_metric("forbidden"), forbidden_before + 1)
            self.assertEqual(
                _patch_metric("invalid_setting"),
                invalid_before + 1,
            )

            now[0] = 112.5
            with (
                mock.patch("app.main.refresh_problem_event_metrics"),
                mock.patch("app.main.refresh_stats_lag_metrics"),
                mock.patch.object(channel_storage, "refresh_metrics"),
            ):
                metrics_response = self.client.get("/metrics")

        self.assertEqual(metrics_response.status_code, 200)
        self.assertIn(
            'oms4_notification_settings_patch_total{result="forbidden"}',
            metrics_response.text,
        )
        self.assertIn(
            'oms4_notification_settings_patch_total{result="invalid_setting"}',
            metrics_response.text,
        )
        self.assertIn(
            "oms4_notification_settings_cache_age_seconds 12.5",
            metrics_response.text,
        )


class NotificationSettingsApiIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            migrate_all()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        cls.client = TestClient(app)
        cls.jwks = {KID: PRIVATE_KEY.public_key()}
        cls.storage = notification_settings.notification_settings_storage

    def setUp(self):
        auth.reset_jwks_cache()
        reset_cache()
        self._cleanup()
        self.addCleanup(auth.reset_jwks_cache)
        self.addCleanup(reset_cache)
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        reset_cache()
        with self.storage.connection() as connection:
            connection.execute("DELETE FROM notification_settings")
            connection.execute(
                "DELETE FROM audit_outbox WHERE event_type = %s",
                ("notification_settings.updated",),
            )

    def _request(self, method: str, roles: list[str], **kwargs):
        with (
            mock.patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            mock.patch("app.auth._fetch_jwks", return_value=self.jwks),
        ):
            return self.client.request(
                method,
                SETTINGS_URL,
                headers={
                    "Authorization": f"Bearer {_token(roles)}",
                    "traceparent": TRACEPARENT,
                },
                **kwargs,
            )

    def _audit_payloads(self) -> list[dict]:
        with self.storage.connection() as connection:
            rows = connection.execute(
                """
                SELECT payload
                FROM audit_outbox
                WHERE event_type = 'notification_settings.updated'
                ORDER BY created_at
                """
            ).fetchall()
        return [dict(row["payload"]) for row in rows]

    def test_admin_patch_get_reset_and_audit_over_http(self):
        with (
            mock.patch.object(settings, "notification_stats_min_sample", 3),
            mock.patch.object(settings, "notification_stats_recalc_batch", 100),
        ):
            initial = self._request("get", ["manager"])
            self.assertEqual(initial.status_code, 200)
            self.assertEqual(
                _item(initial.json(), "NOTIFICATION_STATS_MIN_SAMPLE")["source"],
                "default",
            )

            patched = self._request(
                "patch",
                ["administrator"],
                json={
                    "NOTIFICATION_STATS_MIN_SAMPLE": 5,
                    "NOTIFICATION_STATS_RECALC_BATCH": 200,
                },
            )
            self.assertEqual(patched.status_code, 200)
            body = patched.json()
            min_sample = _item(body, "NOTIFICATION_STATS_MIN_SAMPLE")
            self.assertEqual(min_sample["value"], 5)
            self.assertEqual(min_sample["source"], "override")
            self.assertEqual(min_sample["updated_by"], "qa.user")
            self.assertTrue(min_sample["updated_at"].endswith("Z"))
            batch = _item(body, "NOTIFICATION_STATS_RECALC_BATCH")
            self.assertEqual(batch["value"], 200)
            self.assertEqual(batch["apply_mode"], "next_run")
            self.assertEqual(batch["source"], "override")

            read_back = self._request("get", ["supervisor"])
            self.assertEqual(read_back.status_code, 200)
            self.assertEqual(
                _item(read_back.json(), "NOTIFICATION_STATS_MIN_SAMPLE")["value"],
                5,
            )

            reset = self._request(
                "patch",
                ["administrator"],
                json={"NOTIFICATION_STATS_MIN_SAMPLE": None},
            )
            self.assertEqual(reset.status_code, 200)
            reset_item = _item(reset.json(), "NOTIFICATION_STATS_MIN_SAMPLE")
            self.assertEqual(reset_item["value"], 3)
            self.assertEqual(reset_item["source"], "default")
            self.assertIsNone(reset_item["updated_at"])
            self.assertIsNone(reset_item["updated_by"])

            denied = self._request(
                "patch",
                ["manager"],
                json={"NOTIFICATION_STATS_MIN_SAMPLE": 8},
            )
            self.assertEqual(denied.status_code, 403)
            self.assertEqual(
                denied.json()["detail"]["code"],
                "administrator_role_required",
            )

        payloads = self._audit_payloads()
        self.assertEqual(len(payloads), 2)
        first = payloads[0]
        self.assertEqual(first["actor_id"], "42")
        self.assertEqual(first["actor_name"], "qa.user")
        self.assertEqual(first["action"], "notification_settings.updated")
        self.assertEqual(first["trace_id"], TRACE_ID)
        self.assertEqual(
            {change["key"] for change in first["changes"]},
            {"NOTIFICATION_STATS_MIN_SAMPLE", "NOTIFICATION_STATS_RECALC_BATCH"},
        )
        self.assertEqual(
            payloads[1]["changed_keys"],
            ["NOTIFICATION_STATS_MIN_SAMPLE"],
        )
        serialized = json.dumps(payloads, ensure_ascii=False)
        self.assertNotIn("Bearer", serialized)
        self.assertNotIn("Authorization", serialized)
        self.assertNotIn("TELEGRAM_BOT_TOKEN", serialized)


if __name__ == "__main__":
    unittest.main()
