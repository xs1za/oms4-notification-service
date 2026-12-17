from __future__ import annotations

import io
import json
import sys
import unittest
import urllib.error
from datetime import timedelta
from pathlib import Path
from unittest import mock
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).parent))

from _offer_support import (  # noqa: E402
    cleanup_person,
    insert_binding,
    migrate_all,
    new_person_id,
    seed_offer_notification,
    utcnow,
)
from app import channel_worker  # noqa: E402
from app.channel_adapters import (  # noqa: E402
    DeliveryResult,
    EmailAdapter,
    RenderedMessage,
    TelegramAdapter,
    TelegramRateLimiter,
    render_offer_message,
)
from app.channel_storage import encrypt_value  # noqa: E402
from app.channel_worker import (  # noqa: E402
    ChannelWorker,
    Oms5DeliveryLinkClient,
    OfferNotActive,
    Oms5Unavailable,
    get_service_token,
    reset_service_token_cache,
)
from app.offer_delivery import (  # noqa: E402
    OfferDeliveryStorage,
    decrypt_offer_url,
    encrypt_offer_url,
)
from app.reconciler import OfferDeliveryReconciler  # noqa: E402
from app.settings import settings  # noqa: E402


class FakeResponse:
    def __init__(self, payload: dict, status: int = 200) -> None:
        self._body = json.dumps(payload).encode("utf-8")
        self.status = status

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class AdapterUnitTest(unittest.TestCase):
    def setUp(self):
        self.old_key = settings.notification_encryption_key
        self.old_offer_key = settings.offer_url_encryption_key
        settings.notification_encryption_key = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
        settings.offer_url_encryption_key = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
        self.old_bot_token = settings.telegram_bot_token
        settings.telegram_bot_token = "bot-token"

    def tearDown(self):
        settings.notification_encryption_key = self.old_key
        settings.offer_url_encryption_key = self.old_offer_key
        settings.telegram_bot_token = self.old_bot_token

    def test_render_template_and_telegram_limit(self):
        template = {
            "subject": "Смена {object_name}",
            "body": "{client_name} {offer_link} {pay} " + "x" * 5000,
        }
        message = render_offer_message(
            template,
            {
                "client_name": "Клиент",
                "object_name": "Объект",
                "offer_link": "https://api.oms.test/v1/offer-links/token",
                "pay": {"rate": "400.00", "currency": "RUB", "unit": "hour"},
            },
            channel_code="telegram",
        )
        self.assertEqual(message.subject, "Смена Объект")
        self.assertEqual(len(message.text), 4096)
        self.assertIn("400.00 RUB/hour", message.text)

    def test_email_adapter_maps_results(self):
        binding = {"address_encrypted": encrypt_value("user@example.com")}
        with mock.patch(
            "app.channel_adapters.send_email_message",
            return_value={"status": "sent"},
        ):
            result = EmailAdapter().send(binding, RenderedMessage("S", "B"))
        self.assertEqual(result.status, "sent")
        self.assertIsNotNone(result.provider_message_id)
        with mock.patch(
            "app.channel_adapters.send_email_message",
            return_value={"status": "failed", "permanent": True, "error": "bad"},
        ):
            result = EmailAdapter().send(binding, RenderedMessage("S", "B"))
        self.assertEqual(result.status, "permanent_error")
        with mock.patch(
            "app.channel_adapters.send_email_message",
            return_value={"status": "failed", "permanent": False, "error": "timeout"},
        ):
            result = EmailAdapter().send(binding, RenderedMessage("S", "B"))
        self.assertEqual(result.status, "retryable_error")

    def _telegram_binding(self):
        return {"address_encrypted": encrypt_value("-1001234567890")}

    def test_telegram_adapter_sent_and_429_and_403(self):
        adapter = TelegramAdapter()
        binding = self._telegram_binding()
        with mock.patch(
            "app.channel_adapters.urllib.request.urlopen",
            return_value=FakeResponse({"ok": True, "result": {"message_id": 55}}),
        ):
            result = adapter.send(binding, RenderedMessage("", "text"))
        self.assertEqual(result.status, "sent")
        self.assertEqual(result.provider_message_id, "55")

        def raise_http(code: int, payload: dict):
            return urllib.error.HTTPError(
                "https://api.telegram.org",
                code,
                "error",
                {},
                io.BytesIO(json.dumps(payload).encode("utf-8")),
            )

        with mock.patch(
            "app.channel_adapters.urllib.request.urlopen",
            side_effect=raise_http(429, {"ok": False, "parameters": {"retry_after": 77}}),
        ):
            result = adapter.send(binding, RenderedMessage("", "text"))
        self.assertEqual(result.status, "retryable_error")
        self.assertEqual(result.retry_after_seconds, 77)
        self.assertEqual(result.error_code, "telegram_rate_limited")

        with mock.patch(
            "app.channel_adapters.urllib.request.urlopen",
            side_effect=raise_http(403, {"ok": False}),
        ):
            result = adapter.send(binding, RenderedMessage("", "text"))
        self.assertEqual(result.status, "permanent_error")
        self.assertEqual(result.error_code, "bot_blocked")

        with mock.patch(
            "app.channel_adapters.urllib.request.urlopen",
            side_effect=urllib.error.URLError("timeout"),
        ):
            result = adapter.send(binding, RenderedMessage("", "text"))
        self.assertEqual(result.status, "retryable_error")

    def test_telegram_rate_limiter_enforces_chat_interval(self):
        now = [0.0]
        sleeps: list[float] = []

        def clock():
            return now[0]

        def sleep(seconds):
            sleeps.append(seconds)
            now[0] += seconds

        limiter = TelegramRateLimiter(
            messages_per_second=30,
            chat_messages_per_second=1,
            clock=clock,
            sleep=sleep,
        )
        limiter.acquire("chat-1")
        limiter.acquire("chat-2")
        self.assertAlmostEqual(sleeps[-1], 1 / 30, places=4)
        limiter.acquire("chat-1")
        self.assertGreaterEqual(sleeps[-1], 0.96)

    def test_service_token_cache_and_401_refresh(self):
        reset_service_token_cache()
        old_secret = settings.service_client_secret
        settings.service_client_secret = "secret"
        calls: list[str] = []

        def fake_urlopen(request, timeout=0):
            url = request.full_url
            calls.append(url)
            if url.endswith("/auth/service-token"):
                token = f"token-{len([c for c in calls if c.endswith('/auth/service-token')])}"
                return FakeResponse(
                    {
                        "access_token": token,
                        "expires_at": (utcnow() + timedelta(minutes=5)).isoformat().replace("+00:00", "Z"),
                    }
                )
            authorization = request.get_header("Authorization")
            if len([c for c in calls if "delivery-link" in c]) == 1:
                raise urllib.error.HTTPError(url, 401, "unauthorized", {}, io.BytesIO(b"{}"))
            return FakeResponse({"offer_url": "https://api.oms.test/v1/shift-offers/token"})

        try:
            with mock.patch.object(channel_worker.urllib.request, "urlopen", side_effect=fake_urlopen):
                self.assertEqual(get_service_token(), "token-1")
                self.assertEqual(get_service_token(), "token-1")
                self.assertEqual(
                    len([c for c in calls if c.endswith("/auth/service-token")]), 1
                )
                client = Oms5DeliveryLinkClient()
                url = client.fetch_delivery_link(str(uuid4()))
                self.assertEqual(url, "https://api.oms.test/v1/shift-offers/token")
                token_calls = [c for c in calls if c.endswith("/auth/service-token")]
                self.assertEqual(len(token_calls), 2)
        finally:
            settings.service_client_secret = old_secret
            reset_service_token_cache()


class FakeLinkClient:
    def __init__(self, result=None, error=None):
        self.result = result or "https://api.oms.test/v1/shift-offers/raw-token"
        self.error = error
        self.calls: list[str] = []

    def fetch_delivery_link(self, offer_id: str) -> str:
        self.calls.append(offer_id)
        if self.error is not None:
            raise self.error
        return self.result


class FakeAdapter:
    def __init__(self, results=None):
        self.results = list(results or [])
        self.calls: list[tuple[dict, RenderedMessage]] = []

    def send(self, binding, message):
        self.calls.append((binding, message))
        if not self.results:
            return DeliveryResult("provider-1", "sent")
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


class RecordingPublisher:
    def __init__(self):
        self.calls: list[dict] = []

    def __call__(self, channel_code, command, **kwargs):
        self.calls.append({"channel_code": channel_code, "command": command, **kwargs})


class ChannelWorkerIntegrationTest(unittest.TestCase):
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
        with self.storage.connection() as connection:
            insert_binding(connection, self.person_id, "email")
            insert_binding(connection, self.person_id, "telegram")

    def tearDown(self):
        cleanup_person(self.person_id, offer_ids=self.offer_ids)

    def _seed(self, channels, *, expires_at=None):
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=channels,
                expires_at=expires_at,
            )
        self.offer_ids.append(seeded["offer_id"])
        return seeded

    def _set_channel_order(self, notification_id, order):
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE offer_notifications
                SET payload = jsonb_set(payload, '{channel_order}', %s::jsonb, true)
                WHERE id = %s
                """,
                (json.dumps(order), notification_id),
            )

    def _worker(self, *, adapter=None, link_client=None, publisher=None, channel="email"):
        return ChannelWorker(
            channel,
            storage=self.storage,
            adapter=adapter or FakeAdapter(),
            link_client=link_client or FakeLinkClient(),
            publisher=publisher or RecordingPublisher(),
            worker_id="worker-1",
            clock=lambda: 0.0,
        )

    def _attempt_row(self, attempt_id):
        with self.storage.connection() as connection:
            return connection.execute(
                "SELECT * FROM notification_attempts WHERE id = %s",
                (attempt_id,),
            ).fetchone()

    def _notification_row(self, notification_id):
        with self.storage.connection() as connection:
            return connection.execute(
                "SELECT * FROM offer_notifications WHERE id = %s",
                (notification_id,),
            ).fetchone()

    def test_email_worker_fetches_url_leases_sends_and_marks_delivered(self):
        now = utcnow()
        seeded = self._seed(["email"], expires_at=now + timedelta(hours=1))
        attempt = seeded["attempts"][0]
        adapter = FakeAdapter([DeliveryResult("smtp-1", "sent")])
        link_client = FakeLinkClient("https://api.oms.test/v1/shift-offers/secret-raw")
        publisher = RecordingPublisher()
        worker = self._worker(adapter=adapter, link_client=link_client, publisher=publisher)
        outcome = worker.process_command(
            {
                "attempt_id": str(attempt["id"]),
                "notification_id": str(seeded["notification_id"]),
                "channel_code": "email",
            },
            now=now,
        )
        self.assertEqual(outcome, "sent")
        self.assertEqual(len(link_client.calls), 1)
        self.assertEqual(len(adapter.calls), 1)
        binding, message = adapter.calls[0]
        self.assertIn(f"/v1/offer-links/{attempt['token']}", message.text)
        self.assertIn("не резервирует смену", message.text)
        self.assertNotIn("secret-raw", message.text)
        attempt_row = self._attempt_row(attempt["id"])
        self.assertEqual(attempt_row["status"], "sent")
        self.assertEqual(attempt_row["send_count"], 1)
        self.assertEqual(attempt_row["provider_message_id"], "smtp-1")
        self.assertIsNotNone(attempt_row["sent_at"])
        self.assertIsNone(attempt_row["lease_owner"])
        notification = self._notification_row(seeded["notification_id"])
        self.assertEqual(notification["status"], "delivered")
        self.assertIsNotNone(notification["first_delivered_at"])
        self.assertIsNotNone(notification["offer_url_encrypted"])
        self.assertNotIn("secret-raw", notification["offer_url_encrypted"])
        self.assertEqual(
            decrypt_offer_url(notification["offer_url_encrypted"]),
            "https://api.oms.test/v1/shift-offers/secret-raw",
        )
        with self.storage.connection() as connection:
            stats = connection.execute(
                "SELECT calculated_at FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
                (self.person_id,),
            ).fetchone()
        self.assertIsNotNone(stats)
        self.assertIsNone(stats["calculated_at"])
        self.assertEqual(publisher.calls, [])

    def test_cached_offer_url_is_reused_for_second_attempt(self):
        now = utcnow()
        seeded = self._seed(["email", "telegram"])
        link_client = FakeLinkClient()
        adapter = FakeAdapter([DeliveryResult("p1", "sent"), DeliveryResult("p2", "sent")])
        publisher = RecordingPublisher()
        email_attempt = next(a for a in seeded["attempts"] if a["channel_code"] == "email")
        telegram_attempt = next(a for a in seeded["attempts"] if a["channel_code"] == "telegram")
        self._worker(adapter=adapter, link_client=link_client, publisher=publisher, channel="email").process_command(
            {"attempt_id": str(email_attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self._worker(adapter=adapter, link_client=link_client, publisher=publisher, channel="telegram").process_command(
            {"attempt_id": str(telegram_attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self.assertEqual(len(link_client.calls), 1)
        self.assertEqual(len(adapter.calls), 2)

    def test_oms5_unavailable_keeps_attempt_queued_and_retries_command(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        link_client = FakeLinkClient(error=Oms5Unavailable("down"))
        publisher = RecordingPublisher()
        adapter = FakeAdapter()
        worker = self._worker(adapter=adapter, link_client=link_client, publisher=publisher)
        outcome = worker.process_command(
            {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self.assertEqual(outcome, "retry_oms5")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["send_count"], 0)
        self.assertEqual(len(adapter.calls), 0)
        self.assertEqual(len(publisher.calls), 1)
        self.assertGreaterEqual(publisher.calls[0]["delay_ms"], settings.notification_provider_retry_delay_ms)

    def test_oms5_not_active_cancels_notification_and_attempts(self):
        now = utcnow()
        seeded = self._seed(["email", "telegram"])
        attempt = seeded["attempts"][0]
        link_client = FakeLinkClient(error=OfferNotActive("gone"))
        publisher = RecordingPublisher()
        adapter = FakeAdapter()
        worker = self._worker(adapter=adapter, link_client=link_client, publisher=publisher)
        outcome = worker.process_command(
            {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self.assertEqual(outcome, "offer_not_active")
        notification = self._notification_row(seeded["notification_id"])
        self.assertEqual(notification["status"], "cancelled")
        self.assertEqual(notification["error_code"], "offer_not_active")
        with self.storage.connection() as connection:
            rows = connection.execute(
                "SELECT status, error_code, send_count FROM notification_attempts WHERE notification_id = %s",
                (seeded["notification_id"],),
            ).fetchall()
        self.assertTrue(all(row["status"] == "cancelled" and row["error_code"] == "offer_not_active" for row in rows))
        self.assertTrue(all(row["send_count"] == 0 for row in rows))
        self.assertEqual(publisher.calls, [])

    def test_429_retry_uses_provider_delay_then_exhausts_to_fallback(self):
        now = utcnow()
        seeded = self._seed(["telegram"], expires_at=now + timedelta(hours=1))
        self._set_channel_order(seeded["notification_id"], ["telegram", "email"])
        attempt = seeded["attempts"][0]
        adapter = FakeAdapter(
            [
                DeliveryResult(None, "retryable_error", "telegram_rate_limited", 120),
                DeliveryResult(None, "retryable_error", "telegram_rate_limited", 5),
            ]
        )
        publisher = RecordingPublisher()
        worker = self._worker(
            adapter=adapter,
            link_client=FakeLinkClient(),
            publisher=publisher,
            channel="telegram",
        )
        command = {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])}
        self.assertEqual(worker.process_command(command, now=now), "retry_scheduled")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["send_count"], 1)
        self.assertIsNone(row["lease_owner"])
        self.assertEqual(row["error_code"], "telegram_rate_limited")
        self.assertEqual(len(publisher.calls), 1)
        self.assertEqual(publisher.calls[0]["delay_ms"], 120000)

        self.assertEqual(worker.process_command(command, now=now), "failed")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["send_count"], 2)
        self.assertEqual(len(adapter.calls), 2)
        # Fallback command for the next channel after exhausting retries.
        self.assertEqual(publisher.calls[-1]["channel_code"], "email")
        with self.storage.connection() as connection:
            fallback = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s AND channel_code = 'email'",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertIsNotNone(fallback)
        self.assertEqual(fallback["status"], "queued")

    def test_retry_past_expires_at_expires_notification(self):
        now = utcnow()
        seeded = self._seed(["email"], expires_at=now + timedelta(seconds=20))
        attempt = seeded["attempts"][0]
        adapter = FakeAdapter([DeliveryResult(None, "retryable_error", "smtp_retryable_error")])
        publisher = RecordingPublisher()
        worker = self._worker(adapter=adapter, link_client=FakeLinkClient(), publisher=publisher)
        outcome = worker.process_command(
            {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self.assertEqual(outcome, "expired")
        notification = self._notification_row(seeded["notification_id"])
        self.assertEqual(notification["status"], "expired")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["error_code"], "offer_expired")
        self.assertEqual(publisher.calls, [])

    def test_send_count_two_expired_lease_fails_ambiguous_and_runs_fallback(self):
        now = utcnow()
        seeded = self._seed(["telegram"])
        self._set_channel_order(seeded["notification_id"], ["telegram", "email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 2, lease_owner = 'dead-worker',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now - timedelta(seconds=1), attempt["id"]),
            )
        adapter = FakeAdapter()
        publisher = RecordingPublisher()
        worker = self._worker(
            adapter=adapter,
            link_client=FakeLinkClient(),
            publisher=publisher,
            channel="telegram",
        )
        outcome = worker.process_command(
            {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self.assertEqual(outcome, "fallback")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["error_code"], "send_ambiguous")
        self.assertEqual(len(adapter.calls), 0)
        self.assertEqual(publisher.calls[-1]["channel_code"], "email")

    def test_403_blocks_binding_and_runs_fallback(self):
        now = utcnow()
        seeded = self._seed(["telegram"])
        self._set_channel_order(seeded["notification_id"], ["telegram", "email"])
        attempt = seeded["attempts"][0]
        adapter = FakeAdapter([DeliveryResult(None, "permanent_error", "bot_blocked")])
        publisher = RecordingPublisher()
        worker = self._worker(
            adapter=adapter,
            link_client=FakeLinkClient(),
            publisher=publisher,
            channel="telegram",
        )
        outcome = worker.process_command(
            {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])},
            now=now,
        )
        self.assertEqual(outcome, "failed")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["error_code"], "bot_blocked")
        with self.storage.connection() as connection:
            binding = connection.execute(
                "SELECT status FROM person_channel_bindings WHERE id = %s",
                (attempt["binding_id"],),
            ).fetchone()
        self.assertEqual(binding["status"], "blocked")
        self.assertEqual(publisher.calls[-1]["channel_code"], "email")

    def test_active_lease_and_terminal_states_ack_without_sending(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 1, lease_owner = 'other',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now + timedelta(seconds=30), attempt["id"]),
            )
        adapter = FakeAdapter()
        link_client = FakeLinkClient()
        worker = self._worker(adapter=adapter, link_client=link_client)
        command = {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])}
        self.assertEqual(worker.process_command(command, now=now), "active_lease")
        self.assertEqual(adapter.calls, [])

        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE notification_attempts SET status = 'sent', lease_owner = NULL WHERE id = %s",
                (attempt["id"],),
            )
            connection.execute(
                "UPDATE offer_notifications SET status = 'cancelled' WHERE id = %s",
                (seeded["notification_id"],),
            )
        self.assertEqual(worker.process_command(command, now=now), "terminal_notification")
        self.assertEqual(adapter.calls, [])

    def test_missing_template_fails_notification_and_registers_problem(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE offer_notifications SET template_code = 'missing.template' WHERE id = %s",
                (seeded["notification_id"],),
            )
        adapter = FakeAdapter()
        worker = self._worker(adapter=adapter, link_client=FakeLinkClient())
        with mock.patch(
            "app.channel_worker.register_problem_event", return_value={}
        ) as register:
            outcome = worker.process_command(
                {"attempt_id": str(attempt["id"]), "notification_id": str(seeded["notification_id"])},
                now=now,
            )
        self.assertEqual(outcome, "template_missing")
        self.assertEqual(adapter.calls, [])
        self.assertEqual(register.call_count, 1)
        notification = self._notification_row(seeded["notification_id"])
        self.assertEqual(notification["status"], "failed")
        self.assertEqual(notification["error_code"], "template_not_found")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["send_count"], 0)

    def test_provider_success_after_cancellation_keeps_notification_cancelled(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE offer_notifications SET status = 'cancelled' WHERE id = %s",
                (seeded["notification_id"],),
            )
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 1, lease_owner = 'worker-1',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now + timedelta(seconds=30), attempt["id"]),
            )
        outcome = self.storage.record_attempt_sent(
            attempt_id=attempt["id"],
            lease_owner="worker-1",
            provider_message_id="provider-9",
            now=now,
        )
        self.assertEqual(outcome, "sent")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["provider_message_id"], "provider-9")
        notification = self._notification_row(seeded["notification_id"])
        self.assertEqual(notification["status"], "cancelled")

    def test_provider_success_after_expired_lease_persists_sent_fact(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 1, lease_owner = 'worker-other',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now - timedelta(seconds=1), attempt["id"]),
            )
        outcome = self.storage.record_attempt_sent(
            attempt_id=attempt["id"],
            lease_owner="worker-1",
            provider_message_id="provider-after-lease",
            now=now,
        )
        self.assertEqual(outcome, "sent")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["provider_message_id"], "provider-after-lease")
        self.assertIsNotNone(row["sent_at"])
        self.assertIsNone(row["lease_owner"])
        notification = self._notification_row(seeded["notification_id"])
        self.assertEqual(notification["status"], "delivered")

    def test_provider_success_with_active_foreign_lease_is_ignored(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 1, lease_owner = 'worker-other',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now + timedelta(seconds=30), attempt["id"]),
            )
        outcome = self.storage.record_attempt_sent(
            attempt_id=attempt["id"],
            lease_owner="worker-1",
            provider_message_id="provider-ignored",
            now=now,
        )
        self.assertEqual(outcome, "lease_lost")
        row = self._attempt_row(attempt["id"])
        self.assertEqual(row["status"], "sending")
        self.assertIsNone(row["provider_message_id"])
        self.assertEqual(row["lease_owner"], "worker-other")


class ReconcilerIntegrationTest(unittest.TestCase):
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
        with self.storage.connection() as connection:
            insert_binding(connection, self.person_id, "email")
            insert_binding(connection, self.person_id, "telegram")

    def tearDown(self):
        cleanup_person(self.person_id, offer_ids=self.offer_ids)

    def _seed(self, channels, *, expires_at=None):
        with self.storage.connection() as connection:
            seeded = seed_offer_notification(
                connection,
                person_id=self.person_id,
                channels=channels,
                expires_at=expires_at,
            )
        self.offer_ids.append(seeded["offer_id"])
        return seeded

    def test_reconciler_requeues_stale_queued_and_expired_leases(self):
        now = utcnow()
        seeded = self._seed(["email"])
        attempt = seeded["attempts"][0]
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE notification_attempts SET queued_at = %s WHERE id = %s",
                (now - timedelta(seconds=61), attempt["id"]),
            )
        publisher = RecordingPublisher()
        reconciler = OfferDeliveryReconciler(storage=self.storage, publisher=publisher)
        result = reconciler.reconcile_once(now=now)
        self.assertGreaterEqual(result["requeued_attempts"], 1)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT status, send_count, lease_owner FROM notification_attempts WHERE id = %s",
                (attempt["id"],),
            ).fetchone()
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["send_count"], 0)
        self.assertIsNone(row["lease_owner"])
        self.assertTrue(any(call["command"].get("attempt_id") == str(attempt["id"]) for call in publisher.calls))

        publisher.calls.clear()
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 1, lease_owner = 'dead',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now - timedelta(seconds=1), attempt["id"]),
            )
        result = reconciler.reconcile_once(now=now)
        self.assertGreaterEqual(result["requeued_leasing_attempts"], 1)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT status, send_count, lease_owner, lease_expires_at FROM notification_attempts WHERE id = %s",
                (attempt["id"],),
            ).fetchone()
        self.assertEqual(row["status"], "queued")
        self.assertEqual(row["send_count"], 1)
        self.assertIsNone(row["lease_owner"])
        self.assertIsNone(row["lease_expires_at"])

    def test_reconciler_send_ambiguous_lease_runs_fallback(self):
        now = utcnow()
        seeded = self._seed(["telegram"])
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE offer_notifications
                SET payload = jsonb_set(payload, '{channel_order}', '["telegram","email"]'::jsonb, true)
                WHERE id = %s
                """,
                (seeded["notification_id"],),
            )
            connection.execute(
                """
                UPDATE notification_attempts
                SET status = 'sending', send_count = 2, lease_owner = 'dead',
                    lease_expires_at = %s
                WHERE id = %s
                """,
                (now - timedelta(seconds=1), seeded["attempts"][0]["id"]),
            )
        publisher = RecordingPublisher()
        reconciler = OfferDeliveryReconciler(storage=self.storage, publisher=publisher)
        result = reconciler.reconcile_once(now=now)
        self.assertGreaterEqual(result["ambiguous_failed"], 1)
        with self.storage.connection() as connection:
            attempt = connection.execute(
                "SELECT status, error_code FROM notification_attempts WHERE id = %s",
                (seeded["attempts"][0]["id"],),
            ).fetchone()
            fallback = connection.execute(
                "SELECT * FROM notification_attempts WHERE notification_id = %s AND channel_code = 'email'",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertEqual(attempt["status"], "failed")
        self.assertEqual(attempt["error_code"], "send_ambiguous")
        self.assertIsNotNone(fallback)
        self.assertEqual(fallback["status"], "queued")
        self.assertEqual(publisher.calls[-1]["channel_code"], "email")

    def test_url_retention_cleanup(self):
        now = utcnow()
        seeded = self._seed(["email"], expires_at=now - timedelta(days=8))
        with self.storage.connection() as connection:
            connection.execute(
                """
                UPDATE offer_notifications
                SET offer_url_encrypted = %s
                WHERE id = %s
                """,
                (encrypt_offer_url("https://api.oms.test/v1/shift-offers/old"), seeded["notification_id"]),
            )
        OfferDeliveryReconciler(storage=self.storage, publisher=RecordingPublisher()).reconcile_once(now=now)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT offer_url_encrypted FROM offer_notifications WHERE id = %s",
                (seeded["notification_id"],),
            ).fetchone()
        self.assertIsNone(row["offer_url_encrypted"])

        seeded2 = self._seed(["email"], expires_at=now - timedelta(days=1))
        with self.storage.connection() as connection:
            connection.execute(
                "UPDATE offer_notifications SET offer_url_encrypted = %s WHERE id = %s",
                (encrypt_offer_url("https://api.oms.test/v1/shift-offers/fresh"), seeded2["notification_id"]),
            )
        OfferDeliveryReconciler(storage=self.storage, publisher=RecordingPublisher()).reconcile_once(now=now)
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT offer_url_encrypted FROM offer_notifications WHERE id = %s",
                (seeded2["notification_id"],),
            ).fetchone()
        self.assertIsNotNone(row["offer_url_encrypted"])


if __name__ == "__main__":
    unittest.main()
