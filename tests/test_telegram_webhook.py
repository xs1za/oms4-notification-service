import asyncio
import json
import os
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock
from uuid import uuid4

os.environ.setdefault("DATABASE_URL", "postgresql://oms4:oms4@localhost:5432/oms4")
os.environ.setdefault(
    "NOTIFICATION_ENCRYPTION_KEY",
    "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
)

from starlette.requests import Request  # noqa: E402

from app import telegram_webhook  # noqa: E402
from app.channel_storage import (  # noqa: E402
    AddressAlreadyBound,
    ChannelStorage,
    LinkExpired,
    LinkNotReady,
    LinkNotFound,
    TelegramAlreadyLinked,
    WebhookStoreUnavailable,
    decrypt_value,
    encrypt_value,
    sha256_hex,
)
from app.notification_channels import send_telegram_message  # noqa: E402
from app.settings import settings  # noqa: E402


def _request(method: str, body: bytes = b"", headers: dict[str, str] | None = None) -> Request:
    raw_headers = [
        (key.lower().encode("latin-1"), value.encode("latin-1"))
        for key, value in (headers or {}).items()
    ]
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    scope = {
        "type": "http",
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": "/webhooks/telegram",
        "raw_path": b"/webhooks/telegram",
        "query_string": b"",
        "headers": raw_headers,
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }
    return Request(scope, receive)


def _call_endpoint(method: str, body: bytes = b"", headers: dict[str, str] | None = None):
    response = asyncio.run(telegram_webhook.telegram_webhook_endpoint(_request(method, body, headers)))
    return response.status_code, json.loads(response.body.decode("utf-8"))


class _TelegramMockHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        self.server.recorded.append((self.path, json.loads(body.decode("utf-8"))))
        status, payload = self.server.responder()
        data = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, _format, *_args):
        return


TEST_ENCRYPTION_KEY = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="


class TelegramParsingAndClientTest(unittest.TestCase):
    def setUp(self):
        self.old_encryption_key = settings.notification_encryption_key
        settings.notification_encryption_key = TEST_ENCRYPTION_KEY

    def tearDown(self):
        settings.notification_encryption_key = self.old_encryption_key

    def test_parse_start_update_sanitizes_payload_and_stores_only_hashes_and_ciphertext(self):
        parsed = telegram_webhook.parse_webhook_update(
            {
                "update_id": 9001,
                "message": {
                    "message_id": 5,
                    "text": "/start super-secret-token",
                    "chat": {"id": -1001234567890},
                },
            }
        )
        self.assertEqual(parsed.update_id, 9001)
        self.assertEqual(parsed.link_token_hash, sha256_hex("super-secret-token"))
        self.assertEqual(parsed.chat_id_hash, sha256_hex("-1001234567890"))
        self.assertNotIn("super-secret-token", json.dumps(parsed.payload))
        self.assertNotIn("-1001234567890", json.dumps(parsed.payload))
        self.assertNotIn("text", json.dumps(parsed.payload))
        self.assertNotIn("super-secret-token", parsed.chat_id_encrypted)
        self.assertEqual(decrypt_value(parsed.chat_id_encrypted), "-1001234567890")

    def test_parse_rejects_missing_or_non_integer_update_id(self):
        for payload in ({}, {"update_id": "1"}, {"update_id": True}, {"update_id": None}):
            with self.subTest(payload=payload), self.assertRaises(telegram_webhook.InvalidWebhookUpdate):
                telegram_webhook.parse_webhook_update(payload)

    def test_parse_non_start_update_has_no_token_or_chat(self):
        parsed = telegram_webhook.parse_webhook_update(
            {"update_id": 7, "message": {"text": "hello", "chat": {"id": 42}}}
        )
        self.assertIsNone(parsed.link_token_hash)
        self.assertIsNone(parsed.chat_id)
        self.assertIsNone(parsed.chat_id_encrypted)
        self.assertEqual(parsed.payload["command"], "other")

    def test_send_message_handles_success_rate_limit_and_blocked(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _TelegramMockHandler)
        server.recorded = []
        server.responder = lambda: (200, {"ok": True, "result": {"message_id": 1}})
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        old_base = settings.telegram_api_base_url
        old_token = settings.telegram_bot_token
        settings.telegram_api_base_url = f"http://127.0.0.1:{server.server_address[1]}"
        settings.telegram_bot_token = "token-value"
        try:
            result = send_telegram_message("123", "hello")
            self.assertEqual(result.status, "sent")
            self.assertEqual(server.recorded[-1][1]["chat_id"], "123")

            server.responder = lambda: (429, {"ok": False, "parameters": {"retry_after": 12}})
            result = send_telegram_message("123", "hello")
            self.assertEqual(result.status, "retryable")
            self.assertEqual(result.retry_after, 12)

            server.responder = lambda: (403, {"ok": False, "description": "Forbidden"})
            result = send_telegram_message("123", "hello")
            self.assertEqual(result.status, "blocked")
        finally:
            settings.telegram_api_base_url = old_base
            settings.telegram_bot_token = old_token
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


class WebhookEndpointUnitTest(unittest.TestCase):
    def setUp(self):
        settings.telegram_webhook_secret = "webhook-secret"

    def test_method_and_secret_and_invalid_update_errors(self):
        status, payload = _call_endpoint("GET")
        self.assertEqual(status, 405)
        self.assertEqual(payload["detail"]["code"], "method_not_allowed")

        body = json.dumps({"update_id": 1}).encode()
        status, payload = _call_endpoint("POST", body, {"X-Telegram-Bot-Api-Secret-Token": "wrong"})
        self.assertEqual(status, 401)
        self.assertEqual(payload["detail"]["code"], "invalid_webhook_secret")

        status, payload = _call_endpoint(
            "POST",
            b"not-json",
            {"X-Telegram-Bot-Api-Secret-Token": "webhook-secret"},
        )
        self.assertEqual(status, 400)
        self.assertEqual(payload["detail"]["code"], "invalid_update")

    def test_store_errors_return_500(self):
        body = json.dumps({"update_id": 2}).encode()
        with mock.patch.object(
            telegram_webhook.channel_storage,
            "store_webhook_update",
            side_effect=WebhookStoreUnavailable(),
        ):
            status, payload = _call_endpoint(
                "POST",
                body,
                {"X-Telegram-Bot-Api-Secret-Token": "webhook-secret"},
            )
        self.assertEqual(status, 500)
        self.assertEqual(payload["detail"]["code"], "webhook_store_unavailable")


class WebhookPostgresIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.storage = ChannelStorage()
        settings.notification_encryption_key = TEST_ENCRYPTION_KEY
        try:
            cls.storage.migrate()
        except Exception as exc:  # noqa: BLE001
            raise unittest.SkipTest(f"PostgreSQL is unavailable: {exc}") from exc
        from app.notification_storage import NotificationStorage
        from app.problem_event_store import ProblemEventStore

        NotificationStorage().migrate()
        ProblemEventStore().migrate()
        cls.storage.migrate()
        cls.problem_events = ProblemEventStore()

    def setUp(self):
        settings.telegram_bot_username = "oms_offer_bot"
        settings.telegram_bot_token = "test-bot-token"
        settings.telegram_webhook_secret = "webhook-secret"
        settings.telegram_link_rate_limit_per_minute = 100
        settings.telegram_webhook_max_attempts = 5
        settings.telegram_webhook_retry_delay_seconds = 1
        settings.telegram_webhook_lease_seconds = 60
        self.person_id = 810_000_000 + int(uuid4().hex[:8], 16)
        self.other_person_id = self.person_id + 1
        self.update_ids: list[int] = []
        self._cleanup()

    def tearDown(self):
        self._cleanup()

    def _cleanup(self):
        with self.storage.connection() as connection:
            if self.update_ids:
                connection.execute(
                    "DELETE FROM telegram_webhook_updates WHERE update_id = ANY(%s)",
                    (self.update_ids,),
                )
            connection.execute(
                "DELETE FROM problem_events WHERE event_id = ANY(%s)",
                ([f"telegram-webhook-update-{update_id}" for update_id in self.update_ids],),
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
                "DELETE FROM person_channel_bindings WHERE person_id IN (%s, %s)",
                (self.person_id, self.other_person_id),
            )

    def _link(self, person_id: int, now: datetime) -> tuple[str, str]:
        created = self.storage.create_telegram_link(person_id, now=now)
        return created["link_id"], created["deep_link"].split("start=")[1]

    def _store_start_update(self, update_id: int, token: str, chat_id: int, now: datetime):
        parsed = telegram_webhook.parse_webhook_update(
            {
                "update_id": update_id,
                "message": {"text": f"/start {token}", "chat": {"id": chat_id}},
            }
        )
        self.update_ids.append(update_id)
        self.storage.store_webhook_update(
            update_id=parsed.update_id,
            payload=parsed.payload,
            link_token_hash=parsed.link_token_hash,
            chat_id_encrypted=parsed.chat_id_encrypted,
            chat_id_hash=parsed.chat_id_hash,
            now=now,
        )

    def test_http_endpoint_commits_before_200_and_deduplicates_update_id(self):
        body = json.dumps(
            {
                "update_id": 700001,
                "message": {"text": "/start unknown-token", "chat": {"id": 555}},
            }
        ).encode()
        self.update_ids.append(700001)
        headers = {"X-Telegram-Bot-Api-Secret-Token": "webhook-secret"}
        status, payload = _call_endpoint("POST", body, headers)
        self.assertEqual(status, 200)
        self.assertEqual(payload, {"ok": True})
        with self.storage.connection() as connection:
            row = connection.execute(
                "SELECT * FROM telegram_webhook_updates WHERE update_id = %s", (700001,)
            ).fetchone()
        self.assertIsNotNone(row)
        self.assertEqual(row["status"], "received")
        self.assertNotIn("unknown-token", json.dumps(row["payload"]))
        self.assertNotIn("555", json.dumps(row["payload"]))

        status, payload = _call_endpoint("POST", body, headers)
        self.assertEqual(status, 200)
        with self.storage.connection() as connection:
            count = connection.execute(
                "SELECT count(*) AS c FROM telegram_webhook_updates WHERE update_id = %s",
                (700001,),
            ).fetchone()["c"]
        self.assertEqual(count, 1)

    def test_start_creates_pending_binding_and_confirm_activates_it(self):
        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        link_id, token = self._link(self.person_id, now)
        chat_id = -1001234567890
        self._store_start_update(800001, token, chat_id, now)

        sent = []

        def fake_send(chat, text):
            sent.append((chat, text))
            return mock.Mock(status="sent", retry_after=None, error_code=None)

        rows = self.storage.claim_webhook_updates("worker-1", now=now)
        self.assertEqual([int(row["update_id"]) for row in rows], [800001])
        outcome = telegram_webhook.process_claimed_update(
            800001, "worker-1", now=now, send_fn=fake_send
        )
        self.assertEqual(outcome, "processed")
        self.assertEqual(sent, [(str(chat_id), telegram_webhook.START_SUCCESS_TEXT)])

        with self.storage.connection() as connection:
            binding = connection.execute(
                "SELECT * FROM person_channel_bindings WHERE person_id = %s AND channel_code = 'telegram'",
                (self.person_id,),
            ).fetchone()
            token_row = connection.execute(
                "SELECT * FROM telegram_link_tokens WHERE id = %s", (link_id,)
            ).fetchone()
            update_row = connection.execute(
                "SELECT * FROM telegram_webhook_updates WHERE update_id = 800001"
            ).fetchone()
        self.assertEqual(binding["status"], "pending")
        self.assertIsNone(binding["external_id"])
        self.assertEqual(decrypt_value(binding["address_encrypted"]), str(chat_id))
        self.assertEqual(binding["address_hash"], sha256_hex(str(chat_id)))
        self.assertEqual(token_row["status"], "chat_received")
        self.assertEqual(token_row["binding_id"], binding["id"])
        self.assertIsNone(token_row["chat_id_encrypted"])
        self.assertIsNone(token_row["chat_id_hash"])
        self.assertEqual(update_row["status"], "processed")
        self.assertIsNone(update_row["link_token_hash"])
        self.assertIsNone(update_row["chat_id_encrypted"])
        self.assertIsNone(update_row["chat_id_hash"])

        confirmed = self.storage.confirm_telegram_link(self.person_id, link_id, now=now)
        self.assertEqual(confirmed, {"channel_code": "telegram", "status": "active", "is_preferred": False})
        again = self.storage.confirm_telegram_link(self.person_id, link_id, now=now)
        self.assertEqual(again["status"], "active")
        with self.storage.connection() as connection:
            binding = connection.execute(
                "SELECT * FROM person_channel_bindings WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
            token_row = connection.execute(
                "SELECT * FROM telegram_link_tokens WHERE id = %s", (link_id,)
            ).fetchone()
        self.assertEqual(binding["status"], "active")
        self.assertIsNotNone(binding["verified_at"])
        self.assertIsNone(binding["external_id"])
        self.assertEqual(token_row["status"], "confirmed")
        self.assertIsNotNone(token_row["used_at"])
        self.assertIsNotNone(token_row["confirmed_at"])

    def test_confirm_validation_errors(self):
        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        link_id, _ = self._link(self.person_id, now)
        with self.assertRaises(LinkNotReady):
            self.storage.confirm_telegram_link(self.person_id, link_id, now=now)
        expired_link, _ = self._link(self.person_id, now - timedelta(seconds=1000))
        with self.assertRaises(LinkExpired):
            self.storage.confirm_telegram_link(self.person_id, expired_link, now=now)
        with self.assertRaises(LinkNotFound):
            self.storage.confirm_telegram_link(self.other_person_id, link_id, now=now)

    def test_race_two_start_updates_with_same_chat_yields_one_pending_one_rejected(self):
        now = datetime(2026, 12, 16, 12, 30, tzinfo=timezone.utc)
        _, token_one = self._link(self.person_id, now)
        _, token_two = self._link(self.other_person_id, now)
        chat_id = -1009999888877
        self._store_start_update(810001, token_one, chat_id, now)
        self._store_start_update(810002, token_two, chat_id, now)
        rows_one = self.storage.claim_webhook_updates("worker-a", now=now, batch_size=1)
        rows_two = self.storage.claim_webhook_updates("worker-b", now=now, batch_size=1)
        task_one = (int(rows_one[0]["update_id"]), "worker-a")
        task_two = (int(rows_two[0]["update_id"]), "worker-b")
        barrier = threading.Barrier(2)
        outcomes = {}

        def send_ok(_chat, _text):
            return mock.Mock(status="sent", retry_after=None, error_code=None)

        def run(update_id, worker):
            barrier.wait(timeout=5)
            outcomes[update_id] = telegram_webhook.process_claimed_update(
                update_id, worker, now=now, send_fn=send_ok
            )

        threads = [
            threading.Thread(target=run, args=task_one),
            threading.Thread(target=run, args=task_two),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)
        self.assertEqual(set(outcomes.values()), {"processed"})
        chat_hash = sha256_hex(str(chat_id))
        with self.storage.connection() as connection:
            bindings = connection.execute(
                "SELECT * FROM person_channel_bindings WHERE channel_code = 'telegram' AND address_hash = %s",
                (chat_hash,),
            ).fetchall()
            tokens = connection.execute(
                "SELECT * FROM telegram_link_tokens WHERE person_id IN (%s, %s)",
                (self.person_id, self.other_person_id),
            ).fetchall()
        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0]["status"], "pending")
        token_statuses = sorted(row["status"] for row in tokens)
        self.assertEqual(token_statuses, ["chat_received", "rejected"])

    def test_expired_lease_is_reclaimed_and_processed(self):
        now = datetime(2026, 12, 16, 13, 0, tzinfo=timezone.utc)
        _, token = self._link(self.person_id, now)
        self._store_start_update(820001, token, -1001111222233, now)
        first = self.storage.claim_webhook_updates("crashed-worker", now=now)
        self.assertEqual(len(first), 1)
        self.assertEqual(first[0]["status"], "processing")
        lease = settings.telegram_webhook_lease_seconds
        reclaimed = self.storage.claim_webhook_updates(
            "next-worker", now=now + timedelta(seconds=lease + 1)
        )
        self.assertEqual(len(reclaimed), 1)
        self.assertEqual(reclaimed[0]["attempts"], 2)
        self.assertEqual(reclaimed[0]["lease_owner"], "next-worker")
        outcome = telegram_webhook.process_claimed_update(
            820001,
            "next-worker",
            now=now + timedelta(seconds=lease + 1),
            send_fn=lambda _chat, _text: mock.Mock(status="sent", retry_after=None, error_code=None),
        )
        self.assertEqual(outcome, "processed")
        row = self.storage.get_webhook_update(820001)
        self.assertEqual(row["status"], "processed")

    def test_non_start_update_processed_without_binding(self):
        now = datetime(2026, 12, 16, 14, 0, tzinfo=timezone.utc)
        parsed = telegram_webhook.parse_webhook_update(
            {"update_id": 830001, "message": {"text": "hello", "chat": {"id": 777}}}
        )
        self.update_ids.append(830001)
        self.storage.store_webhook_update(
            update_id=830001,
            payload=parsed.payload,
            link_token_hash=parsed.link_token_hash,
            chat_id_encrypted=parsed.chat_id_encrypted,
            chat_id_hash=parsed.chat_id_hash,
            now=now,
        )
        stats = telegram_webhook.run_webhook_worker_once("worker-1", now=now)
        self.assertEqual(stats["processed"], 1)
        self.assertEqual(self.storage.get_webhook_update(830001)["status"], "processed")
        with self.storage.connection() as connection:
            bindings = connection.execute(
                "SELECT count(*) AS c FROM person_channel_bindings WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()["c"]
        self.assertEqual(bindings, 0)

    def test_retry_limit_marks_failed_and_creates_problem_event(self):
        now = datetime(2026, 12, 16, 15, 0, tzinfo=timezone.utc)
        _, token = self._link(self.person_id, now)
        self._store_start_update(840001, token, -1004444555566, now)

        def always_retryable(_chat, _text):
            return mock.Mock(status="retryable", retry_after=None, error_code="telegram_unreachable")

        for attempt in range(settings.telegram_webhook_max_attempts):
            current = now + timedelta(seconds=3 * attempt)
            stats = telegram_webhook.run_webhook_worker_once(
                "worker-1", now=current, send_fn=always_retryable
            )
            self.assertEqual(stats["claimed"], 1)
        row = self.storage.get_webhook_update(840001)
        self.assertEqual(row["status"], "failed")
        self.assertEqual(row["attempts"], settings.telegram_webhook_max_attempts)
        self.assertIsNone(row["link_token_hash"])
        self.assertIsNone(row["chat_id_encrypted"])
        self.assertIsNone(row["processing_started_at"])
        with self.storage.connection() as connection:
            problem = connection.execute(
                "SELECT * FROM problem_events WHERE event_id = %s",
                ("telegram-webhook-update-840001",),
            ).fetchone()
            bindings = connection.execute(
                "SELECT status, address_encrypted, address_hash FROM person_channel_bindings "
                "WHERE person_id = %s",
                (self.person_id,),
            ).fetchall()
            tokens = connection.execute(
                "SELECT status FROM telegram_link_tokens WHERE person_id = %s",
                (self.person_id,),
            ).fetchall()
        self.assertIsNotNone(problem)
        self.assertTrue(all(binding["status"] == "disabled" for binding in bindings))
        self.assertTrue(all(binding["address_encrypted"] is None for binding in bindings))
        self.assertTrue(all(binding["address_hash"] is None for binding in bindings))
        self.assertEqual([token["status"] for token in tokens], ["rejected"])

    def test_retryable_send_reuses_reserved_pending_binding_and_succeeds(self):
        now = datetime(2026, 12, 16, 15, 30, tzinfo=timezone.utc)
        _, token = self._link(self.person_id, now)
        chat_id = -1008888999900
        self._store_start_update(845001, token, chat_id, now)
        self.storage.claim_webhook_updates("worker-1", now=now)
        with self.assertRaises(telegram_webhook.RetryableTelegramError):
            telegram_webhook.process_claimed_update(
                845001,
                "worker-1",
                now=now,
                send_fn=lambda _chat, _text: mock.Mock(
                    status="retryable", retry_after=None, error_code="telegram_unreachable"
                ),
            )
        state = self.storage.fail_webhook_update(845001, error="retryable", now=now)
        self.assertEqual(state, "retrying")
        with self.storage.connection() as connection:
            bindings = connection.execute(
                "SELECT id, status FROM person_channel_bindings WHERE person_id = %s",
                (self.person_id,),
            ).fetchall()
            token_row = connection.execute(
                "SELECT status FROM telegram_link_tokens WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0]["status"], "pending")
        self.assertEqual(token_row["status"], "chat_received")

        later = now + timedelta(seconds=5)
        claimed = self.storage.claim_webhook_updates("worker-1", now=later)
        self.assertEqual([int(row["update_id"]) for row in claimed], [845001])
        sent = []
        outcome = telegram_webhook.process_claimed_update(
            845001,
            "worker-1",
            now=later,
            send_fn=lambda chat, text: (
                sent.append((chat, text))
                or mock.Mock(status="sent", retry_after=None, error_code=None)
            ),
        )
        self.assertEqual(outcome, "processed")
        self.assertEqual(sent[0][0], str(chat_id))
        with self.storage.connection() as connection:
            bindings = connection.execute(
                "SELECT id, status FROM person_channel_bindings WHERE person_id = %s",
                (self.person_id,),
            ).fetchall()
            token_row = connection.execute(
                "SELECT status, chat_id_encrypted, chat_id_hash FROM telegram_link_tokens WHERE person_id = %s",
                (self.person_id,),
            ).fetchone()
        self.assertEqual(len(bindings), 1)
        self.assertEqual(bindings[0]["status"], "pending")
        self.assertEqual(token_row["status"], "chat_received")
        self.assertIsNone(token_row["chat_id_encrypted"])
        self.assertIsNone(token_row["chat_id_hash"])
        self.assertEqual(self.storage.get_webhook_update(845001)["status"], "processed")

    def test_concurrent_confirm_returns_telegram_already_linked(self):
        now = datetime(2026, 12, 16, 16, 30, tzinfo=timezone.utc)
        links = []
        with self.storage.connection() as connection:
            for index in range(2):
                binding_id = uuid4()
                token_id = uuid4()
                chat_id = f"-10011110000{index}"
                chat_hash = sha256_hex(chat_id)
                connection.execute(
                    """
                    INSERT INTO person_channel_bindings (
                        id, person_id, channel_code, address_encrypted, address_hash,
                        external_id, status, created_at, updated_at
                    ) VALUES (%s, %s, 'telegram', %s, %s, NULL, 'pending', now(), now())
                    """,
                    (binding_id, self.person_id, encrypt_value(chat_id), chat_hash),
                )
                connection.execute(
                    """
                    INSERT INTO telegram_link_tokens (
                        id, person_id, token_hash, status, binding_id, expires_at, created_at
                    ) VALUES (%s, %s, %s, 'chat_received', %s, %s, %s)
                    """,
                    (
                        token_id,
                        self.person_id,
                        sha256_hex(f"token-{uuid4()}"),
                        binding_id,
                        now + timedelta(minutes=10),
                        now,
                    ),
                )
                links.append(str(token_id))
        barrier = threading.Barrier(2)
        results = []

        def confirm(link_id):
            barrier.wait(timeout=5)
            try:
                results.append(("ok", self.storage.confirm_telegram_link(self.person_id, link_id, now=now)))
            except Exception as exc:  # noqa: BLE001 - collected for assertion.
                results.append(("error", exc))

        threads = [threading.Thread(target=confirm, args=(link_id,)) for link_id in links]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15)
        ok = [item for kind, item in results if kind == "ok"]
        errors = [item for kind, item in results if kind == "error"]
        self.assertEqual(len(ok), 1)
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], TelegramAlreadyLinked)
        with self.storage.connection() as connection:
            rows = connection.execute(
                "SELECT status FROM person_channel_bindings WHERE person_id = %s "
                "AND channel_code = 'telegram' ORDER BY status",
                (self.person_id,),
            ).fetchall()
        self.assertEqual(sorted(row["status"] for row in rows), ["active", "pending"])

    def test_unique_address_index_blocks_second_person_binding(self):
        from psycopg.errors import UniqueViolation

        now = datetime(2026, 12, 16, 16, 0, tzinfo=timezone.utc)
        link_id, token = self._link(self.person_id, now)
        chat_id = -1007777888899
        self._store_start_update(850001, token, chat_id, now)
        telegram_webhook.run_webhook_worker_once(
            "worker-1",
            now=now,
            send_fn=lambda _chat, _text: mock.Mock(status="sent", retry_after=None, error_code=None),
        )
        chat_hash = sha256_hex(str(chat_id))
        with self.storage.connection() as connection:
            with self.assertRaises(UniqueViolation):
                with connection.transaction():
                    connection.execute(
                        """
                        INSERT INTO person_channel_bindings (
                            id, person_id, channel_code, address_encrypted, address_hash,
                            external_id, status, created_at, updated_at
                        ) VALUES (%s, %s, 'telegram', %s, %s, NULL, 'pending', now(), now())
                        """,
                        (uuid4(), self.other_person_id, "ciphertext", chat_hash),
                    )
        with self.assertRaises(LinkNotFound):
            self.storage.confirm_telegram_link(self.other_person_id, link_id, now=now)


if __name__ == "__main__":
    unittest.main()
