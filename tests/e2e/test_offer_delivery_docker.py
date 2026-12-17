from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import re
import shutil
import socket
import subprocess
import time
import urllib.request
import warnings
from datetime import datetime, timedelta, timezone
from email import message_from_string
from email.policy import default as email_default_policy
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from psycopg.rows import dict_row

COMPOSE_FILE = Path(__file__).with_name("docker-compose.yml")
ENCRYPTION_KEY = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
TRACKING_LINK_RE = re.compile(r"/v1/offer-links/([A-Za-z0-9_-]+)")

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        os.getenv("OMS4_E2E_DOCKER") != "1",
        reason="set OMS4_E2E_DOCKER=1 to run the OMS4 Docker E2E check",
    ),
]


def wait_until(fn, *, timeout: float = 60.0, interval: float = 0.5, description: str = "condition"):
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001
            last_error = exc
        time.sleep(interval)
    raise AssertionError(f"Timed out waiting for {description}: {last_error}")


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def utc_iso(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def encrypt_value(value: str) -> str:
    key = base64.urlsafe_b64decode(ENCRYPTION_KEY)
    nonce = os.urandom(12)
    ciphertext = AESGCM(key).encrypt(nonce, value.encode("utf-8"), None)
    return base64.urlsafe_b64encode(nonce + ciphertext).decode("ascii")


def decrypt_value(token: str) -> str:
    key = base64.urlsafe_b64decode(ENCRYPTION_KEY)
    raw = base64.urlsafe_b64decode(token.encode("ascii"))
    return AESGCM(key).decrypt(raw[:12], raw[12:], None).decode("utf-8")


class DockerOms4Stack:
    def __init__(self, project: str, env: dict[str, str], app_port: int, db_port: int, fake_port: int, mailhog_port: int):
        self.project = project
        self.env = env
        self.app_port = app_port
        self.db_port = db_port
        self.fake_port = fake_port
        self.mailhog_port = mailhog_port
        self.database_url = f"postgresql://oms4:oms4@127.0.0.1:{db_port}/oms4"
        self.fake_url = f"http://127.0.0.1:{fake_port}"
        self.app_url = f"http://127.0.0.1:{app_port}"

    def compose(self, *args: str, stdin: str | None = None, timeout: int = 180) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["docker", "compose", "-p", self.project, "-f", str(COMPOSE_FILE), *args],
            check=False,
            env=self.env,
            input=stdin,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def db_one(self, query: str, params: tuple = ()) -> dict | None:
        with psycopg.connect(self.database_url, autocommit=True, row_factory=dict_row) as connection:
            return connection.execute(query, params).fetchone()

    def db_all(self, query: str, params: tuple = ()) -> list[dict]:
        with psycopg.connect(self.database_url, autocommit=True, row_factory=dict_row) as connection:
            return list(connection.execute(query, params).fetchall())

    def db_execute(self, query: str, params: tuple = ()) -> None:
        with psycopg.connect(self.database_url, autocommit=True) as connection:
            connection.execute(query, params)

    def fake_request(self, method: str, path: str, payload: dict | None = None) -> dict:
        data = json.dumps(payload or {}).encode("utf-8") if method == "POST" else None
        request = urllib.request.Request(
            f"{self.fake_url}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method=method,
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            return json.loads(response.read().decode("utf-8") or "{}")

    def produce_offer_event(self, event: dict) -> None:
        key = str(event["aggregate_id"])
        line = f"{key}|{json.dumps(event, ensure_ascii=False)}\n"
        result = self.compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            "operations.offer.v1",
            "--property",
            "parse.key=true",
            "--property",
            "key.separator=|",
            stdin=line,
            timeout=60,
        )
        if result.returncode != 0:
            raise AssertionError(f"kafka produce failed: {result.stderr}")

    def http(self, method: str, path: str) -> tuple[int, dict[str, str], bytes]:
        connection = http.client.HTTPConnection("127.0.0.1", self.app_port, timeout=15)
        try:
            connection.request(method, path)
            response = connection.getresponse()
            body = response.read()
            headers = {key.lower(): value for key, value in response.getheaders()}
            return response.status, headers, body
        finally:
            connection.close()

    def mailhog_messages(self) -> list[dict]:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.mailhog_port}/api/v2/messages?limit=100", timeout=10
        ) as response:
            payload = json.loads(response.read().decode("utf-8") or "{}")
        return list(payload.get("items") or [])

    def mailhog_texts(self) -> list[str]:
        texts: list[str] = []
        for item in self.mailhog_messages():
            raw_data = ((item.get("Raw") or {}).get("Data")) or ""
            if raw_data:
                parsed = message_from_string(raw_data, policy=email_default_policy)
                for part in parsed.walk():
                    if part.get_content_type() == "text/plain":
                        texts.append(str(part.get_content()))
            content_body = str((item.get("Content") or {}).get("Body") or "")
            if content_body:
                texts.append(content_body)
        return texts

    def insert_person_bindings(self, person_id: int, channels: list[str]) -> None:
        for channel in channels:
            address = f"e2e-{channel}-{person_id}@example.com" if channel == "email" else f"-100{person_id}"
            normalized = address.strip().lower() if channel == "email" else address.strip()
            self.db_execute(
                """
                INSERT INTO person_channel_bindings (
                    id, person_id, channel_code, address_encrypted, address_hash,
                    external_id, status, verified_at, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, NULL, 'active', now(), now(), now())
                """,
                (
                    str(uuid4()),
                    person_id,
                    channel,
                    encrypt_value(normalized),
                    hashlib.sha256(normalized.encode("utf-8")).hexdigest(),
                ),
            )

    def cleanup_person(self, person_id: int, offer_ids: list[str]) -> None:
        token_hashes = [
            row["tracking_token_hash"]
            for row in self.db_all(
                """
                SELECT a.tracking_token_hash
                FROM notification_attempts a
                JOIN offer_notifications n ON n.id = a.notification_id
                WHERE n.person_id = %s
                """,
                (person_id,),
            )
            if row.get("tracking_token_hash")
        ]
        self.db_execute(
            "DELETE FROM notification_attempts WHERE notification_id IN (SELECT id FROM offer_notifications WHERE person_id = %s)",
            (person_id,),
        )
        self.db_execute("DELETE FROM offer_notifications WHERE person_id = %s", (person_id,))
        if offer_ids:
            self.db_execute("DELETE FROM offer_event_inbox WHERE aggregate_id = ANY(%s)", (offer_ids,))
        if token_hashes:
            self.db_execute(
                "DELETE FROM offer_link_rate_limits WHERE dimension = 'token' AND key_hash = ANY(%s)",
                (token_hashes,),
            )
        self.db_execute("DELETE FROM person_channel_preferences WHERE person_id = %s", (person_id,))
        self.db_execute("DELETE FROM person_channel_stats WHERE person_id = %s", (person_id,))
        self.db_execute("DELETE FROM person_channel_bindings WHERE person_id = %s", (person_id,))

    def logs(self, *services: str) -> str:
        result = self.compose("logs", "--no-color", *services, timeout=120)
        return (result.stdout or "") + (result.stderr or "")


@pytest.fixture(scope="module")
def stack():
    if shutil.which("docker") is None:
        pytest.skip("docker is not available")
    project = f"oms4-e2e-{uuid4().hex[:10]}"
    image = f"oms4:e2e-{project}"
    app_port = free_port()
    db_port = free_port()
    fake_port = free_port()
    mailhog_port = free_port()
    env = dict(os.environ)
    env.update(
        {
            "OMS4_E2E_IMAGE": image,
            "OMS4_E2E_APP_PORT": str(app_port),
            "OMS4_E2E_DB_PORT": str(db_port),
            "OMS4_E2E_FAKE_PORT": str(fake_port),
            "OMS4_E2E_MAILHOG_PORT": str(mailhog_port),
        }
    )
    docker_stack = DockerOms4Stack(project, env, app_port, db_port, fake_port, mailhog_port)
    try:
        up = docker_stack.compose(
            "up", "-d", "--build", "--wait", "--wait-timeout", "300", timeout=900
        )
        if up.returncode != 0:
            logs = docker_stack.compose("logs", "--no-color", timeout=120)
            pytest.fail(f"docker compose up failed:\n{up.stderr}\n{logs.stdout}\n{logs.stderr}")
        wait_until(
            lambda: docker_stack.db_one(
                "SELECT 1 AS ok FROM notification_templates WHERE template_code = 'offer.invitation.v1' AND channel = 'email' AND active"
            )
            is not None,
            timeout=60,
            interval=1,
            description="OMS4 migrations and seeded templates",
        )
        yield docker_stack
    finally:
        down = docker_stack.compose("down", "-v", "--remove-orphans", timeout=180)
        if down.returncode != 0:
            warnings.warn(f"docker compose down failed: {down.stderr}", RuntimeWarning, stacklevel=1)
        subprocess.run(
            ["docker", "image", "rm", "-f", image],
            check=False,
            capture_output=True,
            text=True,
            timeout=120,
        )


def delivery_event(offer_id: str, person_id: int, *, version: int = 1, expires_at: datetime | None = None) -> dict:
    moment = datetime.now(timezone.utc)
    expires = expires_at or (moment + timedelta(hours=2))
    return {
        "event_id": str(uuid4()),
        "event_type": "operations.offer.delivery_requested",
        "schema_version": 1,
        "occurred_at": utc_iso(moment),
        "producer": "OMS5",
        "aggregate_type": "offer",
        "aggregate_id": offer_id,
        "aggregate_version": version,
        "payload": {
            "offer_id": offer_id,
            "campaign_id": str(uuid4()),
            "shift_id": str(uuid4()),
            "performer_id": str(uuid4()),
            "person_id": person_id,
            "expires_at": utc_iso(expires),
            "template_code": "offer.invitation.v1",
            "shift": {
                "starts_at": utc_iso(moment + timedelta(days=1)),
                "ends_at": utc_iso(moment + timedelta(days=1, hours=8)),
                "timezone": "Europe/Moscow",
                "client_name": "ООО Ромашка",
                "object_name": "Кофейня на Ленина",
                "address": "Москва, ул. Ленина, 1",
                "pay": {"rate": "400.00", "currency": "RUB", "unit": "hour", "total": "3200.00"},
            },
        },
    }


def response_event(offer_id: str, person_id: int, event_type: str, responded_at: datetime, *, version: int = 2) -> dict:
    return {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "schema_version": 1,
        "occurred_at": utc_iso(responded_at),
        "producer": "OMS5",
        "aggregate_type": "offer",
        "aggregate_id": offer_id,
        "aggregate_version": version,
        "payload": {
            "offer_id": offer_id,
            "shift_id": str(uuid4()),
            "performer_id": str(uuid4()),
            "person_id": person_id,
            "responded_at": utc_iso(responded_at),
        },
    }


def test_full_offer_delivery_links_attribution_cancel_stats_and_logs(stack: DockerOms4Stack):
    stack.fake_request("POST", "/control/reset")
    person_id = 810_000_000 + int(uuid4().hex[:8], 16)
    offer_id = str(uuid4())
    stack.insert_person_bindings(person_id, ["email", "telegram"])
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=60,
            description="offer notification",
        )
        wait_until(
            lambda: len(
                stack.db_all(
                    "SELECT status FROM notification_attempts WHERE notification_id = %s AND status = 'sent'",
                    (notification["id"],),
                )
            )
            == 2,
            timeout=60,
            description="both attempts sent",
        )
        notification = stack.db_one("SELECT * FROM offer_notifications WHERE id = %s", (notification["id"],))
        assert notification["status"] == "delivered"
        assert notification["first_delivered_at"] is not None
        attempts = stack.db_all(
            "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY channel_code",
            (notification["id"],),
        )
        assert len(attempts) == 2
        assert all(a["send_count"] == 1 for a in attempts)

        state = stack.fake_request("GET", "/control/state")
        assert state["token_requests"], "OMS4 did not request an OMS1 service token"
        assert state["token_requests"][0]["client_id"] == "OMS4"
        assert state["token_requests"][0]["has_secret"] is True
        assert state["oms5_requests"], "OMS4 did not fetch the capability URL"
        assert state["oms5_requests"][0]["authorization"] is True
        # Each worker process caches its own OMS1 service token; concurrent email/telegram
        # workers should not request more than one token per process.
        assert len(state["token_requests"]) <= 2

        raw_offer_token = f"raw-{offer_id}"
        assert notification["offer_url_encrypted"]
        assert raw_offer_token not in notification["offer_url_encrypted"]
        assert decrypt_value(notification["offer_url_encrypted"]) == (
            f"http://fake-deps:8080/v1/shift-offers/{raw_offer_token}?existing=1"
        )

        attempt_by_channel = {a["channel_code"]: a for a in attempts}

        def extract_tokens():
            email_hashes = {attempt_by_channel["email"]["tracking_token_hash"]}
            telegram_hashes = {attempt_by_channel["telegram"]["tracking_token_hash"]}
            email_tokens = []
            for body in stack.mailhog_texts():
                for token in TRACKING_LINK_RE.findall(body):
                    if hashlib.sha256(token.encode()).hexdigest() in email_hashes:
                        email_tokens.append(token)
            telegram_state = stack.fake_request("GET", "/control/state")
            telegram_tokens = []
            for message in telegram_state["telegram_messages"]:
                for token in TRACKING_LINK_RE.findall(str(message.get("text") or "")):
                    if hashlib.sha256(token.encode()).hexdigest() in telegram_hashes:
                        telegram_tokens.append(token)
            if not email_tokens or not telegram_tokens:
                return None
            return email_tokens[0], telegram_tokens[0]

        email_token, telegram_token = wait_until(
            extract_tokens, timeout=30, description="tracking links in email and Telegram messages"
        )
        assert email_token != telegram_token

        status, headers, body = stack.http("GET", f"/offer-links/{email_token}")
        assert status == 302, body
        location = headers["location"]
        assert f"/v1/shift-offers/{raw_offer_token}" in location
        assert "existing=1" in location
        assert f"track={email_token}" in location
        first_click = stack.db_one(
            "SELECT first_clicked_at FROM notification_attempts WHERE id = %s",
            (attempt_by_channel["email"]["id"],),
        )["first_clicked_at"]
        assert first_click is not None
        time.sleep(0.2)
        status, _headers, _body = stack.http("GET", f"/offer-links/{email_token}")
        assert status == 302
        again = stack.db_one(
            "SELECT first_clicked_at FROM notification_attempts WHERE id = %s",
            (attempt_by_channel["email"]["id"],),
        )["first_clicked_at"]
        assert again == first_click

        status, _headers, body = stack.http("POST", f"/offer-links/{email_token}/confirm")
        assert status == 200
        assert json.loads(body.decode()) == {"confirmed": True}
        confirmed_at = stack.db_one(
            "SELECT confirmed_at FROM notification_attempts WHERE id = %s",
            (attempt_by_channel["email"]["id"],),
        )["confirmed_at"]
        assert confirmed_at is not None
        status, _headers, body = stack.http("POST", f"/offer-links/{email_token}/confirm")
        assert status == 200
        assert stack.db_one(
            "SELECT confirmed_at FROM notification_attempts WHERE id = %s",
            (attempt_by_channel["email"]["id"],),
        )["confirmed_at"] == confirmed_at

        dirty_rows = stack.db_all(
            "SELECT channel_code, calculated_at FROM person_channel_stats WHERE person_id = %s ORDER BY channel_code",
            (person_id,),
        )
        assert dirty_rows
        assert all(row["calculated_at"] is None for row in dirty_rows)

        responded_at = datetime.now(timezone.utc) + timedelta(seconds=2)
        stack.produce_offer_event(
            response_event(offer_id, person_id, "operations.offer.won", responded_at, version=2)
        )
        wait_until(
            lambda: stack.db_one(
                "SELECT first_response_source FROM offer_notifications WHERE id = %s",
                (notification["id"],),
            )["first_response_source"]
            == "tracking_link",
            timeout=60,
            description="tracking_link attribution",
        )
        notification = stack.db_one("SELECT * FROM offer_notifications WHERE id = %s", (notification["id"],))
        assert notification["first_response_type"] == "accepted"
        assert notification["first_response_at"] == responded_at
        attempts = stack.db_all(
            "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY channel_code",
            (notification["id"],),
        )
        by_channel = {a["channel_code"]: a for a in attempts}
        assert by_channel["email"]["response_source"] == "tracking_link"
        assert by_channel["email"]["response_type"] == "accepted"
        assert by_channel["telegram"]["response_source"] is None

        closed_at = datetime.now(timezone.utc) + timedelta(seconds=3)
        stack.produce_offer_event(
            {
                "event_id": str(uuid4()),
                "event_type": "operations.offer.lost",
                "schema_version": 1,
                "occurred_at": utc_iso(closed_at),
                "producer": "OMS5",
                "aggregate_type": "offer",
                "aggregate_id": offer_id,
                "aggregate_version": 3,
                "payload": {
                    "offer_id": offer_id,
                    "shift_id": str(uuid4()),
                    "performer_id": str(uuid4()),
                    "person_id": person_id,
                    "responded_at": utc_iso(closed_at),
                    "reason": "won_by_other",
                },
            }
        )
        wait_until(
            lambda: stack.db_one(
                "SELECT status FROM offer_notifications WHERE id = %s", (notification["id"],)
            )["status"]
            == "cancelled",
            timeout=60,
            description="cancelled notification after lost",
        )
        attempts = stack.db_all(
            "SELECT channel_code, status FROM notification_attempts WHERE notification_id = %s",
            (notification["id"],),
        )
        assert {a["channel_code"]: a["status"] for a in attempts} == {
            "email": "sent",
            "telegram": "sent",
        }

        recalc = stack.compose("exec", "-T", "oms4", "python", "-m", "app.stats", timeout=120)
        assert recalc.returncode == 0, recalc.stderr
        stats_rows = {
            row["channel_code"]: row
            for row in stack.db_all(
                "SELECT * FROM person_channel_stats WHERE person_id = %s", (person_id,)
            )
        }
        email_stats = stats_rows["email"]
        assert email_stats["delivered_count"] == 1
        assert email_stats["responded_count"] == 1
        assert email_stats["response_rate"] == 1.0
        assert email_stats["median_response_seconds"] is not None
        assert email_stats["calculated_at"] is not None
        telegram_stats = stats_rows["telegram"]
        assert telegram_stats["delivered_count"] == 1
        assert telegram_stats["responded_count"] == 0
        assert telegram_stats["response_rate"] == 0.0
        assert telegram_stats["calculated_at"] is not None
        calculated_at = email_stats["calculated_at"]
        time.sleep(1)
        recalc_again = stack.compose("exec", "-T", "oms4", "python", "-m", "app.stats", timeout=120)
        assert recalc_again.returncode == 0, recalc_again.stderr
        assert stack.db_one(
            "SELECT calculated_at FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
            (person_id,),
        )["calculated_at"] == calculated_at

        logs = stack.logs("oms4", "oms4-channel-worker-email", "oms4-channel-worker-telegram")
        assert email_token not in logs
        assert telegram_token not in logs
        assert raw_offer_token not in logs
        assert "track=" not in logs
    finally:
        stack.cleanup_person(person_id, [offer_id])
        stack.db_execute("DELETE FROM offer_link_rate_limits")


def test_no_active_channel_and_unknown_offer_link(stack: DockerOms4Stack):
    stack.fake_request("POST", "/control/reset")
    person_id = 811_000_000 + int(uuid4().hex[:8], 16)
    offer_id = str(uuid4())
    stack.db_execute(
        """
        INSERT INTO person_channel_bindings (
            id, person_id, channel_code, address_encrypted, address_hash,
            external_id, status, verified_at, created_at, updated_at
        ) VALUES (%s, %s, 'email', %s, %s, NULL, 'pending', now(), now(), now())
        """,
        (
            str(uuid4()),
            person_id,
            encrypt_value(f"pending-{person_id}@example.com"),
            hashlib.sha256(f"pending-{person_id}@example.com".encode()).hexdigest(),
        ),
    )
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=60,
            description="failed no-channel notification",
        )
        assert notification["status"] == "failed"
        assert notification["error_code"] == "no_active_channel"
        attempts = stack.db_all(
            "SELECT * FROM notification_attempts WHERE notification_id = %s", (notification["id"],)
        )
        assert attempts == []
        status, _headers, body = stack.http("GET", "/offer-links/unknown-token-value")
        assert status == 404
        assert json.loads(body.decode())["detail"]["code"] == "offer_link_not_found"
        status, _headers, body = stack.http("POST", "/offer-links/unknown-token-value/confirm")
        assert status == 404
        assert json.loads(body.decode())["detail"]["code"] == "offer_link_not_found"
    finally:
        stack.cleanup_person(person_id, [offer_id])


def test_oms5_unavailable_returns_command_to_retry_then_delivers(stack: DockerOms4Stack):
    stack.fake_request("POST", "/control/reset")
    stack.fake_request("POST", "/control/config", {"oms5_mode": "503"})
    person_id = 812_000_000 + int(uuid4().hex[:8], 16)
    offer_id = str(uuid4())
    stack.insert_person_bindings(person_id, ["email"])
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=60,
            description="offer notification",
        )
        wait_until(
            lambda: stack.fake_request("GET", "/control/state")["oms5_requests"],
            timeout=30,
            description="OMS5 delivery-link attempt",
        )
        attempt = stack.db_one(
            "SELECT * FROM notification_attempts WHERE notification_id = %s",
            (notification["id"],),
        )
        assert attempt["status"] == "queued"
        assert attempt["send_count"] == 0
        stack.fake_request("POST", "/control/config", {"oms5_mode": "ok"})
        wait_until(
            lambda: stack.db_one(
                "SELECT status FROM notification_attempts WHERE id = %s", (attempt["id"],)
            )["status"]
            == "sent",
            timeout=30,
            interval=0.5,
            description="retried attempt delivered",
        )
        state = stack.fake_request("GET", "/control/state")
        assert state["oms5_requests"][-1]["authorization"] is True
        attempt = stack.db_one("SELECT * FROM notification_attempts WHERE id = %s", (attempt["id"],))
        assert attempt["send_count"] == 1
        notification = stack.db_one("SELECT * FROM offer_notifications WHERE id = %s", (notification["id"],))
        assert notification["status"] == "delivered"
    finally:
        stack.fake_request("POST", "/control/config", {"oms5_mode": "ok"})
        stack.cleanup_person(person_id, [offer_id])


def test_telegram_429_retry_respects_retry_after_and_send_count(stack: DockerOms4Stack):
    stack.fake_request("POST", "/control/reset")
    stack.fake_request("POST", "/control/config", {"telegram_mode": "429", "telegram_retry_after": 1})
    person_id = 813_000_000 + int(uuid4().hex[:8], 16)
    offer_id = str(uuid4())
    stack.insert_person_bindings(person_id, ["telegram"])
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=60,
            description="offer notification",
        )
        attempt = wait_until(
            lambda: (
                lambda row: row
                if row and row["send_count"] == 1 and row["status"] == "queued" and row["error_code"] == "telegram_rate_limited"
                else None
            )(
                stack.db_one(
                    "SELECT * FROM notification_attempts WHERE notification_id = %s",
                    (notification["id"],),
                )
            ),
            timeout=30,
            interval=0.1,
            description="scheduled retry after 429",
        )
        stack.fake_request("POST", "/control/config", {"telegram_mode": "sent"})
        wait_until(
            lambda: stack.db_one(
                "SELECT status FROM notification_attempts WHERE id = %s", (attempt["id"],)
            )["status"]
            == "sent",
            timeout=30,
            interval=0.3,
            description="telegram second attempt sent",
        )
        attempt = stack.db_one("SELECT * FROM notification_attempts WHERE id = %s", (attempt["id"],))
        assert attempt["send_count"] == 2
        assert attempt["provider_message_id"] is not None
        notification = stack.db_one("SELECT * FROM offer_notifications WHERE id = %s", (notification["id"],))
        assert notification["status"] == "delivered"
        state = stack.fake_request("GET", "/control/state")
        assert len(state["telegram_messages"]) == 2
    finally:
        stack.fake_request("POST", "/control/config", {"telegram_mode": "sent"})
        stack.cleanup_person(person_id, [offer_id])


def test_offer_link_rate_limit_per_ip_and_token(stack: DockerOms4Stack):
    stack.fake_request("POST", "/control/reset")
    stack.db_execute("DELETE FROM offer_link_rate_limits")
    person_id = 814_000_000 + int(uuid4().hex[:8], 16)
    offer_id = str(uuid4())
    stack.insert_person_bindings(person_id, ["email"])
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=60,
            description="offer notification",
        )
        wait_until(
            lambda: stack.db_one(
                "SELECT status FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            )["status"]
            == "sent",
            timeout=60,
            description="email sent",
        )
        attempt = stack.db_one(
            "SELECT * FROM notification_attempts WHERE notification_id = %s",
            (notification["id"],),
        )

        def find_token():
            for body in stack.mailhog_texts():
                for candidate in TRACKING_LINK_RE.findall(body):
                    if hashlib.sha256(candidate.encode()).hexdigest() == attempt["tracking_token_hash"]:
                        return candidate
            return None

        token = wait_until(find_token, timeout=30, description="email tracking token")
        for _ in range(60):
            status, _headers, _body = stack.http("GET", f"/offer-links/{token}")
            assert status == 302
        status, headers, body = stack.http("GET", f"/offer-links/{token}")
        assert status == 429
        assert json.loads(body.decode())["detail"]["code"] == "offer_link_rate_limited"
        assert int(headers["retry-after"]) >= 1
    finally:
        stack.cleanup_person(person_id, [offer_id])
        stack.db_execute("DELETE FROM offer_link_rate_limits")
