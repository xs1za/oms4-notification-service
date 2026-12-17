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
import tempfile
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

OMS4_ROOT = Path(__file__).resolve().parents[2]
FAKE_DEPS_SCRIPT = Path(__file__).with_name("support") / "fake_deps.py"
TRACKING_LINK_RE = re.compile(r"/v1/offer-links/([A-Za-z0-9_-]+)")
KIND_CLUSTER = os.getenv("OMS4_E2E_KIND_CLUSTER", "oms-cluster")
NAMESPACE = os.getenv("OMS4_E2E_KIND_NAMESPACE", "oms")
KAFKA_POD = os.getenv("OMS4_E2E_KIND_KAFKA_POD", "kafka-0")
TEST_BOT_TOKEN = "e2e-bot-token"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.e2e_kind,
    pytest.mark.skipif(
        os.getenv("OMS4_E2E_KIND") != "1",
        reason="set OMS4_E2E_KIND=1 to run the OMS4 Kind E2E check",
    ),
]


def wait_until(fn, *, timeout: float = 90.0, interval: float = 0.5, description: str = "condition"):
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


def run_cmd(command: list[str], *, stdin: str | None = None, timeout: int = 180) -> subprocess.CompletedProcess:
    return subprocess.run(command, check=False, input=stdin, capture_output=True, text=True, timeout=timeout)


def kubectl(*args: str, stdin: str | None = None, timeout: int = 180, namespace: bool = True) -> subprocess.CompletedProcess:
    command = ["kubectl"]
    if namespace:
        command.extend(["-n", NAMESPACE])
    command.extend(args)
    return run_cmd(command, stdin=stdin, timeout=timeout)


def checked_kubectl(*args: str, stdin: str | None = None, timeout: int = 180, namespace: bool = True) -> subprocess.CompletedProcess:
    result = kubectl(*args, stdin=stdin, timeout=timeout, namespace=namespace)
    if result.returncode != 0:
        raise AssertionError(f"kubectl {' '.join(args)} failed:\n{result.stderr}\n{result.stdout}")
    return result


def _key_bytes(key_b64: str) -> bytes:
    decoded = base64.urlsafe_b64decode(key_b64)
    if len(decoded) == 32:
        return decoded
    padded = decoded.decode("ascii") + "=" * (-len(decoded.decode("ascii")) % 4)
    inner = base64.urlsafe_b64decode(padded)
    if len(inner) == 32:
        return inner
    raise ValueError("Encryption key must encode 32 bytes")


def encrypt_value(value: str, key_b64: str) -> str:
    key = _key_bytes(key_b64)
    nonce = os.urandom(12)
    ciphertext = AESGCM(key).encrypt(nonce, value.encode("utf-8"), None)
    return base64.urlsafe_b64encode(nonce + ciphertext).decode("ascii")


def decrypt_value(token: str, key_b64: str) -> str:
    key = _key_bytes(key_b64)
    raw = base64.urlsafe_b64decode(token.encode("ascii"))
    return AESGCM(key).decrypt(raw[:12], raw[12:], None).decode("utf-8")


class PortForward:
    def __init__(self, service: str, remote_port: int) -> None:
        self.service = service
        self.remote_port = remote_port
        self.local_port = free_port()
        self.process: subprocess.Popen | None = None

    def start(self) -> None:
        self.process = subprocess.Popen(
            [
                "kubectl",
                "-n",
                NAMESPACE,
                "port-forward",
                f"svc/{self.service}",
                f"{self.local_port}:{self.remote_port}",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        def ready() -> bool:
            with socket.create_connection(("127.0.0.1", self.local_port), timeout=1):
                return True

        wait_until(ready, timeout=30, interval=0.3, description=f"port-forward {self.service}")

    def stop(self) -> None:
        if self.process is None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        self.process = None


class KindOms4Stack:
    def __init__(self) -> None:
        self.app_forward = PortForward("oms4", 80)
        self.fake_forward = PortForward("oms4-e2e-fake-deps", 8080)
        self.mailhog_forward = PortForward("mailhog", 8025)
        self.db_forward = PortForward("oms4-postgres", 5432)
        self.database_url = ""
        self.fake_url = ""
        self.notification_key = ""
        self.offer_key = ""
        self.original_configmap: dict | None = None
        self.original_secret: dict | None = None

    def _start_port_forwards(self) -> None:
        for forward in (self.app_forward, self.fake_forward, self.mailhog_forward, self.db_forward):
            forward.start()
        self.database_url = f"postgresql://oms4:oms4@127.0.0.1:{self.db_forward.local_port}/oms4"
        self.fake_url = f"http://127.0.0.1:{self.fake_forward.local_port}"

    def stop_port_forwards(self) -> None:
        for forward in (self.app_forward, self.fake_forward, self.mailhog_forward, self.db_forward):
            forward.stop()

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
        result = kubectl(
            "exec",
            "-i",
            KAFKA_POD,
            "--",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "kafka:9092",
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
        connection = http.client.HTTPConnection("127.0.0.1", self.app_forward.local_port, timeout=15)
        try:
            connection.request(method, path)
            response = connection.getresponse()
            body = response.read()
            headers = {key.lower(): value for key, value in response.getheaders()}
            return response.status, headers, body
        finally:
            connection.close()

    def mailhog_texts(self) -> list[str]:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self.mailhog_forward.local_port}/api/v2/messages?limit=100", timeout=10
        ) as response:
            payload = json.loads(response.read().decode("utf-8") or "{}")
        texts: list[str] = []
        for item in payload.get("items") or []:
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
                    encrypt_value(normalized, self.notification_key),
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

    def logs(self) -> str:
        parts = []
        for deployment in (
            "oms4",
            "oms4-channel-worker-email",
            "oms4-channel-worker-telegram",
        ):
            result = kubectl("logs", f"deploy/{deployment}", "--tail=5000", timeout=120)
            parts.append(result.stdout or "")
            parts.append(result.stderr or "")
        return "\n".join(parts)

    def restore_manifests(self) -> None:
        for kind_name, name, original in (
            ("configmap", "oms4-config", self.original_configmap),
            ("secret", "oms4-secret", self.original_secret),
        ):
            if not original:
                continue
            body = json.loads(json.dumps(original))
            metadata = body.get("metadata") or {}
            for field in ("resourceVersion", "uid", "creationTimestamp", "managedFields", "generation"):
                metadata.pop(field, None)
            with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as handle:
                json.dump(body, handle)
                path = handle.name
            try:
                checked_kubectl("replace", "-f", path, timeout=60)
            finally:
                Path(path).unlink(missing_ok=True)


def delivery_event(offer_id: str, person_id: int, *, version: int = 1) -> dict:
    moment = datetime.now(timezone.utc)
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
            "expires_at": utc_iso(moment + timedelta(hours=2)),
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


@pytest.fixture(scope="module")
def stack():
    if shutil.which("docker") is None or shutil.which("kubectl") is None:
        pytest.skip("docker/kubectl is not available")
    clusters = run_cmd(["kind", "get", "clusters"], timeout=60)
    if clusters.returncode != 0 or KIND_CLUSTER not in clusters.stdout.splitlines():
        pytest.skip(f"Kind cluster {KIND_CLUSTER} is not available")

    build = run_cmd(["docker", "build", "-t", "oms4:latest", str(OMS4_ROOT)], timeout=900)
    if build.returncode != 0:
        pytest.fail(f"docker build oms4:latest failed:\n{build.stderr}")
    load = run_cmd(["kind", "load", "docker-image", "oms4:latest", "--name", KIND_CLUSTER], timeout=300)
    if load.returncode != 0:
        pytest.fail(f"kind load failed:\n{load.stderr}")

    oms4_stack = KindOms4Stack()
    oms4_stack.original_configmap = json.loads(
        checked_kubectl("get", "configmap", "oms4-config", "-o", "json", timeout=60).stdout
    )
    oms4_stack.original_secret = json.loads(
        checked_kubectl("get", "secret", "oms4-secret", "-o", "json", timeout=60).stdout
    )
    secret_data = dict(oms4_stack.original_secret.get("data") or {})
    notification_key_b64 = secret_data["NOTIFICATION_ENCRYPTION_KEY"]
    oms4_stack.notification_key = notification_key_b64
    oms4_stack.offer_key = notification_key_b64

    # Fake deps (OMS5 delivery-link and Telegram Bot API) deployed only for this test.
    config_result = checked_kubectl(
        "create",
        "configmap",
        "oms4-e2e-fake-deps",
        f"--from-file=fake_deps.py={FAKE_DEPS_SCRIPT}",
        "--dry-run=client",
        "-o",
        "json",
        timeout=60,
    )
    checked_kubectl("apply", "-f", "-", stdin=config_result.stdout, timeout=60)
    fake_manifest = """
apiVersion: apps/v1
kind: Deployment
metadata:
  name: oms4-e2e-fake-deps
  namespace: oms
  labels:
    app: oms4-e2e-fake-deps
spec:
  replicas: 1
  selector:
    matchLabels:
      app: oms4-e2e-fake-deps
  template:
    metadata:
      labels:
        app: oms4-e2e-fake-deps
    spec:
      containers:
        - name: fake-deps
          image: oms4:latest
          imagePullPolicy: IfNotPresent
          command: ["python", "/fake_deps.py"]
          ports:
            - containerPort: 8080
          volumeMounts:
            - name: script
              mountPath: /fake_deps.py
              subPath: fake_deps.py
      volumes:
        - name: script
          configMap:
            name: oms4-e2e-fake-deps
---
apiVersion: v1
kind: Service
metadata:
  name: oms4-e2e-fake-deps
  namespace: oms
spec:
  selector:
    app: oms4-e2e-fake-deps
  ports:
    - name: http
      port: 8080
      targetPort: 8080
"""
    checked_kubectl("apply", "-f", "-", stdin=fake_manifest, timeout=60)
    checked_kubectl("rollout", "status", "deploy/oms4-e2e-fake-deps", "--timeout=180s", timeout=240)

    checked_kubectl("apply", "-f", str(OMS4_ROOT / "k8s" / "configmap.yaml"), namespace=False, timeout=60)
    patch = {
        "TELEGRAM_API_BASE_URL": "http://oms4-e2e-fake-deps:8080",
        "OMS5_INTERNAL_BASE_URL": "http://oms4-e2e-fake-deps:8080",
        "KAFKA_OFFER_AUTO_OFFSET_RESET": "latest",
        "NOTIFICATION_PROVIDER_RETRY_DELAY_MS": "1000",
        "NOTIFICATION_RECONCILER_INTERVAL_SECONDS": "1",
        "NOTIFICATION_REQUEUE_AFTER_SECONDS": "1",
        "NOTIFICATION_SEND_LEASE_SECONDS": "5",
    }
    checked_kubectl(
        "patch",
        "configmap",
        "oms4-config",
        "--type",
        "merge",
        "-p",
        json.dumps({"data": patch}),
        timeout=60,
    )
    secret_patch = {
        "OFFER_URL_ENCRYPTION_KEY": notification_key_b64,
        "TELEGRAM_BOT_TOKEN": base64.b64encode(TEST_BOT_TOKEN.encode()).decode(),
    }
    checked_kubectl(
        "patch",
        "secret",
        "oms4-secret",
        "--type",
        "merge",
        "-p",
        json.dumps({"data": secret_patch}),
        timeout=60,
    )
    checked_kubectl("apply", "-f", str(OMS4_ROOT / "k8s" / "deployment.yaml"), namespace=False, timeout=60)
    checked_kubectl("apply", "-f", str(OMS4_ROOT / "k8s" / "cronjob-channel-stats.yaml"), namespace=False, timeout=60)
    for deployment in ("oms4", "oms4-channel-worker-email", "oms4-channel-worker-telegram"):
        checked_kubectl("rollout", "restart", f"deploy/{deployment}", timeout=60)
        checked_kubectl("rollout", "status", f"deploy/{deployment}", "--timeout=240s", timeout=300)

    try:
        oms4_stack._start_port_forwards()
        wait_until(
            lambda: oms4_stack.db_one(
                "SELECT 1 AS ok FROM notification_templates WHERE template_code = 'offer.invitation.v1' AND channel = 'email' AND active"
            )
            is not None,
            timeout=60,
            interval=1,
            description="OMS4 migrations and templates",
        )
        wait_until(
            lambda: urllib.request.urlopen(
                f"http://127.0.0.1:{oms4_stack.app_forward.local_port}/health/ready", timeout=5
            ).status
            == 200,
            timeout=60,
            interval=1,
            description="OMS4 readiness",
        )
        wait_until(
            lambda: oms4_stack.fake_request("GET", "/health").get("ok") is True,
            timeout=30,
            description="fake deps readiness",
        )
        time.sleep(3)
        yield oms4_stack
    finally:
        try:
            oms4_stack.stop_port_forwards()
        finally:
            try:
                oms4_stack.restore_manifests()
            finally:
                kubectl(
                    "delete",
                    "deploy",
                    "oms4-e2e-fake-deps",
                    "--ignore-not-found",
                    timeout=120,
                )
                kubectl("delete", "svc", "oms4-e2e-fake-deps", "--ignore-not-found", timeout=60)
                kubectl("delete", "configmap", "oms4-e2e-fake-deps", "--ignore-not-found", timeout=60)
                for deployment in ("oms4", "oms4-channel-worker-email", "oms4-channel-worker-telegram"):
                    kubectl("rollout", "restart", f"deploy/{deployment}", timeout=60)
                for deployment in ("oms4", "oms4-channel-worker-email", "oms4-channel-worker-telegram"):
                    kubectl("rollout", "status", f"deploy/{deployment}", "--timeout=180s", timeout=240)


def test_kind_offer_delivery_links_attribution_cancel_stats_and_logs(stack: KindOms4Stack):
    stack.fake_request("POST", "/control/reset")
    person_id = 820_000_000 + int(uuid4().hex[:8], 16)
    offer_id = str(uuid4())
    stack.insert_person_bindings(person_id, ["email", "telegram"])
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=90,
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
            timeout=90,
            description="both attempts sent",
        )
        notification = stack.db_one("SELECT * FROM offer_notifications WHERE id = %s", (notification["id"],))
        assert notification["status"] == "delivered"
        attempts = stack.db_all(
            "SELECT * FROM notification_attempts WHERE notification_id = %s ORDER BY channel_code",
            (notification["id"],),
        )
        by_channel = {a["channel_code"]: a for a in attempts}
        assert set(by_channel) == {"email", "telegram"}
        assert all(a["send_count"] == 1 for a in attempts)

        state = stack.fake_request("GET", "/control/state")
        assert state["oms5_requests"], "OMS4 did not call OMS5 delivery-link"
        assert state["oms5_requests"][0]["authorization"] is True
        assert state["telegram_messages"], "Telegram adapter did not send message"

        raw_offer_token = f"raw-{offer_id}"
        assert decrypt_value(notification["offer_url_encrypted"], stack.offer_key) == (
            f"http://fake-deps:8080/v1/shift-offers/{raw_offer_token}?existing=1"
        )

        def extract_tokens():
            email_tokens = []
            email_hash = by_channel["email"]["tracking_token_hash"]
            for body in stack.mailhog_texts():
                for token in TRACKING_LINK_RE.findall(body):
                    if hashlib.sha256(token.encode()).hexdigest() == email_hash:
                        email_tokens.append(token)
            telegram_tokens = []
            telegram_hash = by_channel["telegram"]["tracking_token_hash"]
            for message in stack.fake_request("GET", "/control/state")["telegram_messages"]:
                for token in TRACKING_LINK_RE.findall(str(message.get("text") or "")):
                    if hashlib.sha256(token.encode()).hexdigest() == telegram_hash:
                        telegram_tokens.append(token)
            if not email_tokens or not telegram_tokens:
                return None
            return email_tokens[0], telegram_tokens[0]

        email_token, telegram_token = wait_until(
            extract_tokens, timeout=60, description="tracking links in delivered messages"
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
            (by_channel["email"]["id"],),
        )["first_clicked_at"]
        assert first_click is not None

        status, _headers, body = stack.http("POST", f"/offer-links/{email_token}/confirm")
        assert status == 200
        assert json.loads(body.decode()) == {"confirmed": True}
        confirmed = stack.db_one(
            "SELECT confirmed_at FROM notification_attempts WHERE id = %s",
            (by_channel["email"]["id"],),
        )["confirmed_at"]
        assert confirmed is not None
        stack.http("POST", f"/offer-links/{email_token}/confirm")
        assert stack.db_one(
            "SELECT confirmed_at FROM notification_attempts WHERE id = %s",
            (by_channel["email"]["id"],),
        )["confirmed_at"] == confirmed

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
            timeout=90,
            description="tracking_link attribution",
        )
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
            timeout=90,
            description="cancelled notification",
        )
        statuses = {
            row["channel_code"]: row["status"]
            for row in stack.db_all(
                "SELECT channel_code, status FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            )
        }
        assert statuses == {"email": "sent", "telegram": "sent"}

        recalc = checked_kubectl("exec", "deploy/oms4", "--", "python", "-m", "app.stats", timeout=120)
        assert recalc.returncode == 0, recalc.stderr
        stats_rows = {
            row["channel_code"]: row
            for row in stack.db_all("SELECT * FROM person_channel_stats WHERE person_id = %s", (person_id,))
        }
        assert stats_rows["email"]["delivered_count"] == 1
        assert stats_rows["email"]["responded_count"] == 1
        assert stats_rows["email"]["response_rate"] == 1.0
        assert stats_rows["email"]["calculated_at"] is not None
        assert stats_rows["telegram"]["delivered_count"] == 1
        assert stats_rows["telegram"]["responded_count"] == 0
        calculated_at = stats_rows["email"]["calculated_at"]
        time.sleep(1)
        checked_kubectl("exec", "deploy/oms4", "--", "python", "-m", "app.stats", timeout=120)
        assert stack.db_one(
            "SELECT calculated_at FROM person_channel_stats WHERE person_id = %s AND channel_code = 'email'",
            (person_id,),
        )["calculated_at"] == calculated_at

        logs = stack.logs()
        assert email_token not in logs
        assert telegram_token not in logs
        assert raw_offer_token not in logs
        assert "track=" not in logs
    finally:
        stack.cleanup_person(person_id, [offer_id])
        stack.db_execute("DELETE FROM offer_link_rate_limits")


def test_kind_no_active_channel_unknown_link_and_rate_limit(stack: KindOms4Stack):
    stack.fake_request("POST", "/control/reset")
    stack.db_execute("DELETE FROM offer_link_rate_limits")
    person_id = 821_000_000 + int(uuid4().hex[:8], 16)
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
            encrypt_value(f"pending-{person_id}@example.com", stack.notification_key),
            hashlib.sha256(f"pending-{person_id}@example.com".encode()).hexdigest(),
        ),
    )
    try:
        stack.produce_offer_event(delivery_event(offer_id, person_id))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer_id,)),
            timeout=90,
            description="failed no-channel notification",
        )
        assert notification["status"] == "failed"
        assert notification["error_code"] == "no_active_channel"
        assert (
            stack.db_all("SELECT * FROM notification_attempts WHERE notification_id = %s", (notification["id"],))
            == []
        )
        status, _headers, body = stack.http("GET", "/offer-links/unknown-kind-token")
        assert status == 404
        assert json.loads(body.decode())["detail"]["code"] == "offer_link_not_found"
    finally:
        stack.cleanup_person(person_id, [offer_id])

    # Rate limit with a real delivered email link.
    person2 = 822_000_000 + int(uuid4().hex[:8], 16)
    offer2 = str(uuid4())
    stack.insert_person_bindings(person2, ["email"])
    try:
        stack.produce_offer_event(delivery_event(offer2, person2))
        notification = wait_until(
            lambda: stack.db_one("SELECT * FROM offer_notifications WHERE offer_id = %s", (offer2,)),
            timeout=90,
            description="offer notification",
        )
        wait_until(
            lambda: stack.db_one(
                "SELECT status FROM notification_attempts WHERE notification_id = %s",
                (notification["id"],),
            )["status"]
            == "sent",
            timeout=90,
            description="email sent",
        )
        attempt = stack.db_one(
            "SELECT * FROM notification_attempts WHERE notification_id = %s",
            (notification["id"],),
        )

        def find_token():
            for body in stack.mailhog_texts():
                for token in TRACKING_LINK_RE.findall(body):
                    if hashlib.sha256(token.encode()).hexdigest() == attempt["tracking_token_hash"]:
                        return token
            return None

        token = wait_until(find_token, timeout=60, description="email tracking token")
        for _ in range(60):
            status, _headers, _body = stack.http("GET", f"/offer-links/{token}")
            assert status == 302
        status, headers, body = stack.http("GET", f"/offer-links/{token}")
        assert status == 429
        assert json.loads(body.decode())["detail"]["code"] == "offer_link_rate_limited"
        assert int(headers["retry-after"]) >= 1
    finally:
        stack.cleanup_person(person2, [offer2])
        stack.db_execute("DELETE FROM offer_link_rate_limits")
