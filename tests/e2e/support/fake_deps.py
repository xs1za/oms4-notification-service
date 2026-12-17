from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

STATE_LOCK = threading.Lock()
STATE = {
    "oms5_mode": "ok",
    "telegram_mode": "sent",
    "telegram_retry_after": 1,
    "message_id": 100,
    "oms5_requests": [],
    "token_requests": [],
    "telegram_messages": [],
}


class Handler(BaseHTTPRequestHandler):
    def _json(self, status: int, payload: dict) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if not length:
            return {}
        try:
            return json.loads(self.rfile.read(length).decode("utf-8"))
        except ValueError:
            return {}

    def log_message(self, *_args):
        return

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/health":
            self._json(200, {"ok": True})
            return
        if path == "/control/state":
            with STATE_LOCK:
                self._json(200, json.loads(json.dumps(STATE)))
            return
        if path.startswith("/internal/offers/") and path.endswith("/delivery-link"):
            with STATE_LOCK:
                STATE["oms5_requests"].append(
                    {
                        "path": path,
                        "authorization": bool(self.headers.get("Authorization")),
                        "at": time.time(),
                    }
                )
                mode = STATE["oms5_mode"]
            if mode == "503":
                self._json(503, {"detail": {"code": "unavailable", "message": "Temporary failure"}})
                return
            if mode == "409":
                self._json(409, {"detail": {"code": "offer_not_active", "message": "Offer is not active"}})
                return
            if mode == "404":
                self._json(404, {"detail": {"code": "offer_not_found", "message": "Offer not found"}})
                return
            offer_id = path.split("/internal/offers/")[1].split("/", 1)[0]
            self._json(
                200,
                {
                    "offer_url": f"http://fake-deps:8080/v1/shift-offers/raw-{offer_id}?existing=1",
                    "expires_at": time.strftime(
                        "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 7200)
                    ),
                },
            )
            return
        if path.startswith("/v1/shift-offers/"):
            self._json(200, {"ok": True, "path": path})
            return
        self._json(404, {"detail": {"code": "not_found", "message": "Not found"}})

    def do_POST(self):
        path = urlparse(self.path).path
        payload = self._read_json()
        if path == "/control/reset":
            with STATE_LOCK:
                STATE.update(
                    {
                        "oms5_mode": "ok",
                        "telegram_mode": "sent",
                        "telegram_retry_after": 1,
                        "message_id": 100,
                    }
                )
                STATE["oms5_requests"] = []
                STATE["token_requests"] = []
                STATE["telegram_messages"] = []
            self._json(200, {"reset": True})
            return
        if path == "/control/config":
            with STATE_LOCK:
                for key in ("oms5_mode", "telegram_mode", "telegram_retry_after"):
                    if key in payload:
                        STATE[key] = payload[key]
            self._json(200, {"configured": True})
            return
        if path == "/control/clear":
            with STATE_LOCK:
                STATE["oms5_requests"] = []
                STATE["token_requests"] = []
                STATE["telegram_messages"] = []
            self._json(200, {"cleared": True})
            return
        if path == "/auth/service-token":
            with STATE_LOCK:
                STATE["token_requests"].append(
                    {
                        "client_id": payload.get("client_id"),
                        "has_secret": bool(payload.get("client_secret")),
                        "at": time.time(),
                    }
                )
            if payload.get("client_id") != "OMS4" or not payload.get("client_secret"):
                self._json(401, {"detail": {"code": "invalid_token", "message": "Invalid service credentials"}})
                return
            self._json(
                200,
                {
                    "access_token": "fake-service-jwt-token",
                    "token_type": "bearer",
                    "expires_at": time.strftime(
                        "%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600)
                    ),
                },
            )
            return
        if path.startswith("/bot") and path.endswith("/sendMessage"):
            with STATE_LOCK:
                STATE["telegram_messages"].append(
                    {
                        "chat_id": payload.get("chat_id"),
                        "text": payload.get("text"),
                        "at": time.time(),
                    }
                )
                mode = STATE["telegram_mode"]
                retry_after = STATE["telegram_retry_after"]
                if mode == "sent":
                    STATE["message_id"] += 1
                    message_id = STATE["message_id"]
            if mode == "blocked":
                self._json(403, {"ok": False, "description": "Forbidden: bot was blocked by the user"})
                return
            if mode == "429":
                self._json(
                    429,
                    {"ok": False, "parameters": {"retry_after": int(retry_after)}},
                )
                return
            if mode == "500":
                self._json(500, {"ok": False, "description": "Internal error"})
                return
            if mode == "timeout":
                time.sleep(10)
                self._json(200, {"ok": True, "result": {"message_id": 0}})
                return
            self._json(200, {"ok": True, "result": {"message_id": message_id}})
            return
        self._json(404, {"detail": {"code": "not_found", "message": "Not found"}})


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
