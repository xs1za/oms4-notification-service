import json
import unittest
from unittest.mock import patch

from fastapi import HTTPException

from app.auth import verify_user_token


class _Response:
    def __init__(self, payload: dict):
        self._payload = payload

    def read(self) -> bytes:
        return json.dumps(self._payload).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class VerifyUserTokenTest(unittest.TestCase):
    def test_missing_token_is_rejected(self):
        with self.assertRaises(HTTPException) as context:
            verify_user_token(None)
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(context.exception.detail["code"], "invalid_token")

    def test_active_user_token_is_accepted(self):
        with patch("app.auth.urlopen", return_value=_Response({"active": True, "type": "user", "subject": "qa"})):
            principal = verify_user_token("Bearer token")
        self.assertEqual(principal["subject"], "qa")

    def test_service_token_is_rejected(self):
        with patch("app.auth.urlopen", return_value=_Response({"active": True, "type": "service", "subject": "OMS2"})):
            with self.assertRaises(HTTPException) as context:
                verify_user_token("Bearer token")
        self.assertEqual(context.exception.status_code, 401)


if __name__ == "__main__":
    unittest.main()
