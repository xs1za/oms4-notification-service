import base64
import json
import time
import unittest
from unittest.mock import patch

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from fastapi import HTTPException
from pydantic import ValidationError

from app import auth
from app.auth import (
    AuthKeysUnavailable,
    OperatorContext,
    get_operator_context,
    verify_jwt,
    verify_user_token,
)
from app.settings import Settings, settings

PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
KID = "test-key-1"


def _b64url(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).rstrip(b"=").decode("ascii")


def _b64url_int(value: int) -> str:
    return _b64url(value.to_bytes((value.bit_length() + 7) // 8, "big"))


def _jwk(private_key: rsa.RSAPrivateKey, kid: str) -> dict:
    numbers = private_key.public_key().public_numbers()
    return {
        "kty": "RSA",
        "use": "sig",
        "alg": "RS256",
        "kid": kid,
        "n": _b64url_int(numbers.n),
        "e": _b64url_int(numbers.e),
    }


def _claims(**overrides) -> dict:
    claims = {
        "iss": "urn:it-spectr:oms1",
        "aud": "oms-api",
        "typ": "user",
        "sub": "qa.user",
        "uid": "42",
        "roles": ["manager"],
        "iat": int(time.time()),
        "exp": int(time.time()) + 300,
        "jti": "test-jti",
    }
    claims.update(overrides)
    return claims


def _token(
    claims: dict | None = None,
    *,
    kid: str = KID,
    private_key=PRIVATE_KEY,
    header=None,
) -> str:
    resolved_header = (
        {"alg": "RS256", "typ": "JWT", "kid": kid} if header is None else header
    )
    signing_input = ".".join(
        [
            _b64url(json.dumps(resolved_header).encode("utf-8")),
            _b64url(json.dumps(claims or _claims()).encode("utf-8")),
        ]
    )
    signature = private_key.sign(
        signing_input.encode("ascii"), padding.PKCS1v15(), hashes.SHA256()
    )
    return f"{signing_input}.{_b64url(signature)}"


class JwtVerificationTest(unittest.TestCase):
    def setUp(self):
        auth.reset_jwks_cache()
        self.jwks = {KID: PRIVATE_KEY.public_key()}

    def test_valid_user_token_is_accepted(self):
        with patch("app.auth._fetch_jwks", return_value=self.jwks):
            principal = verify_user_token(f"Bearer {_token()}")
        self.assertEqual(principal["uid"], "42")
        self.assertEqual(principal["sub"], "qa.user")

    def test_missing_token_is_rejected(self):
        with self.assertRaises(HTTPException) as context:
            verify_user_token(None)
        self.assertEqual(context.exception.status_code, 401)
        self.assertEqual(context.exception.detail["code"], "invalid_token")

    def test_service_token_is_rejected(self):
        with patch(
            "app.auth._fetch_jwks", return_value=self.jwks
        ), self.assertRaises(HTTPException) as context:
            verify_user_token(f"Bearer {_token(_claims(typ='service'))}")
        self.assertEqual(context.exception.status_code, 401)

    def test_wrong_issuer_audience_or_uid_is_rejected(self):
        for claims in (
            _claims(iss="urn:wrong"),
            _claims(aud="other-client"),
            _claims(uid=""),
        ):
            with self.subTest(claims=claims), patch(
                "app.auth._fetch_jwks", return_value=self.jwks
            ), self.assertRaises(HTTPException) as context:
                verify_user_token(f"Bearer {_token(claims)}")
            self.assertEqual(context.exception.status_code, 401)

    def test_expired_token_is_rejected(self):
        with patch(
            "app.auth._fetch_jwks", return_value=self.jwks
        ), self.assertRaises(HTTPException) as context:
            verify_user_token(
                f"Bearer {_token(_claims(exp=int(time.time()) - 1))}"
            )
        self.assertEqual(context.exception.status_code, 401)

    def test_invalid_signature_is_rejected(self):
        token = _token(private_key=OTHER_PRIVATE_KEY)
        with patch(
            "app.auth._fetch_jwks", return_value=self.jwks
        ), self.assertRaises(HTTPException) as context:
            verify_user_token(f"Bearer {token}")
        self.assertEqual(context.exception.status_code, 401)

    def test_non_rs256_algorithm_is_rejected(self):
        token = _token(header={"alg": "HS256", "typ": "JWT", "kid": KID})
        with self.assertRaises(HTTPException) as context:
            verify_user_token(f"Bearer {token}")
        self.assertEqual(context.exception.status_code, 401)

    def test_malformed_token_is_rejected(self):
        for token in ("not-a-jwt", "!!!.abc.def"):
            with self.subTest(token=token):
                with self.assertRaises(HTTPException) as context:
                    verify_user_token(f"Bearer {token}")
                self.assertEqual(context.exception.status_code, 401)

    def test_cold_jwks_cache_fails_closed(self):
        with patch(
            "app.auth._fetch_jwks", side_effect=AuthKeysUnavailable("down")
        ), self.assertRaises(HTTPException) as context:
            verify_user_token(f"Bearer {_token()}")
        self.assertEqual(context.exception.status_code, 503)
        self.assertEqual(context.exception.detail["code"], "auth_keys_unavailable")

    def test_cached_key_works_when_jwks_source_is_down(self):
        token = _token()
        with patch("app.auth._fetch_jwks", return_value=self.jwks):
            verify_user_token(f"Bearer {token}")

        auth._jwks_cache._expires_at = 0
        with patch("app.auth._fetch_jwks", side_effect=AuthKeysUnavailable("down")):
            principal = verify_user_token(f"Bearer {token}")
        self.assertEqual(principal["uid"], "42")

    def test_jwks_is_not_fetched_for_every_request(self):
        token = _token()
        with patch("app.auth._fetch_jwks", return_value=self.jwks) as fetch:
            verify_user_token(f"Bearer {token}")
            verify_user_token(f"Bearer {token}")
        self.assertEqual(fetch.call_count, 1)

    def test_unknown_kid_refreshes_cache_for_key_rotation(self):
        old_token = _token()
        new_kid = "test-key-2"
        new_private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        old_jwks = {KID: PRIVATE_KEY.public_key()}
        rotated_jwks = {**old_jwks, new_kid: new_private_key.public_key()}

        with patch("app.auth._fetch_jwks", return_value=old_jwks):
            verify_user_token(f"Bearer {old_token}")

        new_token = _token(kid=new_kid, private_key=new_private_key)
        with patch("app.auth._fetch_jwks", return_value=rotated_jwks) as fetch:
            principal = verify_jwt(new_token)
        self.assertEqual(principal["uid"], "42")
        self.assertEqual(fetch.call_count, 1)

        with patch("app.auth._fetch_jwks", return_value=rotated_jwks) as fetch:
            verify_user_token(f"Bearer {old_token}")
        self.assertEqual(fetch.call_count, 0)


class OperatorContextTest(unittest.TestCase):
    def setUp(self):
        auth.reset_jwks_cache()
        self.jwks = {KID: PRIVATE_KEY.public_key()}

    def test_local_header_mode_accepts_operations_role(self):
        with (
            patch.object(settings, "ops_auth_mode", "local_header"),
            patch.object(settings, "app_env", "local"),
        ):
            context = get_operator_context("operations", None)
        self.assertEqual(
            context, OperatorContext(actor_id="operations", actor_name=None)
        )

    def test_local_header_mode_rejects_other_roles(self):
        with (
            patch.object(settings, "ops_auth_mode", "local_header"),
            patch.object(settings, "app_env", "local"),
            self.assertRaises(HTTPException) as error,
        ):
            get_operator_context("viewer", None)
        self.assertEqual(error.exception.status_code, 403)

    def test_local_header_mode_rejects_missing_header(self):
        with (
            patch.object(settings, "ops_auth_mode", "local_header"),
            patch.object(settings, "app_env", "local"),
            self.assertRaises(HTTPException) as error,
        ):
            get_operator_context(None, None)
        self.assertEqual(error.exception.status_code, 403)

    def test_jwt_mode_uses_verified_actor_claims(self):
        with (
            patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            patch("app.auth._fetch_jwks", return_value=self.jwks),
        ):
            context = get_operator_context(
                None, f"Bearer {_token(_claims(roles=['supervisor']))}"
            )
        self.assertEqual(context, OperatorContext(actor_id="42", actor_name="qa.user"))

    def test_jwt_mode_accepts_each_operator_role(self):
        for role in ("manager", "supervisor", "administrator"):
            with self.subTest(role=role):
                auth.reset_jwks_cache()
                with (
                    patch.object(settings, "ops_auth_mode", "oms1_jwt"),
                    patch("app.auth._fetch_jwks", return_value=self.jwks),
                ):
                    context = get_operator_context(
                        None, f"Bearer {_token(_claims(roles=[role]))}"
                    )
                self.assertEqual(context.actor_id, "42")

    def test_jwt_mode_rejects_user_without_operator_role(self):
        with (
            patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            patch("app.auth._fetch_jwks", return_value=self.jwks),
            self.assertRaises(HTTPException) as error,
        ):
            get_operator_context(
                None, f"Bearer {_token(_claims(roles=['external_user']))}"
            )
        self.assertEqual(error.exception.status_code, 403)
        self.assertEqual(error.exception.detail["code"], "operator_role_required")

    def test_jwt_mode_rejects_missing_token(self):
        with (
            patch.object(settings, "ops_auth_mode", "oms1_jwt"),
            self.assertRaises(HTTPException) as error,
        ):
            get_operator_context(None, None)
        self.assertEqual(error.exception.status_code, 401)


class OpsAuthSettingsTest(unittest.TestCase):
    def test_local_environment_allows_local_header_mode(self):
        loaded = Settings(app_env="local", ops_auth_mode="local_header")
        self.assertEqual(loaded.ops_auth_mode, "local_header")

    def test_non_local_environment_rejects_local_header_mode(self):
        for app_env in ("staging", "production"):
            with self.subTest(app_env=app_env), self.assertRaises(ValidationError):
                Settings(app_env=app_env, ops_auth_mode="local_header")

    def test_non_local_environment_allows_jwt_mode(self):
        loaded = Settings(
            app_env="production",
            ops_auth_mode="oms1_jwt",
            notification_encryption_key="MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
        )
        self.assertEqual(loaded.ops_auth_mode, "oms1_jwt")

    def test_production_requires_notification_encryption_key(self):
        with self.assertRaises(ValidationError):
            Settings(
                app_env="production",
                ops_auth_mode="oms1_jwt",
                notification_encryption_key="",
            )

    def test_local_environment_allows_jwt_mode(self):
        loaded = Settings(app_env="local", ops_auth_mode="oms1_jwt")
        self.assertEqual(loaded.ops_auth_mode, "oms1_jwt")

    def test_unknown_non_local_environment_still_gates_local_header(self):
        loaded = Settings(app_env="kind", ops_auth_mode="oms1_jwt")
        self.assertEqual(loaded.app_env, "kind")
        with self.assertRaises(ValidationError):
            Settings(app_env="kind", ops_auth_mode="local_header")

    def test_unknown_auth_mode_is_rejected(self):
        with self.assertRaises(ValidationError):
            Settings(app_env="local", ops_auth_mode="disabled")


if __name__ == "__main__":
    unittest.main()
