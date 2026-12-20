from __future__ import annotations

import base64
import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import Annotated, Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from fastapi import Depends, Header, HTTPException, status

from app.settings import settings

logger = logging.getLogger(__name__)

JWT_ISSUER = "urn:it-spectr:oms1"
JWT_AUDIENCE = "oms-api"
USER_TOKEN_TYPE = "user"
OPERATOR_ROLES = frozenset({"manager", "supervisor", "administrator"})
LOCAL_OPERATIONS_ROLE = "operations"

_INVALID_TOKEN_MESSAGE = "Token is invalid"
_AUTH_KEYS_UNAVAILABLE_MESSAGE = "Authorization keys are unavailable"


class InvalidToken(Exception):
    pass


class AuthKeysUnavailable(Exception):
    pass


OFFER_NOTIFICATIONS_CONSENT = "offer_notifications"


@dataclass(frozen=True)
class OperatorContext:
    actor_id: str
    actor_name: str | None


@dataclass(frozen=True)
class OperatorAccess:
    context: OperatorContext
    roles: frozenset[str]


@dataclass(frozen=True)
class PerformerContext:
    person_id: int
    consents: frozenset[str]

    @property
    def has_offer_notifications_consent(self) -> bool:
        return OFFER_NOTIFICATIONS_CONSENT in self.consents


def _base64url_decode(value: str) -> bytes:
    padding_length = -len(value) % 4
    return base64.urlsafe_b64decode(value + "=" * padding_length)


def _public_key_from_jwk(jwk: dict[str, Any]) -> rsa.RSAPublicKey | None:
    if jwk.get("kty") != "RSA":
        return None
    if jwk.get("use") not in (None, "sig"):
        return None
    if jwk.get("alg") not in (None, "RS256"):
        return None
    modulus = jwk.get("n")
    exponent = jwk.get("e")
    if not isinstance(modulus, str) or not isinstance(exponent, str):
        return None
    return rsa.RSAPublicNumbers(
        int.from_bytes(_base64url_decode(exponent), "big"),
        int.from_bytes(_base64url_decode(modulus), "big"),
    ).public_key()


def _fetch_jwks(url: str) -> dict[str, rsa.RSAPublicKey]:
    request = Request(url, headers={"Accept": "application/json"}, method="GET")
    try:
        with urlopen(request, timeout=settings.jwks_timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        raise AuthKeysUnavailable("JWKS endpoint is unavailable") from exc

    keys: dict[str, rsa.RSAPublicKey] = {}
    for jwk in payload.get("keys", []) if isinstance(payload, dict) else []:
        if not isinstance(jwk, dict):
            continue
        kid = jwk.get("kid")
        if not isinstance(kid, str) or not kid:
            continue
        try:
            public_key = _public_key_from_jwk(jwk)
        except (ValueError, TypeError, InvalidSignature):
            logger.warning("Skipping malformed JWKS key", extra={"kid": kid})
            continue
        if public_key is not None:
            keys[kid] = public_key
    if not keys:
        raise AuthKeysUnavailable("JWKS endpoint returned no usable keys")
    return keys


class JwksCache:
    """Thread-safe JWKS cache with refresh on expiry and key rotation by ``kid``."""

    def __init__(
        self,
        url: str,
        *,
        ttl_seconds: int,
        failure_backoff_seconds: int,
    ) -> None:
        self._url = url
        self._ttl_seconds = ttl_seconds
        self._failure_backoff_seconds = failure_backoff_seconds
        self._lock = threading.Lock()
        self._keys: dict[str, rsa.RSAPublicKey] = {}
        self._expires_at = 0.0
        self._retry_after = 0.0

    def reset(self) -> None:
        with self._lock:
            self._keys = {}
            self._expires_at = 0.0
            self._retry_after = 0.0

    def get_key(self, kid: str) -> rsa.RSAPublicKey | None:
        now = time.monotonic()
        with self._lock:
            if self._keys and now < self._expires_at and kid in self._keys:
                return self._keys[kid]

            if now < self._retry_after:
                if self._keys:
                    return self._keys.get(kid)
                raise AuthKeysUnavailable("JWKS endpoint is unavailable")

            try:
                keys = _fetch_jwks(self._url)
            except AuthKeysUnavailable:
                self._retry_after = now + self._failure_backoff_seconds
                if self._keys:
                    return self._keys.get(kid)
                raise

            self._keys = keys
            self._expires_at = now + self._ttl_seconds
            self._retry_after = 0.0
            return self._keys.get(kid)


_jwks_cache = JwksCache(
    settings.oms1_jwks_url,
    ttl_seconds=settings.jwks_cache_ttl_seconds,
    failure_backoff_seconds=settings.jwks_failure_backoff_seconds,
)


def reset_jwks_cache() -> None:
    _jwks_cache.reset()


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail={"code": "invalid_token", "message": _INVALID_TOKEN_MESSAGE},
    )


def _auth_keys_unavailable() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={
            "code": "auth_keys_unavailable",
            "message": _AUTH_KEYS_UNAVAILABLE_MESSAGE,
        },
    )


def _decode_segment(segment: str) -> dict[str, Any]:
    try:
        value = json.loads(_base64url_decode(segment).decode("utf-8"))
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidToken("Malformed token segment") from exc
    if not isinstance(value, dict):
        raise InvalidToken("Malformed token segment")
    return value


def _audience_matches(audience: Any) -> bool:
    if isinstance(audience, str):
        return audience == JWT_AUDIENCE
    if isinstance(audience, list):
        return JWT_AUDIENCE in audience
    return False


def _validate_claims(claims: dict[str, Any]) -> dict[str, Any]:
    if claims.get("iss") != JWT_ISSUER:
        raise InvalidToken("Unexpected issuer")
    if not _audience_matches(claims.get("aud")):
        raise InvalidToken("Unexpected audience")
    if claims.get("typ") != USER_TOKEN_TYPE:
        raise InvalidToken("A user token is required")

    expires_at = claims.get("exp")
    if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
        raise InvalidToken("Missing expiry")
    if expires_at <= time.time():
        raise InvalidToken("Token has expired")

    uid = claims.get("uid")
    if not isinstance(uid, str) or not uid.strip():
        raise InvalidToken("Missing user id")

    return claims


def _bearer_token(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise _unauthorized()
    token = authorization.removeprefix("Bearer ").strip()
    if not token:
        raise _unauthorized()
    return token


def verify_jwt(token: str) -> dict[str, Any]:
    parts = token.split(".")
    if len(parts) != 3:
        raise _unauthorized()

    try:
        header = _decode_segment(parts[0])
    except InvalidToken as exc:
        raise _unauthorized() from exc
    if header.get("alg") != "RS256":
        raise _unauthorized()
    kid = header.get("kid")
    if not isinstance(kid, str) or not kid:
        raise _unauthorized()

    try:
        public_key = _jwks_cache.get_key(kid)
    except AuthKeysUnavailable as exc:
        logger.warning("JWKS source is unavailable and the cache is cold")
        raise _auth_keys_unavailable() from exc

    if public_key is None:
        raise _unauthorized()

    try:
        signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
    except UnicodeEncodeError as exc:
        raise _unauthorized() from exc
    try:
        signature = _base64url_decode(parts[2])
    except ValueError as exc:
        raise _unauthorized() from exc

    try:
        public_key.verify(signature, signing_input, padding.PKCS1v15(), hashes.SHA256())
    except InvalidSignature as exc:
        raise _unauthorized() from exc

    try:
        return _validate_claims(_decode_segment(parts[1]))
    except InvalidToken as exc:
        raise _unauthorized() from exc


def verify_user_token(
    authorization: Annotated[str | None, Header()] = None,
) -> dict[str, Any]:
    return verify_jwt(_bearer_token(authorization))


def _performer_not_linked() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail={
            "code": "performer_account_not_linked",
            "message": "Performer account is not linked to a person",
        },
    )


def performer_context_from_claims(claims: dict[str, Any]) -> PerformerContext:
    raw_person_id = claims.get("person_id")
    if not isinstance(raw_person_id, str):
        raise _performer_not_linked()
    candidate = raw_person_id.strip()
    if not candidate.isdigit():
        raise _performer_not_linked()
    try:
        person_id = int(candidate)
    except ValueError as exc:
        raise _performer_not_linked() from exc
    if person_id <= 0:
        raise _performer_not_linked()
    raw_consents = claims.get("consents")
    if isinstance(raw_consents, list):
        consents = frozenset(item for item in raw_consents if isinstance(item, str))
    else:
        consents = frozenset()
    return PerformerContext(person_id=person_id, consents=consents)


def get_performer_context(
    authorization: Annotated[str | None, Header()] = None,
) -> PerformerContext:
    claims = verify_jwt(_bearer_token(authorization))
    return performer_context_from_claims(claims)


def require_offer_notifications_consent(
    performer: Annotated[PerformerContext, Depends(get_performer_context)],
) -> PerformerContext:
    if not performer.has_offer_notifications_consent:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "consent_required",
                "message": "offer_notifications consent is required",
            },
        )
    return performer


def _operator_roles(claims: dict[str, Any]) -> set[str]:
    roles = claims.get("roles")
    if not isinstance(roles, list):
        return set()
    return {role for role in roles if isinstance(role, str)}


def resolve_operator_access(
    x_operational_role: Annotated[str | None, Header()] = None,
    authorization: Annotated[str | None, Header()] = None,
) -> OperatorAccess:
    if settings.ops_auth_mode == "local_header":
        if settings.app_env != "local":
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={
                    "code": "configuration_error",
                    "message": "Local header mode is disabled",
                },
            )
        if x_operational_role != LOCAL_OPERATIONS_ROLE:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail={
                    "code": "operator_role_required",
                    "message": "Operations role is required",
                },
            )
        return OperatorAccess(
            context=OperatorContext(actor_id=LOCAL_OPERATIONS_ROLE, actor_name=None),
            roles=frozenset(OPERATOR_ROLES),
        )

    if settings.ops_auth_mode == "oms1_jwt":
        principal = verify_jwt(_bearer_token(authorization))
        actor_id = str(principal["uid"])
        actor_name = principal.get("sub")
        return OperatorAccess(
            context=OperatorContext(
                actor_id=actor_id,
                actor_name=actor_name if isinstance(actor_name, str) else None,
            ),
            roles=frozenset(_operator_roles(principal)),
        )

    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={"code": "configuration_error", "message": "Unsupported OPS_AUTH_MODE"},
    )


def get_operator_access(
    x_operational_role: Annotated[str | None, Header()] = None,
    authorization: Annotated[str | None, Header()] = None,
) -> OperatorAccess:
    access = resolve_operator_access(x_operational_role, authorization)
    if not OPERATOR_ROLES.intersection(access.roles):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "operator_role_required",
                "message": "Operator role is required",
            },
        )
    return access


def get_administrator_access(
    x_operational_role: Annotated[str | None, Header()] = None,
    authorization: Annotated[str | None, Header()] = None,
) -> OperatorAccess:
    access = resolve_operator_access(x_operational_role, authorization)
    if "administrator" not in access.roles:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "administrator_role_required",
                "message": "Administrator role is required",
            },
        )
    return access


def get_operator_context(
    x_operational_role: Annotated[str | None, Header()] = None,
    authorization: Annotated[str | None, Header()] = None,
) -> OperatorContext:
    return get_operator_access(x_operational_role, authorization).context
