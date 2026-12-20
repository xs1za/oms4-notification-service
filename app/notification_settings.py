from __future__ import annotations

import logging
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator
from urllib.parse import urlsplit

import psycopg
from prometheus_client import Counter, Gauge
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.audit import build_notification_settings_audit_event, record_audit_event
from app.problem_events import METRICS_REGISTRY
from app.settings import settings

logger = logging.getLogger(__name__)

MIGRATION_PATH = Path(__file__).with_name("migrations") / "005_notification_settings.sql"

APPLY_MODE_RUNTIME = "runtime"
APPLY_MODE_NEXT_RUN = "next_run"
APPLY_MODE_KUBERNETES_MANIFEST = "kubernetes_manifest"
APPLY_MODE_SECRET_RESTART = "secret_restart"

APPLY_COMMENTS = {
    APPLY_MODE_RUNTIME: (
        "Применяется к новым операциям в течение 30 секунд без перезапуска OMS4"
    ),
    APPLY_MODE_NEXT_RUN: (
        "Применяется при следующем запуске CronJob; перезапуск OMS4 не требуется"
    ),
    APPLY_MODE_KUBERNETES_MANIFEST: (
        "Меняется в CronJob oms4-channel-stats-recalc через kubectl apply; "
        "API только показывает значение"
    ),
    APPLY_MODE_SECRET_RESTART: (
        "Хранится в Secret oms4-secret; измените Secret и перезапустите pod OMS4"
    ),
}

notification_settings_patch_total = Counter(
    "oms4_notification_settings_patch_total",
    "Notification settings PATCH attempts by result.",
    ["result"],
    registry=METRICS_REGISTRY,
)
notification_settings_cache_age_seconds = Gauge(
    "oms4_notification_settings_cache_age_seconds",
    "Age in seconds of the in-process notification settings overrides cache.",
    registry=METRICS_REGISTRY,
)
notification_settings_invalid_override_total = Counter(
    "oms4_notification_settings_invalid_override_total",
    "Stored notification setting overrides ignored because they are invalid.",
    ["key"],
    registry=METRICS_REGISTRY,
)


@dataclass(frozen=True)
class NotificationSetting:
    key: str
    type: str
    editable: bool
    secret: bool
    apply_mode: str
    settings_attr: str
    default: Any
    constraints: dict[str, Any] | None = None
    secret_attrs: tuple[str, ...] = ()

    @property
    def apply_comment(self) -> str:
        return APPLY_COMMENTS[self.apply_mode]


def _setting(
    key: str,
    *,
    type: str,
    editable: bool,
    apply_mode: str,
    settings_attr: str,
    default: Any,
    constraints: dict[str, Any] | None = None,
    secret: bool = False,
    secret_attrs: tuple[str, ...] = (),
) -> NotificationSetting:
    return NotificationSetting(
        key=key,
        type=type,
        editable=editable,
        secret=secret,
        apply_mode=apply_mode,
        settings_attr=settings_attr,
        default=default,
        constraints=constraints,
        secret_attrs=secret_attrs,
    )


int_constraints = lambda minimum, maximum: {"min": minimum, "max": maximum}  # noqa: E731

STRING_CONSTRAINTS = {"min_length": 1, "max_length": 64}
URL_CONSTRAINTS = {
    "format": "uri",
    "schemes": ["http", "https"],
    "allow_trailing_slash": False,
}

# Stable API order: editable runtime settings, next_run settings, the
# read-only CronJob schedule, then read-only secrets.
SETTINGS_REGISTRY: tuple[NotificationSetting, ...] = (
    _setting(
        "NOTIFICATION_STATS_MIN_SAMPLE",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_stats_min_sample",
        default=3,
        constraints=int_constraints(1, 100),
    ),
    _setting(
        "NOTIFICATION_MAX_ACTIVE_ATTEMPTS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_max_active_attempts",
        default=2,
        constraints=int_constraints(1, 2),
    ),
    _setting(
        "NOTIFICATION_MAX_SEND_ATTEMPTS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_max_send_attempts",
        default=2,
        constraints=int_constraints(1, 5),
    ),
    _setting(
        "NOTIFICATION_SEND_LEASE_SECONDS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_send_lease_seconds",
        default=60,
        constraints=int_constraints(30, 3600),
    ),
    _setting(
        "NOTIFICATION_ATTRIBUTION_GRACE_SECONDS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_attribution_grace_seconds",
        default=300,
        constraints=int_constraints(0, 86400),
    ),
    _setting(
        "TELEGRAM_LINK_TTL_SECONDS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="telegram_link_ttl_seconds",
        default=900,
        constraints=int_constraints(60, 86400),
    ),
    _setting(
        "TELEGRAM_WEBHOOK_MAX_ATTEMPTS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="telegram_webhook_max_attempts",
        default=5,
        constraints=int_constraints(1, 20),
    ),
    _setting(
        "TELEGRAM_BOT_USERNAME",
        type="string",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="telegram_bot_username",
        default="oms_offer_bot",
        constraints=dict(STRING_CONSTRAINTS),
    ),
    _setting(
        "OFFER_LINK_BASE_URL",
        type="string",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="offer_link_base_url",
        default="https://api.oms.test",
        constraints=dict(URL_CONSTRAINTS),
    ),
    _setting(
        "OFFER_LINK_RATE_LIMIT_PER_MINUTE",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="offer_link_rate_limit_per_minute",
        default=60,
        constraints=int_constraints(1, 10000),
    ),
    _setting(
        "OFFER_URL_RETENTION_DAYS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="offer_url_retention_days",
        default=7,
        constraints=int_constraints(1, 365),
    ),
    _setting(
        "NOTIFICATION_PROVIDER_MAX_RETRIES",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_provider_max_retries",
        default=1,
        constraints=int_constraints(0, 5),
    ),
    _setting(
        "NOTIFICATION_PROVIDER_RETRY_DELAY_MS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_RUNTIME,
        settings_attr="notification_provider_retry_delay_ms",
        default=30000,
        constraints=int_constraints(0, 600000),
    ),
    _setting(
        "NOTIFICATION_STATS_WINDOW_DAYS",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_NEXT_RUN,
        settings_attr="notification_stats_window_days",
        default=90,
        constraints=int_constraints(1, 365),
    ),
    _setting(
        "NOTIFICATION_STATS_RECALC_BATCH",
        type="integer",
        editable=True,
        apply_mode=APPLY_MODE_NEXT_RUN,
        settings_attr="notification_stats_recalc_batch",
        default=100,
        constraints=int_constraints(1, 1000),
    ),
    _setting(
        "NOTIFICATION_STATS_RECALC_SCHEDULE",
        type="cron",
        editable=False,
        apply_mode=APPLY_MODE_KUBERNETES_MANIFEST,
        settings_attr="notification_stats_recalc_schedule",
        default="0 4 * * *",
    ),
    _setting(
        "TELEGRAM_WEBHOOK_PATH_SECRET",
        type="secret",
        editable=False,
        apply_mode=APPLY_MODE_SECRET_RESTART,
        settings_attr="telegram_webhook_path_secret",
        default="",
        secret=True,
        secret_attrs=("telegram_webhook_path_secret", "telegram_webhook_secret"),
    ),
    _setting(
        "TELEGRAM_BOT_TOKEN",
        type="secret",
        editable=False,
        apply_mode=APPLY_MODE_SECRET_RESTART,
        settings_attr="telegram_bot_token",
        default="",
        secret=True,
    ),
    _setting(
        "NOTIFICATION_ENCRYPTION_KEY",
        type="secret",
        editable=False,
        apply_mode=APPLY_MODE_SECRET_RESTART,
        settings_attr="notification_encryption_key",
        default="",
        secret=True,
    ),
    _setting(
        "OFFER_URL_ENCRYPTION_KEY",
        type="secret",
        editable=False,
        apply_mode=APPLY_MODE_SECRET_RESTART,
        settings_attr="offer_url_encryption_key",
        default="",
        secret=True,
    ),
)

SETTINGS_BY_KEY: dict[str, NotificationSetting] = {
    item.key: item for item in SETTINGS_REGISTRY
}
NOTIFICATION_SETTINGS_REGISTRY = SETTINGS_REGISTRY


class NotificationSettingsError(Exception):
    status_code = 422

    def __init__(
        self,
        code: str,
        message: str,
        *,
        field: str | None = None,
        status_code: int | None = None,
    ) -> None:
        self.code = code
        self.message = message
        self.field = field
        if status_code is not None:
            self.status_code = status_code
        super().__init__(message)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@contextmanager
def _connection() -> Iterator[psycopg.Connection]:
    with psycopg.connect(settings.database_url, row_factory=dict_row) as connection:
        yield connection


class NotificationSettingsStorage:
    @staticmethod
    @contextmanager
    def connection() -> Iterator[psycopg.Connection]:
        with _connection() as connection:
            yield connection

    def migrate(self) -> None:
        with self.connection() as connection:
            with connection.transaction():
                connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('oms4.notification_settings.migrate'))"
                )
                connection.execute(MIGRATION_PATH.read_text(encoding="utf-8"))

    def fetch_overrides(self) -> list[dict[str, Any]]:
        with self.connection() as connection:
            rows = connection.execute(
                """
                SELECT key, value, updated_at, updated_by_user_id, updated_by_user_name
                FROM notification_settings
                """
            ).fetchall()
        return [dict(row) for row in rows]


notification_settings_storage = NotificationSettingsStorage()


def migrate_notification_settings() -> None:
    notification_settings_storage.migrate()


_clock: Callable[[], float] = time.monotonic
_cache_lock = threading.RLock()
_override_cache: dict[str, dict[str, Any]] | None = None
_cache_loaded_at: float | None = None


def set_clock(clock: Callable[[], float]) -> None:
    """Inject a monotonic clock for cache TTL tests and reset cached state."""
    global _clock
    with _cache_lock:
        _clock = clock
        _reset_cache_locked()


def reset_clock() -> None:
    global _clock
    with _cache_lock:
        _clock = time.monotonic
        _reset_cache_locked()


def _reset_cache_locked() -> None:
    global _override_cache, _cache_loaded_at
    _override_cache = None
    _cache_loaded_at = None


def reset_cache() -> None:
    with _cache_lock:
        _reset_cache_locked()


invalidate_cache = reset_cache


def _cache_ttl_seconds() -> float:
    try:
        return float(max(0, int(settings.notification_settings_cache_ttl_seconds)))
    except (TypeError, ValueError):
        return 30.0


def _load_overrides(*, force: bool = False) -> dict[str, dict[str, Any]]:
    global _override_cache, _cache_loaded_at
    with _cache_lock:
        now = _clock()
        ttl = _cache_ttl_seconds()
        if (
            not force
            and _override_cache is not None
            and _cache_loaded_at is not None
            and ttl > 0
            and (now - _cache_loaded_at) < ttl
        ):
            return _override_cache
        try:
            rows = notification_settings_storage.fetch_overrides()
        except Exception:
            logger.exception("Failed to load notification settings overrides")
            raise
        loaded = {
            str(row["key"]): {
                "key": str(row["key"]),
                "value": row.get("value"),
                "updated_at": row.get("updated_at"),
                "updated_by_user_id": row.get("updated_by_user_id"),
                "updated_by_user_name": row.get("updated_by_user_name"),
            }
            for row in rows
        }
        _override_cache = loaded
        _cache_loaded_at = now
        return loaded


def _force_reload_overrides() -> dict[str, dict[str, Any]]:
    return _load_overrides(force=True)


def cache_age_seconds() -> float:
    with _cache_lock:
        if _cache_loaded_at is None:
            return 0.0
        return max(0.0, float(_clock() - _cache_loaded_at))


def refresh_cache_age_metrics() -> None:
    notification_settings_cache_age_seconds.set(cache_age_seconds())


def _base_value(descriptor: NotificationSetting) -> Any:
    if descriptor.secret and descriptor.secret_attrs:
        for attr in descriptor.secret_attrs:
            value = getattr(settings, attr, None)
            if isinstance(value, str) and value.strip():
                return value
        first = getattr(settings, descriptor.secret_attrs[0], None)
        return first if first is not None else descriptor.default
    value = getattr(settings, descriptor.settings_attr, None)
    return descriptor.default if value is None else value


def _configured(descriptor: NotificationSetting) -> bool:
    value = _base_value(descriptor)
    return isinstance(value, str) and bool(value.strip())


def _is_valid_integer(descriptor: NotificationSetting, value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, int):
        return False
    constraints = descriptor.constraints or {}
    minimum = constraints.get("min")
    maximum = constraints.get("max")
    if minimum is not None and value < int(minimum):
        return False
    if maximum is not None and value > int(maximum):
        return False
    return True


def _is_valid_string(descriptor: NotificationSetting, value: Any) -> bool:
    if not isinstance(value, str):
        return False
    constraints = descriptor.constraints or {}
    minimum = int(constraints.get("min_length", 1))
    maximum = constraints.get("max_length")
    if len(value) < minimum:
        return False
    if maximum is not None and len(value) > int(maximum):
        return False
    if not value.strip() or value != value.strip():
        return False
    if constraints.get("format") == "uri":
        if value.endswith("/"):
            return False
        try:
            parts = urlsplit(value)
        except ValueError:
            return False
        if parts.scheme not in set(constraints.get("schemes", ["http", "https"])):
            return False
        if not parts.netloc:
            return False
    return True


def _is_valid_value(descriptor: NotificationSetting, value: Any) -> bool:
    if descriptor.secret or descriptor.type == "cron":
        return False
    if descriptor.type == "integer":
        return _is_valid_integer(descriptor, value)
    if descriptor.type == "string":
        return _is_valid_string(descriptor, value)
    return False


def _invalid_override(descriptor: NotificationSetting, row: dict[str, Any]) -> None:
    logger.warning(
        "Ignoring invalid stored notification setting override",
        extra={
            "setting_key": descriptor.key,
            "updated_by": row.get("updated_by_user_id"),
        },
    )
    notification_settings_invalid_override_total.labels(key=descriptor.key).inc()


def _effective_value(
    descriptor: NotificationSetting,
    overrides: dict[str, dict[str, Any]],
    *,
    log_invalid: bool = True,
) -> tuple[Any, bool, dict[str, Any] | None]:
    row = overrides.get(descriptor.key)
    if row is not None and _is_valid_value(descriptor, row.get("value")):
        return row["value"], True, row
    if row is not None and log_invalid:
        _invalid_override(descriptor, row)
    return _base_value(descriptor), False, row


def get_notification_setting(key: str) -> Any:
    """Return the effective value for a notification setting key."""
    descriptor = SETTINGS_BY_KEY.get(key)
    if descriptor is None:
        raise KeyError(key)
    if descriptor.secret:
        return _base_value(descriptor)
    overrides = _load_overrides()
    value, _source_override, _row = _effective_value(descriptor, overrides)
    return value


def get_notification_setting_int(key: str) -> int:
    return int(get_notification_setting(key))


def get_notification_setting_str(key: str) -> str:
    return str(get_notification_setting(key))


def _item_from_descriptor(
    descriptor: NotificationSetting,
    overrides: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    if descriptor.secret:
        return {
            "key": descriptor.key,
            "value": None,
            "configured": _configured(descriptor),
            "type": descriptor.type,
            "editable": False,
            "apply_mode": descriptor.apply_mode,
            "apply_comment": descriptor.apply_comment,
        }
    base = _base_value(descriptor)
    if not descriptor.editable:
        item: dict[str, Any] = {
            "key": descriptor.key,
            "value": base,
            "default_value": base,
            "type": descriptor.type,
            "editable": False,
            "source": "default",
            "apply_mode": descriptor.apply_mode,
            "apply_comment": descriptor.apply_comment,
        }
        return item

    value, source_override, row = _effective_value(descriptor, overrides)
    updated_at = (
        row.get("updated_at") if source_override and row is not None else None
    )
    updated_by = None
    if source_override and row is not None:
        updated_by = row.get("updated_by_user_name") or row.get("updated_by_user_id")
    return {
        "key": descriptor.key,
        "value": value,
        "default_value": base,
        "type": descriptor.type,
        "editable": True,
        "source": "override" if source_override else "default",
        "apply_mode": descriptor.apply_mode,
        "apply_comment": descriptor.apply_comment,
        "constraints": dict(descriptor.constraints or {}),
        "updated_at": _utc_iso(updated_at),
        "updated_by": updated_by,
    }


def get_notification_settings() -> dict[str, Any]:
    overrides = _load_overrides()
    return {
        "items": [
            _item_from_descriptor(descriptor, overrides)
            for descriptor in SETTINGS_REGISTRY
        ]
    }


def _raise_patch_error(
    code: str,
    message: str,
    *,
    field: str | None = None,
) -> None:
    notification_settings_patch_total.labels(result=code).inc()
    raise NotificationSettingsError(code, message, field=field)


def _validate_patch(
    payload: Any,
) -> dict[str, tuple[NotificationSetting, Any]]:
    if payload is None or payload == {}:
        _raise_patch_error("empty_patch", "PATCH body must not be empty")
    if not isinstance(payload, dict):
        _raise_patch_error(
            "invalid_setting",
            "PATCH body must be a JSON object",
            field="body",
        )
    validated: dict[str, tuple[NotificationSetting, Any]] = {}
    for key, value in payload.items():
        if not isinstance(key, str):
            _raise_patch_error(
                "invalid_setting",
                "Setting key must be a string",
                field="key",
            )
        descriptor = SETTINGS_BY_KEY.get(key)
        if descriptor is None:
            _raise_patch_error(
                "unknown_setting",
                f"Unknown notification setting: {key}",
            )
        if not descriptor.editable or descriptor.secret:
            _raise_patch_error(
                "setting_not_editable",
                f"Notification setting is not editable: {key}",
            )
        if value is not None and not _is_valid_value(descriptor, value):
            constraints = descriptor.constraints or {}
            if descriptor.type == "integer":
                expected = (
                    f"an integer between {constraints.get('min')} and "
                    f"{constraints.get('max')}"
                )
            elif constraints.get("format") == "uri":
                expected = "an absolute http/https URL without a trailing slash"
            else:
                expected = (
                    f"a non-empty string of 1..{constraints.get('max_length')} characters"
                )
            _raise_patch_error(
                "invalid_setting",
                f"Invalid value for {key}: expected {expected}",
                field=key,
            )
        validated[key] = (descriptor, value)
    return validated


def _effective_old_value(
    descriptor: NotificationSetting,
    overrides: dict[str, dict[str, Any]],
) -> tuple[Any, str]:
    value, source_override, _row = _effective_value(
        descriptor, overrides, log_invalid=False
    )
    return value, "override" if source_override else "default"


def patch_notification_settings(
    payload: Any,
    *,
    actor_id: str,
    actor_name: str | None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    validated = _validate_patch(payload)
    now = _utcnow()
    try:
        with _connection() as connection:
            with connection.transaction():
                connection.execute(
                    "SELECT pg_advisory_xact_lock(hashtext('oms4.notification_settings.patch'))"
                )
                keys = list(validated)
                rows = connection.execute(
                    """
                    SELECT key, value, updated_at, updated_by_user_id, updated_by_user_name
                    FROM notification_settings
                    WHERE key = ANY(%s)
                    FOR UPDATE
                    """,
                    (keys,),
                ).fetchall()
                existing = {
                    str(row["key"]): {
                        "key": str(row["key"]),
                        "value": row.get("value"),
                        "updated_at": row.get("updated_at"),
                        "updated_by_user_id": row.get("updated_by_user_id"),
                        "updated_by_user_name": row.get("updated_by_user_name"),
                    }
                    for row in rows
                }
                changes: list[dict[str, Any]] = []
                changed_keys: list[str] = []
                for key, (descriptor, value) in validated.items():
                    old_row = existing.get(key)
                    old_effective, old_source = _effective_old_value(
                        descriptor, existing
                    )
                    if value is None:
                        if old_row is not None:
                            connection.execute(
                                "DELETE FROM notification_settings WHERE key = %s",
                                (key,),
                            )
                        new_effective = _base_value(descriptor)
                        new_source = "default"
                    else:
                        connection.execute(
                            """
                            INSERT INTO notification_settings (
                                key, value, updated_at, updated_by_user_id, updated_by_user_name
                            ) VALUES (%s, %s, now(), %s, %s)
                            ON CONFLICT (key) DO UPDATE
                            SET value = EXCLUDED.value,
                                updated_at = now(),
                                updated_by_user_id = EXCLUDED.updated_by_user_id,
                                updated_by_user_name = EXCLUDED.updated_by_user_name
                            """,
                            (
                                key,
                                Jsonb(value),
                                actor_id,
                                actor_name,
                            ),
                        )
                        new_effective = value
                        new_source = "override"
                    old_value_exists = old_row is not None
                    old_valid_override = old_value_exists and _is_valid_value(
                        descriptor, old_row.get("value")
                    )
                    state_changed = (
                        (value is None and old_row is not None)
                        or (value is not None and not old_valid_override)
                        or (
                            value is not None
                            and old_valid_override
                            and old_row.get("value") != value
                        )
                    )
                    if state_changed:
                        changed_keys.append(key)
                    changes.append(
                        {
                            "key": key,
                            "old_value": old_effective,
                            "new_value": new_effective,
                            "old_source": old_source,
                            "new_source": new_source,
                        }
                    )
                event = build_notification_settings_audit_event(
                    service=settings.service_name,
                    actor_id=actor_id,
                    actor_name=actor_name,
                    trace_id=trace_id,
                    occurred_at=now,
                    requested_keys=list(validated),
                    changed_keys=changed_keys,
                    changes=changes,
                )
                record_audit_event(connection, event)
    except NotificationSettingsError:
        raise
    except Exception:
        notification_settings_patch_total.labels(result="error").inc()
        logger.exception("Notification settings PATCH failed")
        raise
    reset_cache()
    notification_settings_patch_total.labels(result="success").inc()
    return get_notification_settings()
