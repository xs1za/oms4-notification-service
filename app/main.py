import json
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Annotated, Any, Literal
from uuid import uuid4

from fastapi import (
    Body,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    status,
)
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, EmailStr

from app.auth import (
    OperatorAccess,
    OperatorContext,
    get_operator_access,
    get_operator_context,
    resolve_operator_access,
    verify_user_token,
)
from app.notification_settings import (
    NotificationSettingsError,
    get_notification_settings,
    migrate_notification_settings,
    notification_settings_patch_total,
    patch_notification_settings,
    refresh_cache_age_metrics,
)
from app.channel_storage import channel_storage
from app.healthcheck.router import router as healthcheck_router
from app.kafka import consume_events, publish_event
from app.logging_config import configure_logging
from app.notification_channels import router as notification_channels_router
from app.notification_storage import notification_storage
from app.offer_delivery import (
    offer_delivery_storage,
    start_offer_consumer,
)
from app.offer_links import router as offer_links_router
from app.performer_consumer import start_performer_consumer
from app.reconciler import run_reconciler
from app.stats import refresh_stats_lag_metrics
from app.telegram_webhook import router as telegram_webhook_router
from app.telegram_webhook import run_webhook_worker
from app.problem_event_store import (
    InvalidCursor,
    ProblemEventNotFound,
    ProblemEventStoreUnavailable,
    problem_event_store,
)
from app.problem_events import (
    METRICS_REGISTRY,
    ActionRejected,
    EventProcessingError,
    get_problem_event,
    list_problem_events,
    mark_shift_event_processed,
    perform_manual_action,
    refresh_problem_event_metrics,
    register_problem_event,
    shift_event_processed,
    trace_id_from_traceparent,
)
from app.rabbitmq import enqueue_email_command
from app.settings import settings

configure_logging()

app = FastAPI(title="OMS4 Notification Service", version="0.2.0", root_path=settings.root_path)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:8088", "http://127.0.0.1:8088"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.include_router(healthcheck_router)
app.include_router(notification_channels_router)
app.include_router(offer_links_router)
app.include_router(telegram_webhook_router)

logger = logging.getLogger(__name__)
shift_status_notification_decisions: list[dict] = []
_shutdown_event = threading.Event()
_background_threads: list[threading.Thread] = []

ProblemEventStatus = Literal[
    "pending",
    "retry_scheduled",
    "retrying",
    "resolved",
    "dlq",
    "ignored",
    "manual_review",
]
ProblemEventErrorType = Literal["technical", "business", "contract"]

NOTIFICATION_SETTINGS_PATCH_OPENAPI: dict[str, Any] = {
    "requestBody": {
        "required": True,
        "content": {
            "application/json": {
                "schema": {
                    "type": "object",
                    "description": (
                        "Map of notification setting keys to new values. "
                        "A null value resets the setting to its default."
                    ),
                    "minProperties": 1,
                    "additionalProperties": {
                        "oneOf": [
                            {"type": "integer"},
                            {"type": "string"},
                            {"type": "null"},
                        ]
                    },
                },
                "example": {
                    "NOTIFICATION_STATS_RECALC_BATCH": 200,
                    "NOTIFICATION_STATS_MIN_SAMPLE": 5,
                },
            }
        },
    }
}


class EmailNotification(BaseModel):
    to: EmailStr
    subject: str
    body: str


class ManualProblemEventAction(BaseModel):
    comment: str | None = None


def get_request_trace_id(traceparent: Annotated[str | None, Header()] = None) -> str:
    return trace_id_from_traceparent(traceparent)


@app.exception_handler(ActionRejected)
def handle_action_rejected(_request: Request, exc: ActionRejected) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": {"code": exc.code, "message": exc.message}},
    )


@app.exception_handler(ProblemEventNotFound)
def handle_problem_event_not_found(_request: Request, _exc: ProblemEventNotFound) -> JSONResponse:
    return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content={"detail": "Problem event not found"})


@app.exception_handler(ProblemEventStoreUnavailable)
def handle_store_unavailable(_request: Request, _exc: ProblemEventStoreUnavailable) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        content={"detail": {"code": "store_unavailable", "message": "Problem event store is unavailable"}},
    )


@app.exception_handler(InvalidCursor)
def handle_invalid_cursor(_request: Request, _exc: InvalidCursor) -> JSONResponse:
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        content={"detail": {"code": "invalid_cursor", "message": "Cursor is invalid"}},
    )


@app.exception_handler(NotificationSettingsError)
def handle_notification_settings_error(
    _request: Request, exc: NotificationSettingsError
) -> JSONResponse:
    detail: dict[str, Any] = {"code": exc.code, "message": exc.message}
    if exc.field is not None:
        detail["field"] = exc.field
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": detail},
    )


@app.exception_handler(Exception)
def handle_unexpected_error(_request: Request, exc: Exception) -> JSONResponse:
    logger.exception("Unhandled problem event API error", exc_info=exc)
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "Internal server error"},
    )


@app.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    refresh_problem_event_metrics()
    channel_storage.refresh_metrics()
    refresh_stats_lag_metrics()
    refresh_cache_age_metrics()
    return Response(content=generate_latest(METRICS_REGISTRY), media_type=CONTENT_TYPE_LATEST)


def shift_status_requires_notification(event: dict) -> bool:
    return event.get("new_status") in {"A30_CHOICE", "A40_EXECUTION", "A80_CLOSED"}


def process_shift_status_changed_event(event: dict) -> None:
    if event.get("event_type") != "operations.shift.status_changed":
        raise EventProcessingError("contract", "unsupported_event_type", "Unsupported event_type")
    if event.get("schema_version") != 1:
        raise EventProcessingError("contract", "unsupported_schema_version", "Unsupported schema_version")
    event_id = event.get("event_id")
    shift_id = event.get("shift_id")
    if not event_id or not shift_id:
        raise EventProcessingError("contract", "required_field_missing", "event_id and shift_id are required")
    if event.get("external_store_id") == "missing":
        raise EventProcessingError("business", "store_not_found", "Store is not registered in platform")
    if event.get("reason") == "force_technical_error":
        raise EventProcessingError("technical", "temporary_dependency_error", "Temporary dependency error")
    if shift_event_processed(event_id):
        logger.info(
            "Skipping duplicate shift status event",
            extra={"event_id": event_id, "correlation_id": event.get("correlation_id"), "shift_id": shift_id},
        )
        return
    notification_required = shift_status_requires_notification(event)
    decision = {
        "event_id": event_id,
        "correlation_id": event.get("correlation_id"),
        "shift_id": shift_id,
        "previous_status": event.get("previous_status"),
        "new_status": event.get("new_status"),
        "reason": event.get("reason"),
        "notification_required": notification_required,
        "decided_at": datetime.now(timezone.utc),
    }
    shift_status_notification_decisions.append(decision)
    mark_shift_event_processed(event_id, shift_id)
    logger.info(
        "Processed shift status notification decision",
        extra={
            "event_id": event_id,
            "correlation_id": event.get("correlation_id"),
            "shift_id": shift_id,
            "notification_required": notification_required,
        },
    )


def handle_shift_status_changed(event: dict, metadata: dict | None = None) -> None:
    try:
        process_shift_status_changed_event(event)
    except EventProcessingError as exc:
        register_problem_event(event, exc, settings.service_name, metadata)


def start_shift_status_consumer(stop_event: threading.Event | None = None) -> None:
    consume_events(
        "operations.shift.status_changed",
        settings.kafka_shift_status_group_id,
        handle_shift_status_changed,
        stop_event=stop_event,
    )


def _run_background(name: str, target, stop_event: threading.Event) -> None:
    try:
        target(stop_event)
    except Exception:  # noqa: BLE001 - keep the API process alive and log the failure.
        logger.exception("Background worker stopped with an error", extra={"worker": name})


def _start_thread(name: str, target, stop_event: threading.Event) -> threading.Thread:
    thread = threading.Thread(
        target=_run_background,
        args=(name, target, stop_event),
        name=name,
        daemon=False,
    )
    thread.start()
    _background_threads.append(thread)
    return thread


@app.on_event("startup")
def start_consumers() -> None:
    notification_storage.migrate()
    problem_event_store.migrate()
    channel_storage.migrate()
    offer_delivery_storage.migrate()
    migrate_notification_settings()
    _background_threads.clear()
    _shutdown_event.clear()
    stop_event = _shutdown_event
    _start_thread(
        "shift-status-consumer",
        lambda stop: start_shift_status_consumer(stop),
        stop_event,
    )
    _start_thread(
        "performer-channels-consumer",
        lambda stop: start_performer_consumer(stop),
        stop_event,
    )
    _start_thread(
        "telegram-webhook-worker",
        lambda stop: run_webhook_worker(stop),
        stop_event,
    )
    _start_thread(
        "offer-delivery-consumer",
        lambda stop: start_offer_consumer(stop),
        stop_event,
    )
    _start_thread(
        "offer-delivery-reconciler",
        lambda stop: run_reconciler(stop),
        stop_event,
    )


@app.on_event("shutdown")
def stop_consumers() -> None:
    _shutdown_event.set()
    deadline = time.monotonic() + 25.0
    for thread in list(_background_threads):
        remaining = max(0.0, deadline - time.monotonic())
        if remaining > 0:
            thread.join(timeout=remaining)
        if thread.is_alive():
            logger.warning("Background worker did not stop before grace timeout", extra={"worker": thread.name})
    _background_threads.clear()


@app.get("/admin/notification-settings")
def get_notification_settings_api(
    _operator: Annotated[OperatorAccess, Depends(get_operator_access)],
) -> dict[str, Any]:
    return get_notification_settings()


def _notification_settings_admin(
    authorization: Annotated[str | None, Header()] = None,
    x_operational_role: Annotated[str | None, Header()] = None,
) -> OperatorAccess:
    try:
        access = resolve_operator_access(x_operational_role, authorization)
    except HTTPException as exc:
        if exc.status_code == status.HTTP_401_UNAUTHORIZED:
            notification_settings_patch_total.labels(result="unauthorized").inc()
        elif exc.status_code == status.HTTP_403_FORBIDDEN:
            notification_settings_patch_total.labels(result="forbidden").inc()
        raise
    if "administrator" not in access.roles:
        notification_settings_patch_total.labels(result="forbidden").inc()
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "code": "administrator_role_required",
                "message": "Administrator role is required",
            },
        )
    return access


@app.patch(
    "/admin/notification-settings",
    openapi_extra=NOTIFICATION_SETTINGS_PATCH_OPENAPI,
)
async def patch_notification_settings_api(
    operator: Annotated[OperatorAccess, Depends(_notification_settings_admin)],
    trace_id: Annotated[str, Depends(get_request_trace_id)],
    request: Request,
) -> dict[str, Any]:
    raw_payload = await request.body()
    if not raw_payload:
        payload = None
    else:
        try:
            payload = json.loads(raw_payload)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            notification_settings_patch_total.labels(result="invalid_setting").inc()
            raise NotificationSettingsError(
                "invalid_setting",
                "PATCH body must be a valid JSON object",
                field="body",
            ) from exc
    return await run_in_threadpool(
        patch_notification_settings,
        payload,
        actor_id=operator.context.actor_id,
        actor_name=operator.context.actor_name,
        trace_id=trace_id,
    )


@app.get("/admin/problem-events")
def get_problem_events(
    response: Response,
    operator: Annotated[OperatorContext, Depends(get_operator_context)],
    status_filter: ProblemEventStatus | None = Query(default=None, alias="status"),
    error_code: str | None = None,
    error_type: ProblemEventErrorType | None = None,
    shift_id: str | None = None,
    event_type: str | None = None,
    updated_since: datetime | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    cursor: str | None = None,
) -> list[dict]:
    items, next_cursor = list_problem_events(
        status=status_filter,
        error_code=error_code,
        error_type=error_type,
        shift_id=shift_id,
        event_type=event_type,
        updated_since=updated_since,
        limit=limit,
        cursor=cursor,
    )
    if next_cursor:
        response.headers["X-Next-Cursor"] = next_cursor
    return items


@app.get("/admin/problem-events/{problem_event_id}")
def get_problem_event_detail(
    problem_event_id: str,
    operator: Annotated[OperatorContext, Depends(get_operator_context)],
) -> dict:
    item = get_problem_event(problem_event_id)
    if item is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Problem event not found")
    return item


def _manual_action(
    problem_event_id: str,
    action: str,
    payload: ManualProblemEventAction | None,
    operator: OperatorContext,
    trace_id: str,
) -> dict:
    return perform_manual_action(
        problem_event_id,
        action,
        payload.comment if payload is not None else None,
        actor_id=operator.actor_id,
        actor_name=operator.actor_name,
        trace_id=trace_id,
    )


@app.post("/admin/problem-events/{problem_event_id}/reprocess")
def reprocess_problem_event_api(
    problem_event_id: str,
    operator: Annotated[OperatorContext, Depends(get_operator_context)],
    trace_id: Annotated[str, Depends(get_request_trace_id)],
    payload: ManualProblemEventAction | None = Body(default=None),
) -> dict:
    return _manual_action(problem_event_id, "reprocess", payload, operator, trace_id)


@app.post("/admin/problem-events/{problem_event_id}/ignore")
def ignore_problem_event(
    problem_event_id: str,
    operator: Annotated[OperatorContext, Depends(get_operator_context)],
    trace_id: Annotated[str, Depends(get_request_trace_id)],
    payload: ManualProblemEventAction | None = Body(default=None),
) -> dict:
    return _manual_action(problem_event_id, "ignore", payload, operator, trace_id)


@app.post("/admin/problem-events/{problem_event_id}/manual-review")
def manual_review_problem_event(
    problem_event_id: str,
    operator: Annotated[OperatorContext, Depends(get_operator_context)],
    trace_id: Annotated[str, Depends(get_request_trace_id)],
    payload: ManualProblemEventAction | None = Body(default=None),
) -> dict:
    return _manual_action(problem_event_id, "manual_review", payload, operator, trace_id)


@app.post("/admin/problem-events/{problem_event_id}/dlq")
def dlq_problem_event(
    problem_event_id: str,
    operator: Annotated[OperatorContext, Depends(get_operator_context)],
    trace_id: Annotated[str, Depends(get_request_trace_id)],
    payload: ManualProblemEventAction | None = Body(default=None),
) -> dict:
    return _manual_action(problem_event_id, "dlq", payload, operator, trace_id)


@app.post("/notifications/email")
def send_email(payload: EmailNotification, _principal: dict = Depends(verify_user_token)) -> dict:
    command_id = str(uuid4())
    template = notification_storage.upsert_active_template(settings.notification_template_code, payload.subject, payload.body)
    correlation_id = f"corr_{uuid4().hex}"
    delivery, created = notification_storage.create_delivery(
        notification_id=command_id,
        recipient=payload.to,
        template=template,
        payload={"to": payload.to, "subject": payload.subject, "body": payload.body},
        correlation_id=correlation_id,
    )
    if not created:
        return delivery
    command = {
        "commandId": command_id,
        "commandType": "email.send",
        "correlationId": correlation_id,
        "createdAt": datetime.now(timezone.utc),
        "payload": {"to": payload.to, "subject": payload.subject, "body": payload.body},
    }
    try:
        enqueue_email_command(command)
    except Exception as exc:
        notification_storage.update_delivery(command_id, "failed", "Email command queue is unavailable")
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail="Email command queue is unavailable") from exc
    event = {"notification_id": command_id, "channel": "email", "to": payload.to, "status": delivery["status"], "created_at": delivery["createdAt"]}
    publish_event("notification.email_status", event)
    return event
