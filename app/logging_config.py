import logging
import re
import sys

LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
OFFER_LINK_ACCESS_PATH_RE = re.compile(r"(/offer-links/)[^/?#\s]+")
EXTRA_FIELDS = (
    "service",
    "event_id",
    "correlation_id",
    "shift_id",
    "problem_event_id",
    "error_code",
    "consumer_service",
    "audit_id",
    "outbox_id",
    "action_id",
    "trace_id",
    "action",
    "from_status",
    "to_status",
    "result",
    "comment_length",
    "processing_generation",
    "worker_id",
    "attempt_count",
    "queue",
    "routing_key",
    "entity",
    "duration_ms",
)


class ExtraFieldsFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        fields = [f"{field}={getattr(record, field)}" for field in EXTRA_FIELDS if hasattr(record, field)]
        if fields:
            return f"{message} {' '.join(fields)}"
        return message


class RedactOfferLinkAccessFilter(logging.Filter):
    """Hide tracking tokens in Uvicorn access log request lines."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.name != "uvicorn.access" or not isinstance(record.args, tuple):
            return True
        if len(record.args) < 3:
            return True
        path = str(record.args[2])
        redacted = OFFER_LINK_ACCESS_PATH_RE.sub(r"\1<redacted>", path)
        if redacted != path:
            args = list(record.args)
            args[2] = redacted
            record.args = tuple(args)
        return True


def install_access_log_redaction() -> None:
    access_logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(item, RedactOfferLinkAccessFilter) for item in access_logger.filters):
        access_logger.addFilter(RedactOfferLinkAccessFilter())


def configure_logging(level: int = logging.INFO) -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    formatter = ExtraFieldsFormatter(LOG_FORMAT)
    managed_handlers = [handler for handler in root_logger.handlers if getattr(handler, "_oms3_configured", False)]
    if managed_handlers:
        handler = managed_handlers[0]
        for duplicate in managed_handlers[1:]:
            root_logger.removeHandler(duplicate)
    else:
        handler = logging.StreamHandler(sys.stdout)
        handler._oms3_configured = True
        root_logger.addHandler(handler)

    handler.setLevel(level)
    handler.setFormatter(formatter)

    for logger_name in ("app", "uvicorn", "uvicorn.error", "uvicorn.access"):
        logging.getLogger(logger_name).setLevel(level)
    install_access_log_redaction()
