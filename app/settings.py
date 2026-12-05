from pydantic import model_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    service_name: str = "OMS4"
    app_env: str = "local"
    root_path: str = ""
    kafka_bootstrap_servers: str = "kafka.oms.svc.cluster.local:9092"
    kafka_shift_status_group_id: str = "oms4.shift-status-notifications"
    smtp_host: str = "localhost"
    smtp_port: int = 1025
    smtp_username: str = ""
    smtp_password: str = ""
    email_from: str = "noreply@example.local"
    oms1_auth_base_url: str = "http://oms1.oms.svc.cluster.local"
    oms1_jwks_url: str = "http://oms1.oms.svc.cluster.local/.well-known/jwks.json"
    jwks_cache_ttl_seconds: int = 300
    jwks_timeout_seconds: int = 3
    jwks_failure_backoff_seconds: int = 30
    ops_auth_mode: str = "local_header"
    service_client_id: str = "OMS4"
    service_client_secret: str = ""
    rabbitmq_url: str = "amqp://oms:oms@rabbitmq.oms.svc.cluster.local:5672/%2F"
    rabbitmq_exchange: str = "oms.commands"
    rabbitmq_dlx_exchange: str = "oms.commands.dlx"
    email_send_queue: str = "oms4.email.send"
    email_retry_queue: str = "oms4.email.send.retry"
    email_dlq_queue: str = "oms4.email.send.dlq"
    email_retry_delay_ms: int = 30000
    email_max_retries: int = 3
    problem_events_retry_exchange: str = "problem-events.retry.exchange"
    problem_events_reprocess_exchange: str = "problem-events.reprocess.exchange"
    problem_events_retry_5m_queue: str = "problem-events.retry.5m"
    problem_events_retry_15m_queue: str = "problem-events.retry.15m"
    problem_events_retry_1h_queue: str = "problem-events.retry.1h"
    problem_events_reprocess_queue: str = "problem-events.reprocess"
    problem_events_manual_reprocess_queue: str = "problem-events.reprocess.manual"
    problem_events_manual_action_stale_seconds: int = 600
    problem_events_lease_seconds: int = 300
    problem_events_lease_heartbeat_seconds: int = 60
    problem_events_reaper_interval_seconds: int = 60
    problem_events_outbox_batch_size: int = 100
    problem_events_outbox_max_attempts: int = 10
    problem_events_outbox_backoff_max_seconds: int = 300
    audit_outbox_batch_size: int = 200
    audit_outbox_max_attempts: int = 10
    audit_outbox_backoff_max_seconds: int = 300
    problem_event_actions_retention_days: int = 30
    problem_events_retention_days: int = 30
    problem_event_outbox_retention_days: int = 30
    problem_event_outbox_dead_retention_days: int = 90
    audit_outbox_retention_days: int = 30
    audit_outbox_dead_retention_days: int = 90
    problem_event_cleanup_batch_size: int = 1000
    problem_event_import_batch_size: int = 500
    problem_event_metrics_port: int = 9101
    oms_audit_topic: str = "oms.audit.v1"
    database_url: str = "postgresql://oms4:oms4@oms4-postgres:5432/oms4"
    notification_template_code: str = "email.default"

    @model_validator(mode="after")
    def validate_ops_auth_mode(self) -> "Settings":
        if self.ops_auth_mode not in {"local_header", "oms1_jwt"}:
            raise ValueError("OPS_AUTH_MODE must be one of: local_header, oms1_jwt")
        if self.ops_auth_mode == "local_header" and self.app_env != "local":
            raise ValueError(
                "OPS_AUTH_MODE=local_header is only allowed when APP_ENV=local"
            )
        return self


settings = Settings()
