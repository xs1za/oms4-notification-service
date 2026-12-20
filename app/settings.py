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
    kafka_performer_channels_group_id: str = "oms4.performer-channels"
    kafka_performer_channels_auto_offset_reset: str = "latest"
    kafka_handler_max_attempts: int = 3
    telegram_api_base_url: str = "https://api.telegram.org"
    telegram_bot_token: str = ""
    telegram_bot_username: str = "oms_offer_bot"
    telegram_webhook_secret: str = ""
    telegram_webhook_path_secret: str = ""
    notification_encryption_key: str = ""
    notification_settings_cache_ttl_seconds: int = 30
    telegram_link_ttl_seconds: int = 900
    telegram_link_rate_limit_per_minute: int = 10
    telegram_webhook_max_attempts: int = 5
    telegram_webhook_lease_seconds: int = 60
    telegram_webhook_retry_delay_seconds: int = 30
    telegram_webhook_batch_size: int = 100
    notification_stats_window_days: int = 90
    notification_stats_min_sample: int = 3
    notification_stats_recalc_schedule: str = "0 4 * * *"
    notification_stats_recalc_batch: int = 100
    performer_consumer_max_attempts: int = 3
    # Offer delivery and channel ranking (OMS4-BACK-0006)
    kafka_offer_topic: str = "operations.offer.v1"
    kafka_offer_group_id: str = "oms4.offers"
    kafka_offer_auto_offset_reset: str = "earliest"
    offer_consumer_max_attempts: int = 3
    offer_url_encryption_key: str = ""
    offer_url_encryption_key_previous: str = ""
    offer_url_retention_days: int = 7
    offer_link_base_url: str = "https://api.oms.test"
    offer_link_rate_limit_per_minute: int = 60
    offer_link_rate_limit_retention_seconds: int = 3600
    notification_send_lease_seconds: int = 60
    notification_max_active_attempts: int = 2
    notification_max_send_attempts: int = 2
    notification_provider_max_retries: int = 1
    notification_provider_retry_delay_ms: int = 30000
    notification_attribution_grace_seconds: int = 300
    notification_reconciler_interval_seconds: int = 30
    notification_requeue_after_seconds: int = 60
    oms5_internal_base_url: str = "http://oms5.oms.svc.cluster.local"
    oms4_delivery_request_timeout_seconds: int = 5
    channel_command_max_retries: int = 3
    telegram_bot_messages_per_second: int = 30
    telegram_chat_messages_per_second: int = 1

    @model_validator(mode="after")
    def validate_ops_auth_mode(self) -> "Settings":
        if self.ops_auth_mode not in {"local_header", "oms1_jwt"}:
            raise ValueError("OPS_AUTH_MODE must be one of: local_header, oms1_jwt")
        if self.ops_auth_mode == "local_header" and self.app_env != "local":
            raise ValueError(
                "OPS_AUTH_MODE=local_header is only allowed when APP_ENV=local"
            )
        if self.kafka_performer_channels_auto_offset_reset not in {"earliest", "latest"}:
            raise ValueError(
                "KAFKA_PERFORMER_CHANNELS_AUTO_OFFSET_RESET must be one of: earliest, latest"
            )
        if self.app_env == "production" and not self.notification_encryption_key.strip():
            raise ValueError("NOTIFICATION_ENCRYPTION_KEY is required in production")
        if self.kafka_offer_auto_offset_reset not in {"earliest", "latest"}:
            raise ValueError("KAFKA_OFFER_AUTO_OFFSET_RESET must be one of: earliest, latest")
        if self.notification_max_send_attempts < 1 or self.notification_max_send_attempts > 5:
            raise ValueError("NOTIFICATION_MAX_SEND_ATTEMPTS must be between 1 and 5")
        if self.notification_max_active_attempts < 1 or self.notification_max_active_attempts > 2:
            raise ValueError("NOTIFICATION_MAX_ACTIVE_ATTEMPTS must be between 1 and 2")
        if self.notification_settings_cache_ttl_seconds < 0:
            raise ValueError("NOTIFICATION_SETTINGS_CACHE_TTL_SECONDS must not be negative")
        if self.offer_link_rate_limit_per_minute < 1:
            raise ValueError("OFFER_LINK_RATE_LIMIT_PER_MINUTE must be positive")
        return self


settings = Settings()
