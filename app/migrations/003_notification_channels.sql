CREATE TABLE IF NOT EXISTS notification_channel_types (
    code varchar(32) PRIMARY KEY,
    display_name varchar(100) NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    sort_order integer NOT NULL,
    supports_delivery_receipt boolean NOT NULL DEFAULT false,
    supports_inbound boolean NOT NULL DEFAULT false,
    config jsonb NOT NULL DEFAULT '{}'::jsonb
);

INSERT INTO notification_channel_types (
    code, display_name, enabled, sort_order, supports_delivery_receipt, supports_inbound, config
) VALUES
    ('email', 'Email', true, 10, false, false, '{}'::jsonb),
    ('telegram', 'Telegram', true, 20, false, true, '{}'::jsonb)
ON CONFLICT (code) DO NOTHING;

CREATE TABLE IF NOT EXISTS person_channel_bindings (
    id uuid PRIMARY KEY,
    person_id bigint NOT NULL,
    channel_code varchar(32) NOT NULL REFERENCES notification_channel_types (code),
    address_encrypted text,
    address_hash varchar(64),
    external_id varchar(128),
    status varchar(16) NOT NULL CHECK (status IN ('pending', 'active', 'blocked', 'disabled')),
    verified_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_person_channel_bindings_person
    ON person_channel_bindings (person_id, channel_code);

CREATE UNIQUE INDEX IF NOT EXISTS uq_person_channel_bindings_active
    ON person_channel_bindings (person_id, channel_code)
    WHERE status = 'active';

CREATE UNIQUE INDEX IF NOT EXISTS uq_person_channel_bindings_address
    ON person_channel_bindings (channel_code, address_hash)
    WHERE status IN ('active', 'pending');

CREATE TABLE IF NOT EXISTS telegram_link_tokens (
    id uuid PRIMARY KEY,
    person_id bigint NOT NULL,
    token_hash varchar(64) NOT NULL UNIQUE,
    chat_id_encrypted text,
    chat_id_hash varchar(64),
    status varchar(16) NOT NULL CHECK (status IN ('issued', 'chat_received', 'confirmed', 'rejected', 'expired')),
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    confirmed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    binding_id uuid REFERENCES person_channel_bindings (id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS ix_telegram_link_tokens_person_created
    ON telegram_link_tokens (person_id, created_at DESC);

CREATE TABLE IF NOT EXISTS person_channel_preferences (
    person_id bigint PRIMARY KEY,
    preferred_channel_code varchar(32) REFERENCES notification_channel_types (code),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS telegram_webhook_updates (
    update_id bigint PRIMARY KEY,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    link_token_hash varchar(64),
    chat_id_encrypted text,
    chat_id_hash varchar(64),
    status varchar(16) NOT NULL DEFAULT 'received'
        CHECK (status IN ('received', 'processing', 'processed', 'failed')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error text,
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    processing_started_at timestamptz,
    lease_owner varchar(128),
    lease_expires_at timestamptz,
    available_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_telegram_webhook_updates_available
    ON telegram_webhook_updates (status, available_at);

CREATE INDEX IF NOT EXISTS ix_telegram_webhook_updates_lease
    ON telegram_webhook_updates (status, lease_expires_at);

CREATE TABLE IF NOT EXISTS performer_event_inbox (
    event_id varchar(120) PRIMARY KEY,
    person_id bigint,
    version integer,
    event_type varchar(120),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    status varchar(16) NOT NULL DEFAULT 'received'
        CHECK (status IN ('received', 'processed', 'ignored', 'conflict', 'failed')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error text,
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);

CREATE INDEX IF NOT EXISTS ix_performer_event_inbox_person_version
    ON performer_event_inbox (person_id, version);

CREATE TABLE IF NOT EXISTS offer_event_inbox (
    event_id varchar(120) PRIMARY KEY,
    event_type varchar(120) NOT NULL,
    aggregate_id varchar(120),
    aggregate_version integer,
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    status varchar(16) NOT NULL DEFAULT 'received'
        CHECK (status IN ('received', 'processing', 'processed', 'failed', 'conflict')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error text,
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);

CREATE INDEX IF NOT EXISTS ix_offer_event_inbox_aggregate_version
    ON offer_event_inbox (aggregate_id, aggregate_version);

CREATE TABLE IF NOT EXISTS offer_notifications (
    id uuid PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    offer_id uuid NOT NULL UNIQUE,
    person_id bigint NOT NULL,
    performer_id varchar(120),
    shift_id varchar(120),
    template_code varchar(120) NOT NULL DEFAULT 'offer.invitation.v1',
    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    offer_url_encrypted text,
    expires_at timestamptz,
    first_delivered_at timestamptz,
    status varchar(16) NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'delivering', 'delivered', 'failed', 'expired', 'cancelled')),
    first_response_at timestamptz,
    first_response_type varchar(32),
    first_response_source varchar(32)
        CHECK (first_response_source IS NULL OR first_response_source IN (
            'tracking_link', 'single_delivery_fallback', 'in_app_unattributed')),
    cancelled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_offer_notifications_person
    ON offer_notifications (person_id, created_at DESC);

CREATE TABLE IF NOT EXISTS notification_attempts (
    id uuid PRIMARY KEY,
    notification_id uuid NOT NULL REFERENCES offer_notifications (id) ON DELETE CASCADE,
    channel_code varchar(32) NOT NULL REFERENCES notification_channel_types (code),
    binding_id uuid REFERENCES person_channel_bindings (id) ON DELETE SET NULL,
    attempt_no integer NOT NULL DEFAULT 1 CHECK (attempt_no > 0),
    tracking_token_hash varchar(64) UNIQUE,
    status varchar(16) NOT NULL DEFAULT 'queued'
        CHECK (status IN ('queued', 'sending', 'sent', 'delivered', 'failed', 'cancelled')),
    send_count integer NOT NULL DEFAULT 0 CHECK (send_count >= 0 AND send_count <= 2),
    lease_owner varchar(128),
    lease_expires_at timestamptz,
    provider_message_id varchar(200),
    error_code varchar(80),
    error_text text,
    queued_at timestamptz NOT NULL DEFAULT now(),
    sent_at timestamptz,
    delivered_at timestamptz,
    first_clicked_at timestamptz,
    confirmed_at timestamptz,
    responded_at timestamptz,
    response_type varchar(16)
        CHECK (response_type IS NULL OR response_type IN ('viewed', 'accepted', 'declined')),
    response_source varchar(32)
        CHECK (response_source IS NULL OR response_source IN ('tracking_link', 'single_delivery_fallback')),
    UNIQUE (notification_id, channel_code, attempt_no)
);

CREATE INDEX IF NOT EXISTS ix_notification_attempts_channel_status
    ON notification_attempts (channel_code, status, sent_at);

CREATE TABLE IF NOT EXISTS person_channel_stats (
    person_id bigint NOT NULL,
    channel_code varchar(32) NOT NULL REFERENCES notification_channel_types (code),
    window_days integer NOT NULL DEFAULT 90,
    delivered_count integer NOT NULL DEFAULT 0 CHECK (delivered_count >= 0),
    responded_count integer NOT NULL DEFAULT 0 CHECK (responded_count >= 0),
    response_rate double precision NOT NULL DEFAULT 0,
    median_response_seconds double precision,
    speed_score double precision NOT NULL DEFAULT 0,
    score double precision NOT NULL DEFAULT 0,
    calculated_at timestamptz,
    last_backup_at timestamptz,
    PRIMARY KEY (person_id, channel_code)
);
