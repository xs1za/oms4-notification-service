CREATE TABLE IF NOT EXISTS offer_link_rate_limits (
    dimension varchar(16) NOT NULL CHECK (dimension IN ('ip', 'token')),
    key_hash varchar(64) NOT NULL,
    window_started_at timestamptz NOT NULL,
    request_count integer NOT NULL DEFAULT 0 CHECK (request_count >= 0),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dimension, key_hash)
);

ALTER TABLE offer_notifications
    ADD COLUMN IF NOT EXISTS error_code varchar(80);

ALTER TABLE notification_attempts
    ADD COLUMN IF NOT EXISTS tracking_token_encrypted text;

CREATE INDEX IF NOT EXISTS ix_offer_link_rate_limits_window
    ON offer_link_rate_limits (window_started_at);

CREATE INDEX IF NOT EXISTS ix_notification_attempts_notification
    ON notification_attempts (notification_id);

CREATE INDEX IF NOT EXISTS ix_notification_attempts_lease
    ON notification_attempts (status, lease_expires_at);

CREATE INDEX IF NOT EXISTS ix_offer_notifications_status_expires
    ON offer_notifications (status, expires_at);

INSERT INTO notification_templates (
    template_code, channel, version, subject, body, active, created_at, updated_at
)
SELECT
    'offer.invitation.v1',
    'email',
    1,
    'Новое предложение смены: {object_name}',
    'Здравствуйте, {client_name}!' || E'\n\n' ||
    'Предлагаем смену: {object_name}, {address}' || E'\n' ||
    'Начало: {starts_at} ({timezone})' || E'\n' ||
    'Окончание: {ends_at}' || E'\n' ||
    'Оплата: {pay}' || E'\n' ||
    'Ответить до: {expires_at}' || E'\n\n' ||
    'Ссылка на оффер: {offer_link}' || E'\n\n' ||
    'Оффер не резервирует смену: она остаётся доступна другим исполнителям до подтверждения.',
    true,
    now(),
    now()
WHERE NOT EXISTS (
    SELECT 1 FROM notification_templates
    WHERE template_code = 'offer.invitation.v1' AND channel = 'email' AND active
);

INSERT INTO notification_templates (
    template_code, channel, version, subject, body, active, created_at, updated_at
)
SELECT
    'offer.invitation.v1',
    'telegram',
    1,
    '',
    'Новое предложение смены' || E'\n' ||
    '{client_name} — {object_name}' || E'\n' ||
    '{address}' || E'\n' ||
    '{starts_at} – {ends_at} ({timezone})' || E'\n' ||
    'Оплата: {pay}' || E'\n' ||
    'Ответить до: {expires_at}' || E'\n' ||
    '{offer_link}' || E'\n' ||
    'Оффер не резервирует смену.',
    true,
    now(),
    now()
WHERE NOT EXISTS (
    SELECT 1 FROM notification_templates
    WHERE template_code = 'offer.invitation.v1' AND channel = 'telegram' AND active
);
