CREATE TABLE IF NOT EXISTS problem_events (
    id uuid PRIMARY KEY,
    event_id varchar(120) NOT NULL,
    event_type varchar(120),
    schema_version integer,
    correlation_id varchar(120),
    producer varchar(40),
    source_topic varchar(200),
    source_partition integer,
    source_offset bigint,
    kafka_key varchar(200),
    shift_id varchar(120),
    external_store_id varchar(120),
    external_client_id varchar(120),
    payload jsonb NOT NULL,
    error_type varchar(16) NOT NULL CHECK (error_type IN ('technical', 'business', 'contract')),
    error_code varchar(80) NOT NULL,
    error_message text,
    status varchar(20) NOT NULL CHECK (status IN (
        'pending', 'retry_scheduled', 'retrying', 'resolved', 'dlq', 'ignored', 'manual_review')),
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts integer NOT NULL DEFAULT 3,
    first_failed_at timestamptz NOT NULL,
    last_failed_at timestamptz NOT NULL,
    next_retry_at timestamptz,
    last_retry_interval varchar(8),
    resolved_at timestamptz,
    resolved_by varchar(40),
    consumer_service varchar(8) NOT NULL,
    version bigint NOT NULL DEFAULT 1,
    processing_generation bigint NOT NULL DEFAULT 0,
    last_manual_action varchar(16) CHECK (last_manual_action IN ('reprocess', 'ignore', 'manual_review', 'dlq')),
    last_manual_action_by varchar(200),
    last_manual_action_at timestamptz,
    last_manual_comment text,
    manual_action_status varchar(12) CHECK (manual_action_status IN ('queued', 'processing', 'finished', 'failed')),
    manual_action_result varchar(80),
    processing_started_at timestamptz,
    processing_worker_id varchar(120),
    processing_lease_until timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_problem_events_event_id
    ON problem_events (event_id);
CREATE INDEX IF NOT EXISTS ix_problem_events_list
    ON problem_events (first_failed_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS ix_problem_events_updated_at
    ON problem_events (updated_at, id);
CREATE INDEX IF NOT EXISTS ix_problem_events_status
    ON problem_events (status, first_failed_at DESC);
CREATE INDEX IF NOT EXISTS ix_problem_events_error_code
    ON problem_events (error_code, first_failed_at DESC);
CREATE INDEX IF NOT EXISTS ix_problem_events_shift_id
    ON problem_events (shift_id) WHERE shift_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS ix_problem_events_lease
    ON problem_events (processing_lease_until) WHERE processing_lease_until IS NOT NULL;

CREATE TABLE IF NOT EXISTS problem_event_actions (
    id uuid PRIMARY KEY,
    problem_event_id uuid NOT NULL REFERENCES problem_events (id) ON DELETE CASCADE,
    action varchar(16) NOT NULL CHECK (action IN ('reprocess', 'ignore', 'manual_review', 'dlq')),
    actor_id varchar(120) NOT NULL,
    actor_name varchar(200),
    trace_id varchar(32) NOT NULL,
    comment text NOT NULL,
    from_status varchar(20) NOT NULL,
    to_status varchar(20) NOT NULL,
    requested_at timestamptz NOT NULL,
    processing_generation bigint NOT NULL,
    status varchar(12) NOT NULL CHECK (status IN ('queued', 'processing', 'finished', 'failed')),
    result varchar(80),
    processing_started_at timestamptz,
    finished_at timestamptz,
    worker_id varchar(120)
);

CREATE INDEX IF NOT EXISTS ix_problem_event_actions_event
    ON problem_event_actions (problem_event_id, requested_at DESC);
CREATE INDEX IF NOT EXISTS ix_problem_event_actions_retention
    ON problem_event_actions (requested_at);
CREATE UNIQUE INDEX IF NOT EXISTS uq_problem_event_actions_generation
    ON problem_event_actions (problem_event_id, processing_generation);

CREATE TABLE IF NOT EXISTS problem_event_outbox (
    id uuid PRIMARY KEY,
    problem_event_id uuid NOT NULL,
    routing_key varchar(80) NOT NULL,
    body jsonb NOT NULL,
    processing_generation bigint NOT NULL,
    created_at timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error varchar(500),
    dead boolean NOT NULL DEFAULT false
);

CREATE INDEX IF NOT EXISTS ix_problem_event_outbox_pending
    ON problem_event_outbox (available_at, created_at, id)
    WHERE published_at IS NULL AND dead = false;

CREATE TABLE IF NOT EXISTS audit_outbox (
    id uuid PRIMARY KEY,
    audit_id uuid NOT NULL,
    service varchar(8) NOT NULL,
    event_type varchar(80) NOT NULL,
    topic varchar(120) NOT NULL,
    message_key varchar(200),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    available_at timestamptz NOT NULL,
    published_at timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    last_error varchar(500),
    dead boolean NOT NULL DEFAULT false
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_audit_outbox_audit_id
    ON audit_outbox (audit_id);
CREATE INDEX IF NOT EXISTS ix_audit_outbox_pending
    ON audit_outbox (available_at, created_at, id)
    WHERE published_at IS NULL AND dead = false;
CREATE INDEX IF NOT EXISTS ix_audit_outbox_dead
    ON audit_outbox (created_at) WHERE dead = true;

CREATE TABLE IF NOT EXISTS processed_shift_status_events (
    event_id varchar(120) PRIMARY KEY,
    shift_id varchar(120),
    processed_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_processed_shift_status_events_shift
    ON processed_shift_status_events (shift_id);
CREATE INDEX IF NOT EXISTS ix_processed_shift_status_events_processed_at
    ON processed_shift_status_events (processed_at);
