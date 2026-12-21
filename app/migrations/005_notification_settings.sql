CREATE TABLE IF NOT EXISTS notification_settings (
    key varchar(64) PRIMARY KEY,
    value jsonb NOT NULL,
    updated_at timestamptz NOT NULL,
    updated_by_user_id varchar(64) NOT NULL,
    updated_by_user_name varchar(255) NULL
);

DO $$
BEGIN
    IF to_regclass('public.notification_attempts') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'notification_attempts_send_count_check'
              AND conrelid = 'public.notification_attempts'::regclass
              AND pg_get_constraintdef(oid) LIKE '%send_count <= 5%'
        ) THEN
            ALTER TABLE notification_attempts
                DROP CONSTRAINT IF EXISTS notification_attempts_send_count_check;
            ALTER TABLE notification_attempts
                ADD CONSTRAINT notification_attempts_send_count_check
                CHECK (send_count >= 0 AND send_count <= 5);
        END IF;
    END IF;
END
$$;
