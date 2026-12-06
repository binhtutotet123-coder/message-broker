CREATE TABLE IF NOT EXISTS broker_messages (
    message_id TEXT PRIMARY KEY,
    envelope JSONB NOT NULL,
    encoded BYTEA NOT NULL,
    trace_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('Pending', 'Delivered', 'DeadLetter')),
    attempts INTEGER NOT NULL CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ,
    lease_until TIMESTAMPTZ,
    lease_token TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS broker_messages_due_idx
    ON broker_messages (next_attempt_at, message_id)
    WHERE status = 'Pending';

CREATE INDEX IF NOT EXISTS broker_messages_recipient_due_idx
    ON broker_messages ((envelope->>'to'), next_attempt_at, message_id)
    WHERE status = 'Pending';

CREATE INDEX IF NOT EXISTS broker_messages_dead_letter_idx
    ON broker_messages (expires_at, message_id)
    WHERE status = 'DeadLetter';
