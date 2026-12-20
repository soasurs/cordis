CREATE TABLE IF NOT EXISTS email_change_tokens (
    user_id BIGINT PRIMARY KEY CHECK (user_id > 0),
    token_hash TEXT NOT NULL UNIQUE,
    current_email TEXT NOT NULL CHECK (current_email = lower(current_email)),
    new_email TEXT NOT NULL CHECK (new_email = lower(new_email)),
    created_at BIGINT NOT NULL CHECK (created_at > 0),
    expires_at BIGINT NOT NULL CHECK (expires_at > created_at),
    consumed_at BIGINT NOT NULL DEFAULT 0 CHECK (consumed_at >= 0)
);

CREATE INDEX IF NOT EXISTS email_change_tokens_expires_at_idx ON email_change_tokens (expires_at);
