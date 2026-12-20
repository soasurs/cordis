CREATE TABLE IF NOT EXISTS user_notification_settings (
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    scope_type SMALLINT NOT NULL CHECK (scope_type IN (1, 2)),
    target_id BIGINT NOT NULL CHECK (target_id > 0),
    notification_level SMALLINT NOT NULL DEFAULT 1 CHECK (notification_level IN (1, 2, 3, 4)),
    muted BOOLEAN NOT NULL DEFAULT FALSE,
    muted_until BIGINT NOT NULL DEFAULT 0 CHECK (muted_until >= 0),
    suppress_everyone BOOLEAN NOT NULL DEFAULT FALSE,
    suppress_roles BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at BIGINT NOT NULL CHECK (updated_at > 0),
    PRIMARY KEY (user_id, scope_type, target_id)
);
