CREATE TABLE IF NOT EXISTS user_push_tokens (
    id                BIGINT   PRIMARY KEY,
    user_id           BIGINT   NOT NULL,
    device_id         TEXT     NOT NULL,
    platform          SMALLINT NOT NULL,
    token             TEXT     NOT NULL DEFAULT '',
    web_push_endpoint TEXT     NOT NULL DEFAULT '',
    web_push_p256dh   TEXT     NOT NULL DEFAULT '',
    web_push_auth     TEXT     NOT NULL DEFAULT '',
    app_id            TEXT     NOT NULL DEFAULT '',
    created_at        BIGINT   NOT NULL,
    updated_at        BIGINT   NOT NULL,
    CONSTRAINT uq_user_push_tokens_user_device UNIQUE (user_id, device_id),
    CONSTRAINT chk_user_push_tokens_platform CHECK (platform IN (1, 2, 3))
);

CREATE INDEX IF NOT EXISTS idx_user_push_tokens_user_id
    ON user_push_tokens (user_id, updated_at DESC, id DESC);
