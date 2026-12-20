CREATE TABLE IF NOT EXISTS channel_pinned_messages (
    channel_id BIGINT NOT NULL CHECK (channel_id > 0),
    message_id BIGINT NOT NULL CHECK (message_id > 0),
    pinned_by_user_id BIGINT NOT NULL CHECK (pinned_by_user_id > 0),
    pinned_at BIGINT NOT NULL CHECK (pinned_at > 0),
    PRIMARY KEY (channel_id, message_id)
);

CREATE INDEX IF NOT EXISTS channel_pinned_messages_channel_pinned_at_idx
    ON channel_pinned_messages (channel_id, pinned_at DESC, message_id DESC);

CREATE INDEX IF NOT EXISTS channel_pinned_messages_message_idx
    ON channel_pinned_messages (message_id);
