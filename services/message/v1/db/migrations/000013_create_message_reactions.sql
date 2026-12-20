CREATE TABLE IF NOT EXISTS message_reactions (
    message_id BIGINT NOT NULL CHECK (message_id > 0),
    channel_id BIGINT NOT NULL CHECK (channel_id > 0),
    emoji TEXT NOT NULL CHECK (emoji <> ''),
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    created_at BIGINT NOT NULL CHECK (created_at > 0),
    PRIMARY KEY (message_id, emoji, user_id)
);

CREATE INDEX IF NOT EXISTS message_reactions_message_emoji_created_idx
    ON message_reactions (message_id, emoji, created_at ASC, user_id ASC);
