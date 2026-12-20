CREATE TABLE IF NOT EXISTS guild_voice_states (
    guild_id    BIGINT  NOT NULL,
    channel_id  BIGINT  NOT NULL,
    user_id     BIGINT  NOT NULL,
    session_id  TEXT    NOT NULL DEFAULT '',
    self_mute   BOOLEAN NOT NULL DEFAULT FALSE,
    self_deaf   BOOLEAN NOT NULL DEFAULT FALSE,
    self_video  BOOLEAN NOT NULL DEFAULT FALSE,
    self_stream BOOLEAN NOT NULL DEFAULT FALSE,
    server_mute BOOLEAN NOT NULL DEFAULT FALSE,
    server_deaf BOOLEAN NOT NULL DEFAULT FALSE,
    joined_at   BIGINT  NOT NULL,
    updated_at  BIGINT  NOT NULL,
    PRIMARY KEY (guild_id, user_id)
);

CREATE INDEX IF NOT EXISTS idx_guild_voice_states_channel_joined
    ON guild_voice_states (channel_id, joined_at ASC, user_id ASC);
