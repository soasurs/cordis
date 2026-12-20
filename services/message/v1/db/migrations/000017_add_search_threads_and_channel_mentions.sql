CREATE EXTENSION IF NOT EXISTS pg_trgm;

ALTER TABLE messages
    ADD COLUMN IF NOT EXISTS mention_channel_ids BIGINT[] NOT NULL DEFAULT '{}';

-- Slowmode must still see deleted messages so users cannot delete and re-send to bypass it.
CREATE INDEX IF NOT EXISTS messages_channel_author_created_idx
    ON messages (channel_id, author_id, created_at DESC);

CREATE INDEX IF NOT EXISTS messages_content_fts_idx
    ON messages USING gin (to_tsvector('simple', content))
    WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS messages_content_trgm_idx
    ON messages USING gin (lower(content) gin_trgm_ops)
    WHERE deleted_at = 0;

CREATE TABLE IF NOT EXISTS channel_threads (
    id BIGINT PRIMARY KEY CHECK (id > 0),
    guild_id BIGINT NOT NULL CHECK (guild_id > 0),
    parent_channel_id BIGINT NOT NULL CHECK (parent_channel_id > 0),
    starter_message_id BIGINT NOT NULL DEFAULT 0 CHECK (starter_message_id >= 0),
    creator_user_id BIGINT NOT NULL CHECK (creator_user_id > 0),
    name TEXT NOT NULL,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    locked BOOLEAN NOT NULL DEFAULT FALSE,
    auto_archive_duration_minutes INT NOT NULL DEFAULT 1440 CHECK (auto_archive_duration_minutes IN (60, 1440, 4320, 10080)),
    message_count INT NOT NULL DEFAULT 0 CHECK (message_count >= 0),
    last_message_id BIGINT NOT NULL DEFAULT 0 CHECK (last_message_id >= 0),
    last_activity_at BIGINT NOT NULL CHECK (last_activity_at > 0),
    created_at BIGINT NOT NULL CHECK (created_at > 0),
    updated_at BIGINT NOT NULL DEFAULT 0 CHECK (updated_at >= 0),
    deleted_at BIGINT NOT NULL DEFAULT 0 CHECK (deleted_at >= 0)
);

CREATE INDEX IF NOT EXISTS channel_threads_parent_activity_idx
    ON channel_threads (parent_channel_id, archived, last_activity_at DESC, id DESC)
    WHERE deleted_at = 0;

CREATE INDEX IF NOT EXISTS channel_threads_guild_idx
    ON channel_threads (guild_id, parent_channel_id)
    WHERE deleted_at = 0;

CREATE TABLE IF NOT EXISTS thread_members (
    thread_id BIGINT NOT NULL REFERENCES channel_threads(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    joined_at BIGINT NOT NULL CHECK (joined_at > 0),
    PRIMARY KEY (thread_id, user_id)
);
