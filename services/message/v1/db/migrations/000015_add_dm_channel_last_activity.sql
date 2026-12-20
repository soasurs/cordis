ALTER TABLE dm_channels
    ADD COLUMN IF NOT EXISTS last_message_id BIGINT NOT NULL DEFAULT 0 CHECK (last_message_id >= 0),
    ADD COLUMN IF NOT EXISTS last_activity_at BIGINT NOT NULL DEFAULT 0 CHECK (last_activity_at >= 0);

UPDATE dm_channels d
SET last_message_id = COALESCE(m.max_id, 0),
    last_activity_at = COALESCE(m.max_created_at, d.created_at)
FROM (
    SELECT channel_id, MAX(id) AS max_id, MAX(created_at) AS max_created_at
    FROM messages
    WHERE deleted_at = 0
    GROUP BY channel_id
) m
WHERE d.id = m.channel_id AND d.last_activity_at = 0;

UPDATE dm_channels
SET last_activity_at = created_at
WHERE last_activity_at = 0;

CREATE INDEX IF NOT EXISTS dm_channels_user_lo_activity_idx
    ON dm_channels (user_lo, last_activity_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS dm_channels_user_hi_activity_idx
    ON dm_channels (user_hi, last_activity_at DESC, id DESC);
