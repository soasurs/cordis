ALTER TABLE guild_members
    ADD COLUMN IF NOT EXISTS communication_disabled_until BIGINT NOT NULL DEFAULT 0 CHECK (communication_disabled_until >= 0);

CREATE TABLE IF NOT EXISTS guild_audit_logs (
    id BIGINT PRIMARY KEY CHECK (id > 0),
    guild_id BIGINT NOT NULL CHECK (guild_id > 0),
    actor_user_id BIGINT NOT NULL CHECK (actor_user_id > 0),
    action_type INT NOT NULL CHECK (action_type > 0),
    target_type TEXT NOT NULL DEFAULT '',
    target_id BIGINT NOT NULL DEFAULT 0 CHECK (target_id >= 0),
    reason TEXT NOT NULL DEFAULT '',
    changes JSONB NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(changes) = 'object'),
    created_at BIGINT NOT NULL CHECK (created_at > 0)
);

CREATE INDEX IF NOT EXISTS guild_audit_logs_guild_id_idx
    ON guild_audit_logs (guild_id, id DESC);

CREATE INDEX IF NOT EXISTS guild_audit_logs_guild_action_idx
    ON guild_audit_logs (guild_id, action_type, id DESC);

CREATE INDEX IF NOT EXISTS guild_audit_logs_guild_actor_idx
    ON guild_audit_logs (guild_id, actor_user_id, id DESC);
