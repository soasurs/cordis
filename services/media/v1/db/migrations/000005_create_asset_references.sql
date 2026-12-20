CREATE TABLE IF NOT EXISTS asset_references (
    asset_id BIGINT NOT NULL REFERENCES assets (id),
    owner_type TEXT NOT NULL CHECK (owner_type IN ('user_avatar', 'guild_icon', 'message_attachment')),
    owner_id BIGINT NOT NULL CHECK (owner_id > 0),
    created_at BIGINT NOT NULL CHECK (created_at > 0),
    PRIMARY KEY (asset_id, owner_type, owner_id)
);

CREATE INDEX IF NOT EXISTS asset_references_owner_idx ON asset_references (owner_type, owner_id);

ALTER TABLE assets
    ADD COLUMN IF NOT EXISTS ready_at BIGINT NOT NULL DEFAULT 0 CHECK (ready_at >= 0),
    ADD COLUMN IF NOT EXISTS unreferenced_at BIGINT NOT NULL DEFAULT 0 CHECK (unreferenced_at >= 0);

CREATE INDEX IF NOT EXISTS assets_gc_ready_idx
    ON assets (ready_at, unreferenced_at)
    WHERE status = 'READY' AND deleted_at = 0;
