CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE INDEX IF NOT EXISTS guild_member_profiles_username_trgm_idx
    ON guild_member_profiles USING gin (username_search gin_trgm_ops);

CREATE INDEX IF NOT EXISTS guild_member_profiles_name_trgm_idx
    ON guild_member_profiles USING gin (name_search gin_trgm_ops);

CREATE INDEX IF NOT EXISTS guild_member_profiles_nickname_trgm_idx
    ON guild_member_profiles USING gin (nickname_search gin_trgm_ops);
