package queries

// VoiceStateColumns lists the guild_voice_states columns selected by queries.
const VoiceStateColumns = `
    guild_id, channel_id, user_id, session_id,
    self_mute, self_deaf, self_video, self_stream,
    server_mute, server_deaf, joined_at, updated_at
`

// UpsertGuildVoiceStateQuery inserts or moves a user's voice state within a guild,
// preserving existing server_mute and server_deaf flags on channel switch.
const UpsertGuildVoiceStateQuery = `
    INSERT INTO guild_voice_states (
        guild_id, channel_id, user_id, session_id,
        self_mute, self_deaf, self_video, self_stream,
        server_mute, server_deaf, joined_at, updated_at
    ) VALUES (
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        FALSE, FALSE, $9, $10
    )
    ON CONFLICT (guild_id, user_id) DO UPDATE SET
        channel_id  = EXCLUDED.channel_id,
        session_id  = EXCLUDED.session_id,
        self_mute   = EXCLUDED.self_mute,
        self_deaf   = EXCLUDED.self_deaf,
        self_video  = EXCLUDED.self_video,
        self_stream = EXCLUDED.self_stream,
        updated_at  = EXCLUDED.updated_at
    RETURNING ` + VoiceStateColumns

// GetGuildVoiceStateQuery fetches one user's active voice state in a guild.
const GetGuildVoiceStateQuery = `
    SELECT ` + VoiceStateColumns + `
    FROM guild_voice_states
    WHERE guild_id = $1 AND user_id = $2
`

// UpdateGuildVoiceStateQuery applies present voice state fields.
const UpdateGuildVoiceStateQuery = `
    UPDATE guild_voice_states
    SET
        self_mute   = CASE WHEN $3::boolean THEN $4::boolean ELSE self_mute END,
        self_deaf   = CASE WHEN $5::boolean THEN $6::boolean ELSE self_deaf END,
        self_video  = CASE WHEN $7::boolean THEN $8::boolean ELSE self_video END,
        self_stream = CASE WHEN $9::boolean THEN $10::boolean ELSE self_stream END,
        server_mute = CASE WHEN $11::boolean THEN $12::boolean ELSE server_mute END,
        server_deaf = CASE WHEN $13::boolean THEN $14::boolean ELSE server_deaf END,
        updated_at  = $15
    WHERE guild_id = $1 AND user_id = $2
    RETURNING ` + VoiceStateColumns

// DeleteGuildVoiceStateQuery removes one user's voice state and returns it.
const DeleteGuildVoiceStateQuery = `
    DELETE FROM guild_voice_states
    WHERE guild_id = $1 AND user_id = $2
    RETURNING ` + VoiceStateColumns

// DeleteGuildChannelVoiceStatesQuery removes all voice states in a channel.
const DeleteGuildChannelVoiceStatesQuery = `
    DELETE FROM guild_voice_states
    WHERE channel_id = $1
    RETURNING ` + VoiceStateColumns

// DeleteGuildVoiceStatesStatement removes all voice states in a guild.
const DeleteGuildVoiceStatesStatement = `
    DELETE FROM guild_voice_states
    WHERE guild_id = $1
`

// ListGuildVoiceStatesQuery returns active voice states in one guild.
const ListGuildVoiceStatesQuery = `
    SELECT ` + VoiceStateColumns + `
    FROM guild_voice_states
    WHERE guild_id = $1
    ORDER BY channel_id ASC, joined_at ASC, user_id ASC
`

// ListGuildVoiceStatesByChannelsQuery returns active voice states for a channel set.
const ListGuildVoiceStatesByChannelsQuery = `
    SELECT ` + VoiceStateColumns + `
    FROM guild_voice_states
    WHERE channel_id = ANY($1)
    ORDER BY guild_id ASC, channel_id ASC, joined_at ASC, user_id ASC
`
