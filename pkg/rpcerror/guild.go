package rpcerror

const (
	GuildDomain = "guild.cordis"

	GuildNotFound              = "guild_not_found"
	GuildPermissionDenied      = "guild_permission_denied"
	GuildInvalidRequest        = "guild_invalid_request"
	GuildMemberAlreadyExists   = "guild_member_already_exists"
	GuildInviteNotFound        = "guild_invite_not_found"
	GuildResourceLimitExceeded = "guild_resource_limit_exceeded"
	GuildChannelLayoutConflict = "guild_channel_layout_conflict"
	GuildIdempotencyKeyReused  = "guild_idempotency_key_reused"
	GuildVoiceUnavailable      = "voice_unavailable"
)
