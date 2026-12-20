package realtime

const (
	EventGuildCreated                 = "guild.created"
	EventGuildUpdated                 = "guild.updated"
	EventGuildDeleted                 = "guild.deleted"
	EventGuildMemberJoined            = "guild.member.joined"
	EventGuildMemberUpdated           = "guild.member.updated"
	EventGuildMemberRemoved           = "guild.member.removed"
	EventGuildMemberBanned            = "guild.member.banned"
	EventGuildMemberUnbanned          = "guild.member.unbanned"
	EventGuildRoleCreated             = "guild.role.created"
	EventGuildRoleUpdated             = "guild.role.updated"
	EventGuildRoleDeleted             = "guild.role.deleted"
	EventGuildMemberRolesUpdated      = "guild.member.roles.updated"
	EventGuildChannelCreated          = "guild.channel.created"
	EventGuildChannelUpdated          = "guild.channel.updated"
	EventGuildChannelDeleted          = "guild.channel.deleted"
	EventGuildChannelOverwriteUpdated = "guild.channel.overwrite.updated"
	EventGuildChannelOverwriteDeleted = "guild.channel.overwrite.deleted"

	EventMessageCreated         = "message.created"
	EventMessageUpdated         = "message.updated"
	EventMessageDeleted         = "message.deleted"
	EventMessageDeletedBulk     = "message.deleted.bulk"
	EventMessageReadUpdated     = "message.read.updated"
	EventMessageReactionAdded   = "message.reaction.added"
	EventMessageReactionRemoved = "message.reaction.removed"
	EventMessagePinned          = "message.pinned"
	EventMessageUnpinned        = "message.unpinned"

	EventThreadCreated = "thread.created"
	EventThreadUpdated = "thread.updated"
	EventThreadDeleted = "thread.deleted"

	EventTypingStarted = "typing.started"

	EventNotificationSettingUpdated = "notification.setting.updated"

	EventRelationshipUpdated = "relationship.updated"
	EventRelationshipRemoved = "relationship.removed"

	EventUserProfileUpdated = "user.profile.updated"

	EventDmChannelCreated = "dm.channel.created"

	EventPresenceUpdated           = "presence.updated"
	EventPresencePreferenceUpdated = "presence.preference.updated"

	EventVoiceStateUpdated = "voice.state.updated"
)
