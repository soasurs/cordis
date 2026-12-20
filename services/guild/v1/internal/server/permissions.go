package server

import (
	"context"
	"math"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

const (
	PermissionAdministrator   = uint64(guildv1.GuildPermission_GUILD_PERMISSION_ADMINISTRATOR)
	PermissionManageGuild     = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_GUILD)
	PermissionManageRoles     = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_ROLES)
	PermissionManageMembers   = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_MEMBERS)
	PermissionKickMembers     = uint64(guildv1.GuildPermission_GUILD_PERMISSION_KICK_MEMBERS)
	PermissionViewChannel     = uint64(guildv1.GuildPermission_GUILD_PERMISSION_VIEW_CHANNEL)
	PermissionSendMessages    = uint64(guildv1.GuildPermission_GUILD_PERMISSION_SEND_MESSAGES)
	PermissionManageChannels  = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_CHANNELS)
	PermissionManageMessages  = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_MESSAGES)
	PermissionBanMembers      = uint64(guildv1.GuildPermission_GUILD_PERMISSION_BAN_MEMBERS)
	PermissionCreateInvite    = uint64(guildv1.GuildPermission_GUILD_PERMISSION_CREATE_INVITE)
	PermissionMentionEveryone = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MENTION_EVERYONE)
	PermissionViewAuditLog    = uint64(guildv1.GuildPermission_GUILD_PERMISSION_VIEW_AUDIT_LOG)
	PermissionManageNicknames = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_NICKNAMES)
	PermissionModerateMembers = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MODERATE_MEMBERS)
	PermissionManageThreads   = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_THREADS)
	PermissionConnect         = uint64(guildv1.GuildPermission_GUILD_PERMISSION_CONNECT)
	PermissionSpeak           = uint64(guildv1.GuildPermission_GUILD_PERMISSION_SPEAK)
	PermissionMuteMembers     = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MUTE_MEMBERS)
)

const AllGuildPermissions = PermissionAdministrator |
	PermissionManageGuild |
	PermissionManageRoles |
	PermissionManageMembers |
	PermissionKickMembers |
	PermissionViewChannel |
	PermissionSendMessages |
	PermissionManageChannels |
	PermissionManageMessages |
	PermissionBanMembers |
	PermissionCreateInvite |
	PermissionMentionEveryone |
	PermissionViewAuditLog |
	PermissionManageNicknames |
	PermissionModerateMembers |
	PermissionManageThreads |
	PermissionConnect |
	PermissionSpeak |
	PermissionMuteMembers

const AllChannelPermissions = PermissionViewChannel |
	PermissionSendMessages |
	PermissionManageChannels |
	PermissionManageMessages |
	PermissionMentionEveryone |
	PermissionManageThreads |
	PermissionConnect |
	PermissionSpeak |
	PermissionMuteMembers

type memberAuthority struct {
	Guild                      *model.Guild
	Permissions                uint64
	HighestRole                int32
	IsOwner                    bool
	CommunicationDisabledUntil int64
}

func loadMemberAuthority(
	ctx context.Context,
	guildStore store.Store,
	guildID, userID int64,
) (memberAuthority, error) {
	authority, _, err := loadMemberAuthorityAndRoles(ctx, guildStore, guildID, userID)
	return authority, err
}

func loadMemberAuthorityAndRoles(
	ctx context.Context,
	guildStore store.Store,
	guildID, userID int64,
) (memberAuthority, []*model.Role, error) {
	guild, err := guildStore.GetGuildForMember(ctx, guildID, userID)
	if err != nil {
		return memberAuthority{}, nil, err
	}
	if guild.OwnerID == userID {
		return memberAuthorityFromRoles(guild, nil, userID), nil, nil
	}
	member, err := guildStore.GetGuildMember(ctx, guildID, userID)
	if err != nil {
		return memberAuthority{}, nil, err
	}
	roles, err := guildStore.ListGuildMemberRoles(ctx, guildID, userID)
	if err != nil {
		return memberAuthority{}, nil, err
	}
	authority := memberAuthorityFromRoles(guild, roles, userID)
	authority.CommunicationDisabledUntil = member.CommunicationDisabledUntil
	return authority, roles, nil
}

func memberAuthorityFromRoles(guild *model.Guild, roles []*model.Role, userID int64) memberAuthority {
	if guild.OwnerID == userID {
		return memberAuthority{
			Guild:       guild,
			Permissions: AllGuildPermissions,
			HighestRole: math.MaxInt32,
			IsOwner:     true,
		}
	}
	var permissions uint64
	var highestRole int32
	for _, role := range roles {
		permissions |= role.Permissions
		if !role.IsDefault && role.Position > highestRole {
			highestRole = role.Position
		}
	}
	if permissions&PermissionAdministrator != 0 {
		permissions = AllGuildPermissions
	}
	return memberAuthority{
		Guild:       guild,
		Permissions: permissions,
		HighestRole: highestRole,
	}
}

func (authority memberAuthority) has(permission uint64) bool {
	return authority.IsOwner ||
		authority.Permissions&PermissionAdministrator != 0 ||
		authority.Permissions&permission == permission
}

func (authority memberAuthority) canManageRole(role *model.Role) bool {
	if authority.IsOwner {
		return true
	}
	// A role manager may only change roles strictly below their highest role.
	// Keeping equality forbidden prevents peers from modifying each other.
	return role != nil && !role.IsDefault && authority.HighestRole > role.Position
}

func (authority memberAuthority) canGrantPermissions(permissions uint64) bool {
	if authority.IsOwner || authority.Permissions&PermissionAdministrator != 0 {
		return true
	}
	// Manage Roles authorizes role operations, but it must not be usable to
	// manufacture permissions the actor does not already hold.
	return permissions&^authority.Permissions == 0
}

func canManageMember(actor memberAuthority, target memberAuthority) bool {
	if actor.IsOwner {
		return true
	}
	if target.IsOwner {
		return false
	}
	// Permissions decide what action is available; hierarchy decides who it
	// may affect. Requiring a strict ordering avoids same-level moderation.
	return actor.HighestRole > target.HighestRole
}

func applyOverwrite(permissions, deny, allow uint64) uint64 {
	return permissions&^deny | allow
}

func channelPermissions(authority memberAuthority, roles []*model.Role, overwrites []*model.ChannelPermissionOverwrite, userID int64) uint64 {
	if authority.IsOwner || authority.Permissions&PermissionAdministrator != 0 {
		return AllGuildPermissions
	}

	permissions := authority.Permissions
	roleIDs := make(map[int64]struct{}, len(roles))
	for _, role := range roles {
		roleIDs[role.ID] = struct{}{}
	}

	// Channel overwrites intentionally follow a fixed precedence:
	// @everyone, all assigned roles aggregated together, then the member.
	// Aggregating role denies/allows before applying them makes the result
	// independent from role ordering.
	for _, overwrite := range overwrites {
		if overwrite.AppliesTo == int32(guildv1.GuildPermissionOverwriteType_GUILD_PERMISSION_OVERWRITE_TYPE_ROLE) &&
			overwrite.AppliesToID == authority.Guild.ID {
			permissions = applyOverwrite(permissions, overwrite.Deny, overwrite.Allow)
			break
		}
	}
	var roleDeny, roleAllow uint64
	for _, overwrite := range overwrites {
		if overwrite.AppliesTo != int32(guildv1.GuildPermissionOverwriteType_GUILD_PERMISSION_OVERWRITE_TYPE_ROLE) {
			continue
		}
		if _, assigned := roleIDs[overwrite.AppliesToID]; assigned && overwrite.AppliesToID != authority.Guild.ID {
			roleDeny |= overwrite.Deny
			roleAllow |= overwrite.Allow
		}
	}
	permissions = applyOverwrite(permissions, roleDeny, roleAllow)
	for _, overwrite := range overwrites {
		if overwrite.AppliesTo == int32(guildv1.GuildPermissionOverwriteType_GUILD_PERMISSION_OVERWRITE_TYPE_MEMBER) &&
			overwrite.AppliesToID == userID {
			permissions = applyOverwrite(permissions, overwrite.Deny, overwrite.Allow)
			break
		}
	}
	if permissions&PermissionViewChannel == 0 {
		permissions &^= PermissionSendMessages | PermissionManageMessages | PermissionConnect | PermissionSpeak | PermissionMuteMembers
	}
	return permissions
}
