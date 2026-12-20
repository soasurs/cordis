//go:build integration

package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

func testGuildGovernance(t *testing.T, s Store) {
	ctx := t.Context()
	now := time.Now().UnixMilli()
	const (
		guildID  = int64(39000)
		ownerID  = int64(49000)
		memberID = int64(49001)
		subID    = int64(49002)
		roleID   = int64(59000)
		chanID   = int64(69000)
	)

	_, err := s.CreateGuild(ctx, guildID, ownerID, "governance", now)
	require.NoError(t, err)
	_, err = s.CreateGuildMember(ctx, guildID, ownerID, now)
	require.NoError(t, err)
	_, err = s.CreateGuildMember(ctx, guildID, memberID, now)
	require.NoError(t, err)
	_, err = s.CreateGuildMember(ctx, guildID, subID, now)
	require.NoError(t, err)

	// Role metadata create + presence-aware update.
	role, err := s.CreateGuildRoleWithMetadata(ctx, CreateGuildRoleParams{
		RoleID: roleID, GuildID: guildID, Name: "mod", Permissions: 4096,
		Position: 1, Color: 0x336699, Hoist: true, Mentionable: true, CreatedAt: now,
	})
	require.NoError(t, err)
	require.Equal(t, uint32(0x336699), role.Color)
	require.True(t, role.Hoist)
	require.True(t, role.Mentionable)

	newHoist := false
	updatedRole, err := s.UpdateGuildRole(ctx, UpdateGuildRoleParams{
		GuildID: guildID, RoleID: roleID, Hoist: &newHoist, UpdatedAt: now + 1,
	})
	require.NoError(t, err)
	require.Equal(t, uint32(0x336699), updatedRole.Color)
	require.False(t, updatedRole.Hoist)
	require.True(t, updatedRole.Mentionable)

	// Channel metadata create + presence-aware update.
	ch, err := s.CreateGuildChannelWithMetadata(ctx, CreateGuildChannelParams{
		ChannelID: chanID, GuildID: guildID, Name: "slow", ChannelType: 1,
		Position: 0, Topic: "chat", RateLimitPerUser: 20, NSFW: true, CreatedAt: now,
	})
	require.NoError(t, err)
	require.Equal(t, int32(20), ch.RateLimitPerUser)
	require.True(t, ch.NSFW)

	newRate := int32(5)
	updatedCh, err := s.UpdateGuildChannel(ctx, UpdateGuildChannelParams{
		ChannelID: chanID, RateLimitPerUser: &newRate, UpdatedAt: now + 1,
	})
	require.NoError(t, err)
	require.Equal(t, int32(5), updatedCh.RateLimitPerUser)
	require.True(t, updatedCh.NSFW)

	// Member timeout partial updates and reset on rejoin.
	until := now + time.Hour.Milliseconds()
	updatedMember, err := s.UpdateGuildMember(ctx, UpdateGuildMemberParams{
		GuildID: guildID, UserID: memberID, CommunicationDisabledUntil: &until, UpdatedAt: now + 1,
	})
	require.NoError(t, err)
	require.Equal(t, until, updatedMember.CommunicationDisabledUntil)

	nick := "renamed"
	updatedMember, err = s.UpdateGuildMember(ctx, UpdateGuildMemberParams{
		GuildID: guildID, UserID: memberID, Nickname: &nick, UpdatedAt: now + 2,
	})
	require.NoError(t, err)
	require.Equal(t, "renamed", updatedMember.Nickname)
	require.Equal(t, until, updatedMember.CommunicationDisabledUntil)

	_, err = s.RemoveGuildMember(ctx, guildID, memberID, now+3)
	require.NoError(t, err)
	rejoined, err := s.CreateGuildMember(ctx, guildID, memberID, now+4)
	require.NoError(t, err)
	require.Equal(t, int64(0), rejoined.CommunicationDisabledUntil)

	// Audit log insert and filtered descending pagination.
	for i, entry := range []*model.GuildAuditLogEntry{
		{ID: 7001, GuildID: guildID, ActorUserID: ownerID, ActionType: 30, TargetType: "role", TargetID: roleID, ChangesJSON: `{"name":"mod"}`, CreatedAt: now},
		{ID: 7002, GuildID: guildID, ActorUserID: ownerID, ActionType: 23, TargetType: "member", TargetID: memberID, Reason: "spam", ChangesJSON: `{"communication_disabled_until":1}`, CreatedAt: now + 1},
		{ID: 7003, GuildID: guildID, ActorUserID: memberID, ActionType: 23, TargetType: "member", TargetID: subID, Reason: "caps", ChangesJSON: `{}`, CreatedAt: now + 2},
	} {
		require.NoError(t, s.CreateGuildAuditLog(ctx, entry), "entry %d", i)
	}

	page, err := s.ListGuildAuditLogs(ctx, ListGuildAuditLogsParams{
		GuildID: guildID, ActionType: 23, Limit: 1,
	})
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, int64(7003), page[0].ID)

	page2, err := s.ListGuildAuditLogs(ctx, ListGuildAuditLogsParams{
		GuildID: guildID, ActionType: 23, BeforeID: page[0].ID, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, page2, 1)
	require.Equal(t, int64(7002), page2[0].ID)
	require.Equal(t, "spam", page2[0].Reason)

	byActor, err := s.ListGuildAuditLogs(ctx, ListGuildAuditLogsParams{
		GuildID: guildID, ActorUserID: ownerID, TargetID: roleID, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, byActor, 1)
	require.Equal(t, int64(7001), byActor[0].ID)

	// pg_trgm substring search ranking & keyset pagination across ranks 0 -> 1 -> 2.
	require.NoError(t, s.UpsertGuildMemberProfile(ctx, &model.GuildMemberProfile{
		GuildID: guildID, UserID: ownerID, Username: "cordis_owner", Name: "Owner", ProfileUpdatedAt: 10,
	}))
	require.NoError(t, s.UpsertGuildMemberProfile(ctx, &model.GuildMemberProfile{
		GuildID: guildID, UserID: memberID, Username: "alpha", Name: "Cordis Fan", ProfileUpdatedAt: 10,
	}))
	require.NoError(t, s.UpsertGuildMemberProfile(ctx, &model.GuildMemberProfile{
		GuildID: guildID, UserID: subID, Username: "zz_cordis_zz", Name: "Sub", ProfileUpdatedAt: 10,
	}))

	// 1-char query stays prefix-only.
	single, err := s.SearchGuildMentionUsers(ctx, SearchGuildMentionUsersParams{
		GuildID: guildID, Query: "c", Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, single, 2)
	require.Equal(t, []int64{ownerID, memberID}, []int64{single[0].UserID, single[1].UserID})

	// >=2-char query returns rank 0, rank 1, then rank 2 substring match.
	all, err := s.SearchGuildMentionUsers(ctx, SearchGuildMentionUsersParams{
		GuildID: guildID, Query: "cordis", Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.Equal(t, []int64{ownerID, memberID, subID}, []int64{all[0].UserID, all[1].UserID, all[2].UserID})

	// Keyset continuation across rank 1 -> rank 2.
	afterRank1, err := s.SearchGuildMentionUsers(ctx, SearchGuildMentionUsersParams{
		GuildID: guildID, Query: "cordis", After: true,
		AfterMatchRank: 1, AfterUsername: "alpha", AfterUserID: memberID, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, afterRank1, 1)
	require.Equal(t, subID, afterRank1[0].UserID)
}
