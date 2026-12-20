package server

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

func TestGuildRoleMetadataCreateUpdateAndIdempotency(t *testing.T) {
	fakeStore := roleTestStore()
	publisher := new(fakePublisher)
	srv := newTestGuildServer(t, fakeStore, publisher)

	// Color > 0xFFFFFF is rejected.
	badReq := new(guildv1.CreateGuildRoleRequest)
	badReq.SetGuildId(10)
	badReq.SetActorUserId(1001)
	badReq.SetName("bad-color")
	badReq.SetColor(0x1000000)
	_, err := srv.CreateGuildRole(t.Context(), badReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Create role with extended metadata and idempotency key.
	createReq := new(guildv1.CreateGuildRoleRequest)
	createReq.SetGuildId(10)
	createReq.SetActorUserId(1001)
	createReq.SetName("helpers")
	createReq.SetPermissions(PermissionViewChannel | PermissionManageThreads)
	createReq.SetColor(0x3498DB)
	createReq.SetHoist(true)
	createReq.SetMentionable(true)
	createReq.SetIdempotencyKey("role-meta-1")

	resp, err := srv.CreateGuildRole(t.Context(), createReq)
	require.NoError(t, err)
	role := resp.GetRole()
	require.Equal(t, uint32(0x3498DB), role.GetColor())
	require.True(t, role.GetHoist())
	require.True(t, role.GetMentionable())

	var createdEvt eventEnvelope[guildRolePayload]
	require.NoError(t, json.Unmarshal(publisher.onlyRecord(t).payload, &createdEvt))
	require.Equal(t, EventTypeGuildRoleCreated, createdEvt.Type)
	require.Equal(t, uint32(0x3498DB), createdEvt.Data.Color)
	require.True(t, createdEvt.Data.Hoist)
	require.True(t, createdEvt.Data.Mentionable)

	// Reusing the same idempotency key with different metadata is rejected.
	conflictReq := new(guildv1.CreateGuildRoleRequest)
	conflictReq.SetGuildId(10)
	conflictReq.SetActorUserId(1001)
	conflictReq.SetName("helpers")
	conflictReq.SetPermissions(PermissionViewChannel | PermissionManageThreads)
	conflictReq.SetColor(0xFF0000)
	conflictReq.SetHoist(true)
	conflictReq.SetMentionable(true)
	conflictReq.SetIdempotencyKey("role-meta-1")
	_, err = srv.CreateGuildRole(t.Context(), conflictReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Partial update changes only hoist, preserving color and mentionable.
	updateReq := new(guildv1.UpdateGuildRoleRequest)
	updateReq.SetGuildId(10)
	updateReq.SetActorUserId(1001)
	updateReq.SetRoleId(role.GetId())
	updateReq.SetHoist(false)
	updateResp, err := srv.UpdateGuildRole(t.Context(), updateReq)
	require.NoError(t, err)
	updated := updateResp.GetRole()
	require.Equal(t, uint32(0x3498DB), updated.GetColor())
	require.False(t, updated.GetHoist())
	require.True(t, updated.GetMentionable())

	// Audit logs recorded both role creation and update.
	require.Len(t, fakeStore.auditLogs, 2)
	require.Equal(t, int32(guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_ROLE_CREATE), fakeStore.auditLogs[0].ActionType)
	require.Equal(t, int32(guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_ROLE_UPDATE), fakeStore.auditLogs[1].ActionType)
}

func TestGuildChannelMetadataAndSlowmodeAuthorization(t *testing.T) {
	fakeStore := roleTestStore()
	publisher := new(fakePublisher)
	srv := newTestGuildServer(t, fakeStore, publisher)

	// Reject rate_limit_per_user > 21600 and < 0.
	badSlow := new(guildv1.CreateGuildChannelRequest)
	badSlow.SetGuildId(10)
	badSlow.SetActorUserId(1001)
	badSlow.SetName("slow")
	badSlow.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT)
	badSlow.SetRateLimitPerUser(21601)
	badSlow.SetExpectedChannelLayoutRevision(1)
	_, err := srv.CreateGuildChannel(t.Context(), badSlow)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	badSlow.SetRateLimitPerUser(-1)
	_, err = srv.CreateGuildChannel(t.Context(), badSlow)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Reject rate_limit_per_user > 0 on voice channel.
	badVoice := new(guildv1.CreateGuildChannelRequest)
	badVoice.SetGuildId(10)
	badVoice.SetActorUserId(1001)
	badVoice.SetName("voice")
	badVoice.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE)
	badVoice.SetRateLimitPerUser(5)
	badVoice.SetExpectedChannelLayoutRevision(1)
	_, err = srv.CreateGuildChannel(t.Context(), badVoice)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Reject nsfw=true on category channel.
	badCat := new(guildv1.CreateGuildChannelRequest)
	badCat.SetGuildId(10)
	badCat.SetActorUserId(1001)
	badCat.SetName("cat")
	badCat.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_CATEGORY)
	badCat.SetNsfw(true)
	badCat.SetExpectedChannelLayoutRevision(1)
	_, err = srv.CreateGuildChannel(t.Context(), badCat)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Create text channel with rate_limit_per_user and nsfw.
	createReq := new(guildv1.CreateGuildChannelRequest)
	createReq.SetGuildId(10)
	createReq.SetActorUserId(1001)
	createReq.SetName("general")
	createReq.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT)
	createReq.SetRateLimitPerUser(30)
	createReq.SetNsfw(true)
	createReq.SetExpectedChannelLayoutRevision(1)
	createResp, err := srv.CreateGuildChannel(t.Context(), createReq)
	require.NoError(t, err)
	ch := createResp.GetChannel()
	require.Equal(t, int32(30), ch.GetRateLimitPerUser())
	require.True(t, ch.GetNsfw())

	// Metadata-only update does not require expected_channel_layout_revision.
	updateReq := new(guildv1.UpdateGuildChannelRequest)
	updateReq.SetChannelId(ch.GetId())
	updateReq.SetActorUserId(1001)
	updateReq.SetRateLimitPerUser(15)
	updateResp, err := srv.UpdateGuildChannel(t.Context(), updateReq)
	require.NoError(t, err)
	require.Equal(t, int32(15), updateResp.GetChannel().GetRateLimitPerUser())
	require.True(t, updateResp.GetChannel().GetNsfw())
	require.False(t, updateResp.HasChannelLayoutRevision())

	// AuthorizeGuildChannel reports updated rate_limit_per_user.
	authReq := new(guildv1.AuthorizeGuildChannelRequest)
	authReq.SetChannelId(ch.GetId())
	authReq.SetUserId(1002)
	authReq.SetPermission(PermissionSendMessages)
	authResp, err := srv.AuthorizeGuildChannel(t.Context(), authReq)
	require.NoError(t, err)
	require.True(t, authResp.GetAllowed())
	require.Equal(t, int32(15), authResp.GetRateLimitPerUser())
}

func TestUpdateGuildMemberModerationTimeoutAndAuditLog(t *testing.T) {
	fakeStore := roleTestStore()
	fakeStore.members[10][1003] = &model.GuildMember{GuildID: 10, UserID: 1003, Revision: 1, JoinedAt: 1}
	fakeStore.members[10][1004] = &model.GuildMember{GuildID: 10, UserID: 1004, Revision: 1, JoinedAt: 1}
	fakeStore.roles[10][20] = testRole(20, 10, "mod", PermissionManageNicknames|PermissionModerateMembers|PermissionViewAuditLog, 5)
	fakeStore.roles[10][21] = testRole(21, 10, "admin", PermissionAdministrator, 3)
	fakeStore.roles[10][22] = testRole(22, 10, "everyone-ext", PermissionManageMessages|PermissionMentionEveryone|PermissionManageThreads, 1)
	require.NoError(t, fakeStore.AddGuildMemberRole(t.Context(), 10, 1002, 20, 1))
	require.NoError(t, fakeStore.AddGuildMemberRole(t.Context(), 10, 1004, 21, 1))
	require.NoError(t, fakeStore.AddGuildMemberRole(t.Context(), 10, 1003, 22, 1))
	ch, err := fakeStore.CreateGuildChannel(t.Context(), 500, 10, "chat", int32(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT), 0, "", 0, 1)
	require.NoError(t, err)

	publisher := new(fakePublisher)
	userClient := new(fakeUserClient)
	srv := newTestGuildServerWithUser(t, fakeStore, publisher, userClient)

	// Empty update rejected.
	emptyReq := new(guildv1.UpdateGuildMemberRequest)
	emptyReq.SetGuildId(10)
	emptyReq.SetActorUserId(1003)
	_, err = srv.UpdateGuildMember(t.Context(), emptyReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Self nickname update works without MANAGE_NICKNAMES and does not emit audit log.
	selfNick := new(guildv1.UpdateGuildMemberRequest)
	selfNick.SetGuildId(10)
	selfNick.SetActorUserId(1003)
	selfNick.SetNickname("self-nick")
	selfResp, err := srv.UpdateGuildMember(t.Context(), selfNick)
	require.NoError(t, err)
	require.Equal(t, "self-nick", selfResp.GetMember().GetNickname())
	require.Empty(t, fakeStore.auditLogs)

	// Self timeout rejected.
	selfTimeout := new(guildv1.UpdateGuildMemberRequest)
	selfTimeout.SetGuildId(10)
	selfTimeout.SetActorUserId(1003)
	selfTimeout.SetCommunicationDisabledUntil(time.Now().Add(time.Hour).UnixMilli())
	_, err = srv.UpdateGuildMember(t.Context(), selfTimeout)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Non-moderator cannot edit another member's nickname or timeout (rejected before calling UserClient).
	callsBefore := userClient.batchCalls
	unauthReq := new(guildv1.UpdateGuildMemberRequest)
	unauthReq.SetGuildId(10)
	unauthReq.SetActorUserId(1003)
	unauthReq.SetTargetUserId(1002)
	unauthReq.SetNickname("hacked")
	_, err = srv.UpdateGuildMember(t.Context(), unauthReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.Equal(t, callsBefore, userClient.batchCalls)

	// Moderator cannot time out owner or administrator.
	until := time.Now().Add(2 * time.Hour).UnixMilli()
	ownerTimeout := new(guildv1.UpdateGuildMemberRequest)
	ownerTimeout.SetGuildId(10)
	ownerTimeout.SetActorUserId(1002)
	ownerTimeout.SetTargetUserId(1001)
	ownerTimeout.SetCommunicationDisabledUntil(until)
	_, err = srv.UpdateGuildMember(t.Context(), ownerTimeout)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	adminTimeout := new(guildv1.UpdateGuildMemberRequest)
	adminTimeout.SetGuildId(10)
	adminTimeout.SetActorUserId(1002)
	adminTimeout.SetTargetUserId(1004)
	adminTimeout.SetCommunicationDisabledUntil(until)
	_, err = srv.UpdateGuildMember(t.Context(), adminTimeout)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Past, negative, and >28d timeout rejected.
	for _, invalidUntil := range []int64{-5, time.Now().Add(-time.Minute).UnixMilli(), time.Now().Add(29 * 24 * time.Hour).UnixMilli()} {
		badTimeout := new(guildv1.UpdateGuildMemberRequest)
		badTimeout.SetGuildId(10)
		badTimeout.SetActorUserId(1002)
		badTimeout.SetTargetUserId(1003)
		badTimeout.SetCommunicationDisabledUntil(invalidUntil)
		_, err = srv.UpdateGuildMember(t.Context(), badTimeout)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}

	// Moderator edits nickname and times out member 1003.
	modReq := new(guildv1.UpdateGuildMemberRequest)
	modReq.SetGuildId(10)
	modReq.SetActorUserId(1002)
	modReq.SetTargetUserId(1003)
	modReq.SetNickname("muted-user")
	modReq.SetCommunicationDisabledUntil(until)
	modReq.SetReason("spamming")
	modResp, err := srv.UpdateGuildMember(t.Context(), modReq)
	require.NoError(t, err)
	require.Equal(t, "muted-user", modResp.GetMember().GetNickname())
	require.Equal(t, until, modResp.GetMember().GetCommunicationDisabledUntil())

	// Timed-out member retains VIEW_CHANNEL but loses write permissions.
	authView := new(guildv1.AuthorizeGuildChannelRequest)
	authView.SetChannelId(ch.ID)
	authView.SetUserId(1003)
	authView.SetPermission(PermissionViewChannel)
	viewResp, err := srv.AuthorizeGuildChannel(t.Context(), authView)
	require.NoError(t, err)
	require.True(t, viewResp.GetAllowed())
	require.Equal(t, PermissionViewChannel, viewResp.GetPermissions())

	for _, writePerm := range []uint64{PermissionSendMessages, PermissionManageMessages, PermissionMentionEveryone, PermissionManageThreads} {
		authWrite := new(guildv1.AuthorizeGuildChannelRequest)
		authWrite.SetChannelId(ch.ID)
		authWrite.SetUserId(1003)
		authWrite.SetPermission(writePerm)
		writeResp, err := srv.AuthorizeGuildChannel(t.Context(), authWrite)
		require.NoError(t, err)
		require.False(t, writeResp.GetAllowed())
	}

	// Clearing timeout restores write permissions.
	clearReq := new(guildv1.UpdateGuildMemberRequest)
	clearReq.SetGuildId(10)
	clearReq.SetActorUserId(1002)
	clearReq.SetTargetUserId(1003)
	clearReq.SetCommunicationDisabledUntil(0)
	clearResp, err := srv.UpdateGuildMember(t.Context(), clearReq)
	require.NoError(t, err)
	require.Equal(t, int64(0), clearResp.GetMember().GetCommunicationDisabledUntil())
	require.Equal(t, "muted-user", clearResp.GetMember().GetNickname())

	authSend := new(guildv1.AuthorizeGuildChannelRequest)
	authSend.SetChannelId(ch.ID)
	authSend.SetUserId(1003)
	authSend.SetPermission(PermissionSendMessages)
	sendResp, err := srv.AuthorizeGuildChannel(t.Context(), authSend)
	require.NoError(t, err)
	require.True(t, sendResp.GetAllowed())

	// Audit log contains both moderator updates with VIEW_AUDIT_LOG enforcement.
	listNoPerm := new(guildv1.ListGuildAuditLogsRequest)
	listNoPerm.SetGuildId(10)
	listNoPerm.SetActorUserId(1003)
	_, err = srv.ListGuildAuditLogs(t.Context(), listNoPerm)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	listReq := new(guildv1.ListGuildAuditLogsRequest)
	listReq.SetGuildId(10)
	listReq.SetActorUserId(1002)
	listReq.SetActionType(guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_MEMBER_UPDATE)
	listReq.SetTargetId(1003)
	listReq.SetLimit(1)
	page1, err := srv.ListGuildAuditLogs(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, page1.GetEntries(), 1)
	require.True(t, page1.HasNextCursor())

	// Reusing cursor with different filter is rejected.
	badCursorReq := new(guildv1.ListGuildAuditLogsRequest)
	badCursorReq.SetGuildId(10)
	badCursorReq.SetActorUserId(1002)
	badCursorReq.SetActionType(guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_ROLE_CREATE)
	badCursorReq.SetCursor(page1.GetNextCursor())
	_, err = srv.ListGuildAuditLogs(t.Context(), badCursorReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Valid next page returns the first entry with reason "spamming".
	listReq.SetCursor(page1.GetNextCursor())
	page2, err := srv.ListGuildAuditLogs(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, page2.GetEntries(), 1)
	require.Equal(t, "spamming", page2.GetEntries()[0].GetReason())
	require.False(t, page2.HasNextCursor())
}

func TestSearchGuildMentionUsersAdvancesAcrossSubstringRank(t *testing.T) {
	fakeStore := roleTestStore()
	ch, err := fakeStore.CreateGuildChannel(t.Context(), 500, 10, "chat", int32(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT), 0, "", 0, 1)
	require.NoError(t, err)

	// Populate > mentionSearchCandidateBatch (100) substring matches that are denied visibility
	// followed by one visible substring match, verifying cursor advancement does not loop on rank 2.
	for i := range mentionSearchCandidateBatch + 5 {
		userID := int64(2000 + i)
		fakeStore.members[10][userID] = &model.GuildMember{GuildID: 10, UserID: userID, Revision: 1, JoinedAt: 1}
		require.NoError(t, fakeStore.UpsertGuildMemberProfile(t.Context(), &model.GuildMemberProfile{
			GuildID: 10, UserID: userID, Username: fmt.Sprintf("user_%03d_cordis", i), Name: "Member",
			UsernameSearch: fmt.Sprintf("user_%03d_cordis", i), NameSearch: "member", ProfileUpdatedAt: 1,
		}))
		if i < mentionSearchCandidateBatch {
			_, err = fakeStore.UpsertGuildChannelPermissionOverwrite(t.Context(), &model.ChannelPermissionOverwrite{
				ChannelID: ch.ID, GuildID: 10,
				AppliesTo:   int32(guildv1.GuildPermissionOverwriteType_GUILD_PERMISSION_OVERWRITE_TYPE_MEMBER),
				AppliesToID: userID, Deny: PermissionViewChannel, CreatedAt: 1,
			})
			require.NoError(t, err)
		}
	}

	srv := newTestGuildServer(t, fakeStore, new(fakePublisher))
	req := new(guildv1.SearchGuildMentionUsersRequest)
	req.SetGuildId(10)
	req.SetActorUserId(1001)
	req.SetChannelId(ch.ID)
	req.SetQuery("cordis")
	req.SetLimit(5)

	resp, err := srv.SearchGuildMentionUsers(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, resp.GetUsers(), 5)
	require.Equal(t, int64(2000+mentionSearchCandidateBatch), resp.GetUsers()[0].GetUserId())

	// Direct check of match rank helper.
	require.Equal(t, int32(0), mentionSearchMatchRank(&model.GuildMemberProfile{UsernameSearch: "cordis_dev"}, "cordis"))
	require.Equal(t, int32(1), mentionSearchMatchRank(&model.GuildMemberProfile{UsernameSearch: "alice", NicknameSearch: "cordis_mod"}, "cordis"))
	require.Equal(t, int32(2), mentionSearchMatchRank(&model.GuildMemberProfile{UsernameSearch: "x_cordis_y", NameSearch: "bob"}, "cordis"))
}

func TestSearchGuildMentionRolesRespectsMentionableFlag(t *testing.T) {
	fakeStore := roleTestStore()
	priv := testRole(21, 10, "staff-private", 0, 2)
	pub := testRole(22, 10, "staff-public", 0, 1)
	pub.Mentionable = true
	perm := testRole(23, 10, "pinger", PermissionMentionEveryone, 3)
	fakeStore.roles[10][21] = priv
	fakeStore.roles[10][22] = pub
	fakeStore.roles[10][23] = perm
	fakeStore.members[10][1003] = &model.GuildMember{GuildID: 10, UserID: 1003, Revision: 1, JoinedAt: 1}
	require.NoError(t, fakeStore.AddGuildMemberRole(t.Context(), 10, 1003, 23, 1))

	srv := newTestGuildServer(t, fakeStore, nil)

	// Regular member sees only mentionable roles.
	req := new(guildv1.SearchGuildMentionRolesRequest)
	req.SetGuildId(10)
	req.SetActorUserId(1002)
	req.SetQuery("staff")
	resp, err := srv.SearchGuildMentionRoles(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, resp.GetRoles(), 1)
	require.Equal(t, int64(22), resp.GetRoles()[0].GetId())

	// Member with MENTION_EVERYONE sees both.
	req.SetActorUserId(1003)
	resp, err = srv.SearchGuildMentionRoles(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, resp.GetRoles(), 2)
}
