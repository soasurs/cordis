package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
)

func TestAPIGuildRoleAndChannelMetadataForwarding(t *testing.T) {
	role := internalGuildRole()
	role.SetColor(0xABCDEF)
	role.SetHoist(true)
	role.SetMentionable(true)
	channel := internalGuildChannel()
	channel.SetRateLimitPerUser(12)
	channel.SetNsfw(true)

	guildClient := &fakeGuildClient{
		createRoleFn: func(_ *guildv1.CreateGuildRoleRequest) (*guildv1.CreateGuildRoleResponse, error) {
			resp := new(guildv1.CreateGuildRoleResponse)
			resp.SetRole(role)
			return resp, nil
		},
		updateRoleFn: func(_ *guildv1.UpdateGuildRoleRequest) (*guildv1.UpdateGuildRoleResponse, error) {
			resp := new(guildv1.UpdateGuildRoleResponse)
			resp.SetRole(role)
			return resp, nil
		},
		createChannelFn: func(_ *guildv1.CreateGuildChannelRequest) (*guildv1.CreateGuildChannelResponse, error) {
			resp := new(guildv1.CreateGuildChannelResponse)
			resp.SetChannel(channel)
			resp.SetChannelLayoutRevision(2)
			return resp, nil
		},
		updateChannelFn: func(_ *guildv1.UpdateGuildChannelRequest) (*guildv1.UpdateGuildChannelResponse, error) {
			resp := new(guildv1.UpdateGuildChannelResponse)
			resp.SetChannel(channel)
			return resp, nil
		},
	}

	client, closeServer := newGuildHTTPClient(t, guildClient)
	defer closeServer()

	createRoleReq := new(apiv1.CreateGuildRoleRequest)
	createRoleReq.SetGuildId(3001)
	createRoleReq.SetName("mod")
	createRoleReq.SetColor(0xABCDEF)
	createRoleReq.SetHoist(true)
	createRoleReq.SetMentionable(true)
	createRoleResp, err := client.CreateGuildRole(t.Context(), createRoleReq)
	require.NoError(t, err)
	require.True(t, guildClient.createRoleRequest.HasColor())
	require.True(t, guildClient.createRoleRequest.HasHoist())
	require.True(t, guildClient.createRoleRequest.HasMentionable())
	require.Equal(t, uint32(0xABCDEF), createRoleResp.GetRole().GetColor())
	require.True(t, createRoleResp.GetRole().GetHoist())
	require.True(t, createRoleResp.GetRole().GetMentionable())

	updateRoleReq := new(apiv1.UpdateGuildRoleRequest)
	updateRoleReq.SetGuildId(3001)
	updateRoleReq.SetRoleId(4001)
	updateRoleReq.SetHoist(false)
	_, err = client.UpdateGuildRole(t.Context(), updateRoleReq)
	require.NoError(t, err)
	require.False(t, guildClient.updateRoleReq.HasColor())
	require.True(t, guildClient.updateRoleReq.HasHoist())
	require.False(t, guildClient.updateRoleReq.GetHoist())
	require.False(t, guildClient.updateRoleReq.HasMentionable())

	createChReq := new(apiv1.CreateGuildChannelRequest)
	createChReq.SetGuildId(3001)
	createChReq.SetName("general")
	createChReq.SetType(apiv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT)
	createChReq.SetRateLimitPerUser(12)
	createChReq.SetNsfw(true)
	createChResp, err := client.CreateGuildChannel(t.Context(), createChReq)
	require.NoError(t, err)
	require.True(t, guildClient.createChannelRequest.HasRateLimitPerUser())
	require.True(t, guildClient.createChannelRequest.HasNsfw())
	require.Equal(t, int32(12), createChResp.GetChannel().GetRateLimitPerUser())
	require.True(t, createChResp.GetChannel().GetNsfw())

	updateChReq := new(apiv1.UpdateGuildChannelRequest)
	updateChReq.SetChannelId(5001)
	updateChReq.SetRateLimitPerUser(0)
	_, err = client.UpdateGuildChannel(t.Context(), updateChReq)
	require.NoError(t, err)
	require.True(t, guildClient.updateChannelReq.HasRateLimitPerUser())
	require.Equal(t, int32(0), guildClient.updateChannelReq.GetRateLimitPerUser())
	require.False(t, guildClient.updateChannelReq.HasNsfw())
}

func TestAPIUpdateGuildMemberAndListAuditLogs(t *testing.T) {
	member := internalGuildMember()
	member.SetUserId(1002)
	member.SetNickname("timed-out")
	member.SetCommunicationDisabledUntil(999999)

	entry := new(guildv1.GuildAuditLogEntry)
	entry.SetId(7001)
	entry.SetGuildId(3001)
	entry.SetActorUserId(1001)
	entry.SetActionType(guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_MEMBER_UPDATE)
	entry.SetTargetType("member")
	entry.SetTargetId(1002)
	entry.SetReason("cool down")
	entry.SetChangesJson(`{"communication_disabled_until":999999}`)
	entry.SetCreatedAt(8001)

	guildClient := &fakeGuildClient{
		updateMemberFn: func(_ *guildv1.UpdateGuildMemberRequest) (*guildv1.UpdateGuildMemberResponse, error) {
			resp := new(guildv1.UpdateGuildMemberResponse)
			resp.SetMember(member)
			return resp, nil
		},
		listAuditLogsFn: func(_ *guildv1.ListGuildAuditLogsRequest) (*guildv1.ListGuildAuditLogsResponse, error) {
			resp := new(guildv1.ListGuildAuditLogsResponse)
			resp.SetEntries([]*guildv1.GuildAuditLogEntry{entry})
			resp.SetNextCursor("next-audit")
			return resp, nil
		},
	}

	client, closeServer := newGuildHTTPClient(t, guildClient)
	defer closeServer()

	updateReq := new(apiv1.UpdateGuildMemberRequest)
	updateReq.SetGuildId(3001)
	updateReq.SetUserId(1002)
	updateReq.SetCommunicationDisabledUntil(999999)
	updateReq.SetReason("cool down")
	updateResp, err := client.UpdateGuildMember(t.Context(), updateReq)
	require.NoError(t, err)
	require.Equal(t, int64(1001), guildClient.updateMemberRequest.GetActorUserId())
	require.Equal(t, int64(1002), guildClient.updateMemberRequest.GetTargetUserId())
	require.False(t, guildClient.updateMemberRequest.HasNickname())
	require.True(t, guildClient.updateMemberRequest.HasCommunicationDisabledUntil())
	require.Equal(t, int64(999999), guildClient.updateMemberRequest.GetCommunicationDisabledUntil())
	require.Equal(t, "cool down", guildClient.updateMemberRequest.GetReason())
	require.Equal(t, int64(999999), updateResp.GetMember().GetCommunicationDisabledUntil())
	require.Equal(t, int64(1002), updateResp.GetMember().GetProfile().GetUserId())

	listReq := new(apiv1.ListGuildAuditLogsRequest)
	listReq.SetGuildId(3001)
	listReq.SetActionType(apiv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_MEMBER_UPDATE)
	listReq.SetActorUserId(1001)
	listReq.SetTargetId(1002)
	listReq.SetCursor("cur-1")
	listReq.SetLimit(25)
	listResp, err := client.ListGuildAuditLogs(t.Context(), listReq)
	require.NoError(t, err)
	require.Equal(t, int64(1001), guildClient.listAuditLogsReq.GetActorUserId())
	require.Equal(t, int64(1001), guildClient.listAuditLogsReq.GetFilterActorUserId())
	require.Equal(t, int64(1002), guildClient.listAuditLogsReq.GetTargetId())
	require.Equal(t, "cur-1", guildClient.listAuditLogsReq.GetCursor())
	require.Equal(t, int32(25), guildClient.listAuditLogsReq.GetLimit())
	require.Equal(t, "next-audit", listResp.GetNextCursor())
	require.Len(t, listResp.GetEntries(), 1)
	require.Equal(t, int64(1001), listResp.GetEntries()[0].GetActor().GetUserId())
	require.Equal(t, "cool down", listResp.GetEntries()[0].GetReason())
}
