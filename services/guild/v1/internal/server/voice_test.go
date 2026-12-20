package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/pkg/rpcerror"
	"github.com/soasurs/cordis/pkg/sfu"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

type fakeSFUIssuer struct {
	lastGrant sfu.Grant
}

func (f *fakeSFUIssuer) IssueToken(grant sfu.Grant) (sfu.ConnectionInfo, error) {
	f.lastGrant = grant
	return sfu.ConnectionInfo{
		URL:       "wss://sfu.test",
		Room:      grant.Room,
		Token:     "tok-" + grant.Identity,
		ExpiresAt: time.Now().Add(time.Hour).UnixMilli(),
	}, nil
}

func TestVoiceLifecyclePermissionsModerationAndCleanup(t *testing.T) {
	ctx := context.Background()
	st := newFakeStore()
	issuer := &fakeSFUIssuer{}
	srv := newTestGuildServer(t, st, new(fakePublisher))
	gs := srv.(*guildServer)
	gs.svcCtx.VoiceIssuer = issuer

	// Create guild as owner 1, add member 2 and member 3.
	createGuildReq := new(guildv1.CreateGuildRequest)
	createGuildReq.SetOwnerId(1)
	createGuildReq.SetName("Voice Guild")
	guildResp, err := srv.CreateGuild(ctx, createGuildReq)
	require.NoError(t, err)
	guildID := guildResp.GetGuild().GetId()

	// Grant default role VIEW_CHANNEL | CONNECT | SPEAK.
	defRole := st.roles[guildID][guildID]
	defRole.Permissions = PermissionViewChannel | PermissionConnect | PermissionSpeak

	for _, userID := range []int64{2, 3} {
		addReq := new(guildv1.AddGuildMemberRequest)
		addReq.SetGuildId(guildID)
		addReq.SetActorUserId(1)
		addReq.SetUserId(userID)
		_, err = srv.AddGuildMember(ctx, addReq)
		require.NoError(t, err)
	}

	// Create public voice channel and private voice channel.
	chReq := new(guildv1.CreateGuildChannelRequest)
	chReq.SetGuildId(guildID)
	chReq.SetActorUserId(1)
	chReq.SetName("general-voice")
	chReq.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE)
	chReq.SetExpectedChannelLayoutRevision(1)
	publicCh, err := srv.CreateGuildChannel(ctx, chReq)
	require.NoError(t, err)
	pubVoiceID := publicCh.GetChannel().GetId()

	privReq := new(guildv1.CreateGuildChannelRequest)
	privReq.SetGuildId(guildID)
	privReq.SetActorUserId(1)
	privReq.SetName("mod-voice")
	privReq.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE)
	privReq.SetExpectedChannelLayoutRevision(publicCh.GetChannelLayoutRevision())
	privCh, err := srv.CreateGuildChannel(ctx, privReq)
	require.NoError(t, err)
	privVoiceID := privCh.GetChannel().GetId()

	// Deny VIEW_CHANNEL for @everyone on private voice channel.
	owReq := new(guildv1.UpsertGuildChannelPermissionOverwriteRequest)
	owReq.SetChannelId(privVoiceID)
	owReq.SetActorUserId(1)
	owReq.SetAppliesTo(guildv1.GuildPermissionOverwriteType_GUILD_PERMISSION_OVERWRITE_TYPE_ROLE)
	owReq.SetAppliesToId(guildID)
	owReq.SetDeny(PermissionViewChannel)
	_, err = srv.UpsertGuildChannelPermissionOverwrite(ctx, owReq)
	require.NoError(t, err)

	// Member 2 joins public voice channel.
	joinReq := new(guildv1.JoinVoiceChannelRequest)
	joinReq.SetChannelId(pubVoiceID)
	joinReq.SetActorUserId(2)
	joinReq.SetSessionId("s-2")
	joinResp, err := srv.JoinVoiceChannel(ctx, joinReq)
	require.NoError(t, err)
	require.Equal(t, pubVoiceID, joinResp.GetVoiceState().GetChannelId())
	require.True(t, issuer.lastGrant.CanPublish)
	require.True(t, issuer.lastGrant.CanSubscribe)

	// Member 3 cannot join private voice channel.
	denyJoin := new(guildv1.JoinVoiceChannelRequest)
	denyJoin.SetChannelId(privVoiceID)
	denyJoin.SetActorUserId(3)
	_, err = srv.JoinVoiceChannel(ctx, denyJoin)
	require.Error(t, err)

	// Owner server-mutes member 2 and records audit log.
	updReq := new(guildv1.UpdateVoiceStateRequest)
	updReq.SetGuildId(guildID)
	updReq.SetActorUserId(1)
	updReq.SetTargetUserId(2)
	updReq.SetServerMute(true)
	updReq.SetReason("background noise")
	updResp, err := srv.UpdateVoiceState(ctx, updReq)
	require.NoError(t, err)
	require.True(t, updResp.GetVoiceState().GetServerMute())

	// Audit log contains MEMBER_VOICE_UPDATE.
	foundAudit := false
	for _, entry := range st.auditLogs {
		if entry.ActionType == int32(guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_MEMBER_VOICE_UPDATE) &&
			entry.TargetID == 2 {
			foundAudit = true
			break
		}
	}
	require.True(t, foundAudit)

	// Refresh token reflects server_mute -> CanPublish=false.
	refreshReq := new(guildv1.RefreshVoiceTokenRequest)
	refreshReq.SetGuildId(guildID)
	refreshReq.SetActorUserId(2)
	_, err = srv.RefreshVoiceToken(ctx, refreshReq)
	require.NoError(t, err)
	require.False(t, issuer.lastGrant.CanPublish)

	// Member 2 updates own self_mute.
	selfUpd := new(guildv1.UpdateVoiceStateRequest)
	selfUpd.SetGuildId(guildID)
	selfUpd.SetActorUserId(2)
	selfUpd.SetSelfMute(true)
	selfResp, err := srv.UpdateVoiceState(ctx, selfUpd)
	require.NoError(t, err)
	require.True(t, selfResp.GetVoiceState().GetSelfMute())
	require.True(t, selfResp.GetVoiceState().GetServerMute())

	// Owner joins private voice channel; member 3's READY/list must hide it.
	ownerJoin := new(guildv1.JoinVoiceChannelRequest)
	ownerJoin.SetChannelId(privVoiceID)
	ownerJoin.SetActorUserId(1)
	_, err = srv.JoinVoiceChannel(ctx, ownerJoin)
	require.NoError(t, err)

	listReq := new(guildv1.ListGuildVoiceStatesRequest)
	listReq.SetGuildId(guildID)
	listReq.SetActorUserId(3)
	listResp, err := srv.ListGuildVoiceStates(ctx, listReq)
	require.NoError(t, err)
	require.Len(t, listResp.GetVoiceStates(), 1)
	require.Equal(t, int64(2), listResp.GetVoiceStates()[0].GetUserId())

	readyReq := new(guildv1.GetUserReadyStateRequest)
	readyReq.SetUserId(3)
	readyResp, err := srv.GetUserReadyState(ctx, readyReq)
	require.NoError(t, err)
	require.Len(t, readyResp.GetGuilds()[0].GetVoiceStates(), 1)

	// Timing out member 2 disconnects them from voice and emits voice.state.updated.
	outboxBefore := len(st.guildOutbox)
	timeoutReq := new(guildv1.UpdateGuildMemberRequest)
	timeoutReq.SetGuildId(guildID)
	timeoutReq.SetActorUserId(1)
	timeoutReq.SetTargetUserId(2)
	timeoutReq.SetCommunicationDisabledUntil(time.Now().Add(time.Minute).UnixMilli())
	_, err = srv.UpdateGuildMember(ctx, timeoutReq)
	require.NoError(t, err)
	require.Empty(t, st.voiceStates[guildID][2])
	hasVoiceDisconnect := false
	for _, rec := range st.guildOutbox[outboxBefore:] {
		if rec.EventType == realtime.EventVoiceStateUpdated {
			hasVoiceDisconnect = true
		}
	}
	require.True(t, hasVoiceDisconnect)

	// Deleting private voice channel removes owner's voice state.
	delReq := new(guildv1.DeleteGuildChannelRequest)
	delReq.SetChannelId(privVoiceID)
	delReq.SetActorUserId(1)
	delReq.SetExpectedChannelLayoutRevision(privCh.GetChannelLayoutRevision())
	_, err = srv.DeleteGuildChannel(ctx, delReq)
	require.NoError(t, err)
	require.Empty(t, st.voiceStates[guildID])

	// When VoiceIssuer is nil, JoinVoiceChannel returns voice_unavailable.
	gs.svcCtx.VoiceIssuer = nil
	_, err = srv.JoinVoiceChannel(ctx, joinReq)
	require.True(t, rpcerror.Is(err, rpcerror.GuildDomain, rpcerror.GuildVoiceUnavailable))

	// Sanity-check model import.
	var _ model.VoiceState
}
