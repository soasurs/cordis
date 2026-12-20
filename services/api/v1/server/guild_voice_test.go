package server

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/apierror"
	"github.com/soasurs/cordis/pkg/rpcerror"
)

func TestGuildVoiceAdapters(t *testing.T) {
	vs := new(guildv1.VoiceState)
	vs.SetGuildId(3001)
	vs.SetChannelId(4001)
	vs.SetUserId(1001)
	vs.SetSessionId("sess-1")
	vs.SetSelfMute(true)

	conn := new(guildv1.VoiceConnectionInfo)
	conn.SetSfuUrl("wss://sfu.cordis.local")
	conn.SetRoomName("guild-3001-channel-4001")
	conn.SetToken("jwt-token")
	conn.SetExpiresAt(99999)

	guildClient := &fakeGuildClient{
		joinVoiceFn: func(_ *guildv1.JoinVoiceChannelRequest) (*guildv1.JoinVoiceChannelResponse, error) {
			resp := new(guildv1.JoinVoiceChannelResponse)
			resp.SetVoiceState(vs)
			resp.SetConnection(conn)
			return resp, nil
		},
		leaveVoiceFn: func(_ *guildv1.LeaveVoiceChannelRequest) (*guildv1.LeaveVoiceChannelResponse, error) {
			resp := new(guildv1.LeaveVoiceChannelResponse)
			resp.SetOk(true)
			return resp, nil
		},
		updateVoiceFn: func(_ *guildv1.UpdateVoiceStateRequest) (*guildv1.UpdateVoiceStateResponse, error) {
			resp := new(guildv1.UpdateVoiceStateResponse)
			resp.SetVoiceState(vs)
			return resp, nil
		},
		listVoiceFn: func(_ *guildv1.ListGuildVoiceStatesRequest) (*guildv1.ListGuildVoiceStatesResponse, error) {
			resp := new(guildv1.ListGuildVoiceStatesResponse)
			resp.SetVoiceStates([]*guildv1.VoiceState{vs})
			return resp, nil
		},
		refreshVoiceFn: func(_ *guildv1.RefreshVoiceTokenRequest) (*guildv1.RefreshVoiceTokenResponse, error) {
			resp := new(guildv1.RefreshVoiceTokenResponse)
			resp.SetConnection(conn)
			return resp, nil
		},
	}

	client, cleanup := newGuildHTTPClient(t, guildClient)
	defer cleanup()

	joinReq := new(apiv1.JoinVoiceChannelRequest)
	joinReq.SetChannelId(4001)
	joinReq.SetSessionId("sess-1")
	joinReq.SetSelfMute(true)
	joinResp, err := client.JoinVoiceChannel(t.Context(), joinReq)
	require.NoError(t, err)
	require.Equal(t, int64(1001), guildClient.joinVoiceReq.GetActorUserId())
	require.Equal(t, "jwt-token", joinResp.GetConnection().GetToken())

	// Partial update preserves Has* presence strictly.
	updReq := new(apiv1.UpdateVoiceStateRequest)
	updReq.SetGuildId(3001)
	updReq.SetUserId(2002)
	updReq.SetServerMute(true)
	updReq.SetReason("noise")
	_, err = client.UpdateVoiceState(t.Context(), updReq)
	require.NoError(t, err)
	require.Equal(t, int64(2002), guildClient.updateVoiceReq.GetTargetUserId())
	require.True(t, guildClient.updateVoiceReq.HasServerMute())
	require.True(t, guildClient.updateVoiceReq.GetServerMute())
	require.False(t, guildClient.updateVoiceReq.HasServerDeaf())
	require.False(t, guildClient.updateVoiceReq.HasSelfMute())
	require.Equal(t, "noise", guildClient.updateVoiceReq.GetReason())

	listReq := new(apiv1.ListGuildVoiceStatesRequest)
	listReq.SetGuildId(3001)
	listResp, err := client.ListGuildVoiceStates(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, listResp.GetVoiceStates(), 1)

	refreshReq := new(apiv1.RefreshVoiceTokenRequest)
	refreshReq.SetGuildId(3001)
	refreshResp, err := client.RefreshVoiceToken(t.Context(), refreshReq)
	require.NoError(t, err)
	require.Equal(t, "guild-3001-channel-4001", refreshResp.GetConnection().GetRoomName())

	leaveReq := new(apiv1.LeaveVoiceChannelRequest)
	leaveReq.SetGuildId(3001)
	leaveResp, err := client.LeaveVoiceChannel(t.Context(), leaveReq)
	require.NoError(t, err)
	require.True(t, leaveResp.GetOk())

	// Map GuildVoiceUnavailable -> apierror.CodeUnavailable.
	guildClient.joinVoiceFn = func(_ *guildv1.JoinVoiceChannelRequest) (*guildv1.JoinVoiceChannelResponse, error) {
		return nil, rpcerror.New(codes.Unavailable, rpcerror.GuildDomain, rpcerror.GuildVoiceUnavailable, "voice not configured")
	}
	_, err = client.JoinVoiceChannel(t.Context(), joinReq)
	require.Equal(t, apierror.CodeUnavailable, apierror.PublicCode(err))
}
