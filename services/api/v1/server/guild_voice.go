package server

import (
	"context"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/apierror"
)

func (s *guildServer) JoinVoiceChannel(
	ctx context.Context,
	req *apiv1.JoinVoiceChannelRequest,
) (*apiv1.JoinVoiceChannelResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.JoinVoiceChannelRequest)
	svcReq.SetChannelId(req.GetChannelId())
	svcReq.SetActorUserId(auth.GetUserId())
	if req.HasSessionId() {
		svcReq.SetSessionId(req.GetSessionId())
	}
	if req.HasSelfMute() {
		svcReq.SetSelfMute(req.GetSelfMute())
	}
	if req.HasSelfDeaf() {
		svcReq.SetSelfDeaf(req.GetSelfDeaf())
	}
	if req.HasSelfVideo() {
		svcReq.SetSelfVideo(req.GetSelfVideo())
	}
	if req.HasSelfStream() {
		svcReq.SetSelfStream(req.GetSelfStream())
	}
	svcResp, err := s.svcCtx.GuildClient.JoinVoiceChannel(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.JoinVoiceChannelResponse)
	resp.SetVoiceState(voiceStateToAPI(svcResp.GetVoiceState()))
	resp.SetConnection(voiceConnectionToAPI(svcResp.GetConnection()))
	return resp, nil
}

func (s *guildServer) LeaveVoiceChannel(
	ctx context.Context,
	req *apiv1.LeaveVoiceChannelRequest,
) (*apiv1.LeaveVoiceChannelResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.LeaveVoiceChannelRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.GuildClient.LeaveVoiceChannel(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.LeaveVoiceChannelResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *guildServer) UpdateVoiceState(
	ctx context.Context,
	req *apiv1.UpdateVoiceStateRequest,
) (*apiv1.UpdateVoiceStateResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.UpdateVoiceStateRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	if req.HasUserId() {
		svcReq.SetTargetUserId(req.GetUserId())
	}
	if req.HasSelfMute() {
		svcReq.SetSelfMute(req.GetSelfMute())
	}
	if req.HasSelfDeaf() {
		svcReq.SetSelfDeaf(req.GetSelfDeaf())
	}
	if req.HasSelfVideo() {
		svcReq.SetSelfVideo(req.GetSelfVideo())
	}
	if req.HasSelfStream() {
		svcReq.SetSelfStream(req.GetSelfStream())
	}
	if req.HasServerMute() {
		svcReq.SetServerMute(req.GetServerMute())
	}
	if req.HasServerDeaf() {
		svcReq.SetServerDeaf(req.GetServerDeaf())
	}
	if req.HasReason() {
		svcReq.SetReason(req.GetReason())
	}
	svcResp, err := s.svcCtx.GuildClient.UpdateVoiceState(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UpdateVoiceStateResponse)
	resp.SetVoiceState(voiceStateToAPI(svcResp.GetVoiceState()))
	return resp, nil
}

func (s *guildServer) ListGuildVoiceStates(
	ctx context.Context,
	req *apiv1.ListGuildVoiceStatesRequest,
) (*apiv1.ListGuildVoiceStatesResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.ListGuildVoiceStatesRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.GuildClient.ListGuildVoiceStates(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	states := make([]*apiv1.VoiceState, 0, len(svcResp.GetVoiceStates()))
	for _, state := range svcResp.GetVoiceStates() {
		states = append(states, voiceStateToAPI(state))
	}
	resp := new(apiv1.ListGuildVoiceStatesResponse)
	resp.SetVoiceStates(states)
	return resp, nil
}

func (s *guildServer) RefreshVoiceToken(
	ctx context.Context,
	req *apiv1.RefreshVoiceTokenRequest,
) (*apiv1.RefreshVoiceTokenResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(guildv1.RefreshVoiceTokenRequest)
	svcReq.SetGuildId(req.GetGuildId())
	svcReq.SetActorUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.GuildClient.RefreshVoiceToken(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.RefreshVoiceTokenResponse)
	resp.SetConnection(voiceConnectionToAPI(svcResp.GetConnection()))
	return resp, nil
}

func voiceStateToAPI(state *guildv1.VoiceState) *apiv1.VoiceState {
	if state == nil {
		return nil
	}
	value := new(apiv1.VoiceState)
	value.SetGuildId(state.GetGuildId())
	value.SetChannelId(state.GetChannelId())
	value.SetUserId(state.GetUserId())
	value.SetSessionId(state.GetSessionId())
	value.SetSelfMute(state.GetSelfMute())
	value.SetSelfDeaf(state.GetSelfDeaf())
	value.SetSelfVideo(state.GetSelfVideo())
	value.SetSelfStream(state.GetSelfStream())
	value.SetServerMute(state.GetServerMute())
	value.SetServerDeaf(state.GetServerDeaf())
	value.SetJoinedAt(state.GetJoinedAt())
	value.SetUpdatedAt(state.GetUpdatedAt())
	return value
}

func voiceConnectionToAPI(conn *guildv1.VoiceConnectionInfo) *apiv1.VoiceConnectionInfo {
	if conn == nil {
		return nil
	}
	value := new(apiv1.VoiceConnectionInfo)
	value.SetSfuUrl(conn.GetSfuUrl())
	value.SetRoomName(conn.GetRoomName())
	value.SetToken(conn.GetToken())
	value.SetExpiresAt(conn.GetExpiresAt())
	return value
}
