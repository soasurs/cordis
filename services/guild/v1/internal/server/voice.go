package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/sfu"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

const (
	maxVoiceSessionIDRunes = 128
	maxVoiceReasonRunes    = 512
)

func (s *guildServer) JoinVoiceChannel(
	ctx context.Context,
	req *guildv1.JoinVoiceChannelRequest,
) (*guildv1.JoinVoiceChannelResponse, error) {
	if s.svcCtx.VoiceIssuer == nil {
		return nil, voiceUnavailable()
	}
	if err := validateChannelActorRequest(req.GetChannelId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	sessionID := strings.TrimSpace(req.GetSessionId())
	if utf8.RuneCountInString(sessionID) > maxVoiceSessionIDRunes {
		return nil, invalidRequest("session id is too long")
	}

	var (
		state       *model.VoiceState
		guildID     int64
		permissions uint64
	)
	now := time.Now().UnixMilli()
	err := s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		channel, perms, err := loadAuthorizedChannelFromStore(ctx, txStore, req.GetChannelId(), req.GetActorUserId(), now)
		if err != nil {
			return err
		}
		if perms&PermissionViewChannel == 0 {
			return notFound()
		}
		if channel.Type != int32(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE) {
			return invalidRequest("target channel is not a voice channel")
		}
		if perms&PermissionConnect == 0 {
			return permissionDenied()
		}
		guildID = channel.GuildID
		permissions = perms

		var previousChannelID int64
		existing, getErr := txStore.GetGuildVoiceState(ctx, channel.GuildID, req.GetActorUserId())
		switch {
		case getErr == nil:
			if existing.ChannelID != channel.ID {
				previousChannelID = existing.ChannelID
			}
		case !errors.Is(getErr, sql.ErrNoRows):
			return getErr
		}

		state, err = txStore.UpsertGuildVoiceState(ctx, &model.VoiceState{
			GuildID:    channel.GuildID,
			ChannelID:  channel.ID,
			UserID:     req.GetActorUserId(),
			SessionID:  sessionID,
			SelfMute:   req.GetSelfMute(),
			SelfDeaf:   req.GetSelfDeaf(),
			SelfVideo:  req.GetSelfVideo(),
			SelfStream: req.GetSelfStream(),
			JoinedAt:   now,
			UpdatedAt:  now,
		})
		if err != nil {
			return err
		}
		event, err := newVoiceStateUpdatedEvent(state, previousChannelID, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueEvents(ctx, txStore, []guildEvent{event})
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	conn, err := s.svcCtx.VoiceIssuer.IssueToken(sfu.Grant{
		Room:           voiceRoomName(guildID, state.ChannelID),
		Identity:       strconv.FormatInt(state.UserID, 10),
		CanPublish:     permissions&PermissionSpeak != 0 && !state.ServerMute,
		CanSubscribe:   !state.ServerDeaf,
		CanPublishData: true,
	})
	if err != nil {
		return nil, err
	}

	resp := new(guildv1.JoinVoiceChannelResponse)
	resp.SetVoiceState(voiceStateToProto(state))
	resp.SetConnection(voiceConnectionToProto(conn))
	return resp, nil
}

func (s *guildServer) LeaveVoiceChannel(
	ctx context.Context,
	req *guildv1.LeaveVoiceChannelRequest,
) (*guildv1.LeaveVoiceChannelResponse, error) {
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	left := false
	now := time.Now().UnixMilli()
	err := s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		if _, err := txStore.GetGuildForMember(ctx, req.GetGuildId(), req.GetActorUserId()); err != nil {
			return err
		}
		deleted, err := txStore.DeleteGuildVoiceState(ctx, req.GetGuildId(), req.GetActorUserId())
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		left = true
		event, err := newVoiceDisconnectEvent(deleted, now, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueEvents(ctx, txStore, []guildEvent{event})
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	resp := new(guildv1.LeaveVoiceChannelResponse)
	resp.SetOk(left)
	return resp, nil
}

func (s *guildServer) UpdateVoiceState(
	ctx context.Context,
	req *guildv1.UpdateVoiceStateRequest,
) (*guildv1.UpdateVoiceStateResponse, error) {
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	hasSelfUpdate := req.HasSelfMute() || req.HasSelfDeaf() || req.HasSelfVideo() || req.HasSelfStream()
	hasServerUpdate := req.HasServerMute() || req.HasServerDeaf()
	if !hasSelfUpdate && !hasServerUpdate {
		return nil, invalidRequest("at least one voice state field must be updated")
	}
	targetUserID := req.GetTargetUserId()
	if targetUserID <= 0 {
		targetUserID = req.GetActorUserId()
	}
	isSelf := targetUserID == req.GetActorUserId()
	if hasSelfUpdate && !isSelf {
		return nil, invalidRequest("self voice flags may only be updated by the user")
	}
	reason := strings.TrimSpace(req.GetReason())
	if utf8.RuneCountInString(reason) > maxVoiceReasonRunes {
		return nil, invalidRequest("voice moderation reason is too long")
	}

	now := time.Now().UnixMilli()
	params := store.UpdateGuildVoiceStateParams{
		GuildID:   req.GetGuildId(),
		UserID:    targetUserID,
		UpdatedAt: now,
	}
	changes := make(map[string]any)
	if req.HasSelfMute() {
		v := req.GetSelfMute()
		params.SelfMute = &v
	}
	if req.HasSelfDeaf() {
		v := req.GetSelfDeaf()
		params.SelfDeaf = &v
	}
	if req.HasSelfVideo() {
		v := req.GetSelfVideo()
		params.SelfVideo = &v
	}
	if req.HasSelfStream() {
		v := req.GetSelfStream()
		params.SelfStream = &v
	}
	if req.HasServerMute() {
		v := req.GetServerMute()
		params.ServerMute = &v
		changes["server_mute"] = v
	}
	if req.HasServerDeaf() {
		v := req.GetServerDeaf()
		params.ServerDeaf = &v
		changes["server_deaf"] = v
	}

	var updated *model.VoiceState
	err := s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		actor, err := loadMemberAuthority(ctx, txStore, req.GetGuildId(), req.GetActorUserId())
		if err != nil {
			return err
		}
		if hasServerUpdate {
			if !actor.has(PermissionMuteMembers) {
				return permissionDenied()
			}
			if !isSelf {
				target, err := loadMemberAuthority(ctx, txStore, req.GetGuildId(), targetUserID)
				if err != nil {
					return err
				}
				if !canManageMember(actor, target) {
					return permissionDenied()
				}
			}
		}
		updated, err = txStore.UpdateGuildVoiceState(ctx, params)
		if err != nil {
			return err
		}
		if hasServerUpdate {
			if err := recordAuditLog(
				ctx, txStore, req.GetGuildId(), req.GetActorUserId(),
				guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_MEMBER_VOICE_UPDATE,
				"member", targetUserID, reason, changes, now,
				s.svcCtx.Snowflake.Generate().Int64(),
			); err != nil {
				return err
			}
		}
		event, err := newVoiceStateUpdatedEvent(updated, 0, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueEvents(ctx, txStore, []guildEvent{event})
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(guildv1.UpdateVoiceStateResponse)
	resp.SetVoiceState(voiceStateToProto(updated))
	return resp, nil
}

func (s *guildServer) ListGuildVoiceStates(
	ctx context.Context,
	req *guildv1.ListGuildVoiceStatesRequest,
) (*guildv1.ListGuildVoiceStatesResponse, error) {
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	visible, _, err := loadVisibleGuildChannels(ctx, s.svcCtx.Store, req.GetGuildId(), req.GetActorUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	visibleSet := make(map[int64]struct{}, len(visible))
	for _, channel := range visible {
		visibleSet[channel.ID] = struct{}{}
	}
	states, err := s.svcCtx.Store.ListGuildVoiceStates(ctx, req.GetGuildId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	filtered := make([]*guildv1.VoiceState, 0, len(states))
	for _, state := range states {
		if _, ok := visibleSet[state.ChannelID]; ok {
			filtered = append(filtered, voiceStateToProto(state))
		}
	}
	resp := new(guildv1.ListGuildVoiceStatesResponse)
	resp.SetVoiceStates(filtered)
	return resp, nil
}

func (s *guildServer) RefreshVoiceToken(
	ctx context.Context,
	req *guildv1.RefreshVoiceTokenRequest,
) (*guildv1.RefreshVoiceTokenResponse, error) {
	if s.svcCtx.VoiceIssuer == nil {
		return nil, voiceUnavailable()
	}
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	state, err := s.svcCtx.Store.GetGuildVoiceState(ctx, req.GetGuildId(), req.GetActorUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	channel, permissions, err := loadAuthorizedChannelFromStore(ctx, s.svcCtx.Store, state.ChannelID, req.GetActorUserId(), time.Now().UnixMilli())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if channel.Type != int32(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE) ||
		permissions&PermissionViewChannel == 0 || permissions&PermissionConnect == 0 {
		return nil, permissionDenied()
	}
	conn, err := s.svcCtx.VoiceIssuer.IssueToken(sfu.Grant{
		Room:           voiceRoomName(state.GuildID, state.ChannelID),
		Identity:       strconv.FormatInt(state.UserID, 10),
		CanPublish:     permissions&PermissionSpeak != 0 && !state.ServerMute,
		CanSubscribe:   !state.ServerDeaf,
		CanPublishData: true,
	})
	if err != nil {
		return nil, err
	}
	resp := new(guildv1.RefreshVoiceTokenResponse)
	resp.SetConnection(voiceConnectionToProto(conn))
	return resp, nil
}

func loadAuthorizedChannelFromStore(
	ctx context.Context,
	guildStore store.Store,
	channelID, userID, now int64,
) (*model.Channel, uint64, error) {
	channel, err := guildStore.GetGuildChannel(ctx, channelID)
	if err != nil {
		return nil, 0, err
	}
	authority, roles, err := loadMemberAuthorityAndRoles(ctx, guildStore, channel.GuildID, userID)
	if err != nil {
		return nil, 0, err
	}
	if authority.IsOwner || authority.Permissions&PermissionAdministrator != 0 {
		return channel, AllGuildPermissions, nil
	}
	overwrites, err := guildStore.ListGuildChannelPermissionOverwrites(ctx, channelID)
	if err != nil {
		return nil, 0, err
	}
	permissions := channelPermissions(authority, roles, overwrites, userID)
	if authority.CommunicationDisabledUntil > now {
		permissions &= PermissionViewChannel
	}
	return channel, permissions, nil
}

func newVoiceDisconnectEvent(previous *model.VoiceState, updatedAt, idempotencyKey int64) (guildEvent, error) {
	disconnected := *previous
	disconnected.ChannelID = 0
	disconnected.UpdatedAt = updatedAt
	return newVoiceStateUpdatedEvent(&disconnected, previous.ChannelID, idempotencyKey)
}

func (s *guildServer) deleteUserVoiceDisconnectEvent(
	ctx context.Context,
	txStore store.Store,
	guildID, userID, updatedAt int64,
) (*guildEvent, error) {
	deleted, err := txStore.DeleteGuildVoiceState(ctx, guildID, userID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	event, err := newVoiceDisconnectEvent(deleted, updatedAt, s.svcCtx.Snowflake.Generate().Int64())
	if err != nil {
		return nil, err
	}
	return &event, nil
}

func voiceRoomName(guildID, channelID int64) string {
	return fmt.Sprintf("guild-%d-channel-%d", guildID, channelID)
}

func voiceStateToProto(state *model.VoiceState) *guildv1.VoiceState {
	if state == nil {
		return nil
	}
	value := new(guildv1.VoiceState)
	value.SetGuildId(state.GuildID)
	value.SetChannelId(state.ChannelID)
	value.SetUserId(state.UserID)
	value.SetSessionId(state.SessionID)
	value.SetSelfMute(state.SelfMute)
	value.SetSelfDeaf(state.SelfDeaf)
	value.SetSelfVideo(state.SelfVideo)
	value.SetSelfStream(state.SelfStream)
	value.SetServerMute(state.ServerMute)
	value.SetServerDeaf(state.ServerDeaf)
	value.SetJoinedAt(state.JoinedAt)
	value.SetUpdatedAt(state.UpdatedAt)
	return value
}

func voiceStatesToProto(states []*model.VoiceState) []*guildv1.VoiceState {
	values := make([]*guildv1.VoiceState, 0, len(states))
	for _, state := range states {
		values = append(values, voiceStateToProto(state))
	}
	return values
}

func voiceConnectionToProto(conn sfu.ConnectionInfo) *guildv1.VoiceConnectionInfo {
	value := new(guildv1.VoiceConnectionInfo)
	value.SetSfuUrl(conn.URL)
	value.SetRoomName(conn.Room)
	value.SetToken(conn.Token)
	value.SetExpiresAt(conn.ExpiresAt)
	return value
}
