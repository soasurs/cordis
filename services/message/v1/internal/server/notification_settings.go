package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

func timeNowMilli() int64 {
	return time.Now().UnixMilli()
}

func (s *messageServer) ListNotificationSettings(ctx context.Context, req *messagev1.ListNotificationSettingsRequest) (*messagev1.ListNotificationSettingsResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	settings, err := s.svcCtx.Store.ListUserNotificationSettings(ctx, req.GetUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	pbSettings := make([]*messagev1.NotificationSetting, 0, len(settings))
	for _, setting := range settings {
		pbSettings = append(pbSettings, notificationSettingToProto(setting))
	}
	resp := new(messagev1.ListNotificationSettingsResponse)
	resp.SetSettings(pbSettings)
	return resp, nil
}

func (s *messageServer) UpdateNotificationSetting(ctx context.Context, req *messagev1.UpdateNotificationSettingRequest) (*messagev1.UpdateNotificationSettingResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	scopeType := req.GetScopeType()
	if scopeType != messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD &&
		scopeType != messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_CHANNEL {
		return nil, invalidRequest("notification scope type is required")
	}
	if req.GetTargetId() <= 0 {
		return nil, invalidRequest("target id is required")
	}
	if !req.HasNotificationLevel() && !req.HasMuted() && !req.HasMutedUntil() &&
		!req.HasSuppressEveryone() && !req.HasSuppressRoles() {
		return nil, invalidRequest("at least one setting field must be updated")
	}
	if req.HasNotificationLevel() && !isValidNotificationLevel(req.GetNotificationLevel()) {
		return nil, invalidRequest("notification level is invalid")
	}
	if req.HasMutedUntil() && req.GetMutedUntil() < 0 {
		return nil, invalidRequest("muted_until must be non-negative")
	}
	if req.HasMuted() && !req.GetMuted() && req.HasMutedUntil() && req.GetMutedUntil() > 0 {
		return nil, invalidRequest("muted_until cannot be positive when muted is false")
	}

	if scopeType == messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD {
		visReq := new(guildv1.GetUserGuildChannelVisibilityRequest)
		visReq.SetUserId(req.GetUserId())
		visReq.SetGuildId(req.GetTargetId())
		visResp, err := s.svcCtx.GuildClient.GetUserGuildChannelVisibility(ctx, visReq)
		if err != nil {
			return nil, err
		}
		if visResp.GetVisibility() == nil || visResp.GetVisibility().GetGuildId() != req.GetTargetId() {
			return nil, status.Error(codes.Internal, "guild visibility response is invalid")
		}
	} else {
		if _, err := s.requireChannelPermission(ctx, req.GetTargetId(), req.GetUserId(), permissionViewChannel); err != nil {
			return nil, err
		}
	}

	var stored *model.NotificationSetting
	err := s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		current, err := txStore.GetNotificationSetting(ctx, req.GetUserId(), int16(scopeType), req.GetTargetId())
		if errors.Is(err, sql.ErrNoRows) {
			current = &model.NotificationSetting{
				UserID:            req.GetUserId(),
				ScopeType:         int16(scopeType),
				TargetID:          req.GetTargetId(),
				NotificationLevel: int16(messagev1.NotificationLevel_NOTIFICATION_LEVEL_INHERIT),
			}
		} else if err != nil {
			return err
		}
		if req.HasNotificationLevel() {
			current.NotificationLevel = int16(req.GetNotificationLevel())
		}
		if req.HasMuted() {
			current.Muted = req.GetMuted()
			if !current.Muted && !req.HasMutedUntil() {
				current.MutedUntil = 0
			}
		}
		if req.HasMutedUntil() {
			current.MutedUntil = req.GetMutedUntil()
			if current.MutedUntil > 0 && !req.HasMuted() {
				current.Muted = true
			}
		}
		if req.HasSuppressEveryone() {
			current.SuppressEveryone = req.GetSuppressEveryone()
		}
		if req.HasSuppressRoles() {
			current.SuppressRoles = req.GetSuppressRoles()
		}
		current.UpdatedAt = timeNowMilli()

		stored, err = txStore.UpsertNotificationSetting(ctx, current)
		if err != nil {
			return err
		}
		event, err := newNotificationSettingUpdatedEvent(stored, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueReadStateEvent(
			ctx,
			txStore,
			event,
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.ReadStateShards(),
			eventoutbox.ReadStateNotifyChannel,
		)
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(messagev1.UpdateNotificationSettingResponse)
	resp.SetSetting(notificationSettingToProto(stored))
	return resp, nil
}

func isValidNotificationLevel(level messagev1.NotificationLevel) bool {
	switch level {
	case messagev1.NotificationLevel_NOTIFICATION_LEVEL_INHERIT,
		messagev1.NotificationLevel_NOTIFICATION_LEVEL_ALL_MESSAGES,
		messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS,
		messagev1.NotificationLevel_NOTIFICATION_LEVEL_NOTHING:
		return true
	default:
		return false
	}
}
