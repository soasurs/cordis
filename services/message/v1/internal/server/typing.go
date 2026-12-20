package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
)

const typingTTL = 10 * time.Second

type typingEventPayload struct {
	GuildID         string `json:"guild_id,omitempty"`
	UserID          string `json:"user_id,omitempty"`
	ChannelID       string `json:"channel_id"`
	ParentChannelID string `json:"parent_channel_id,omitempty"`
	ActorUserID     string `json:"actor_user_id"`
	StartedAt       int64  `json:"started_at"`
	ExpiresAt       int64  `json:"expires_at"`
}

func (s *messageServer) TriggerTyping(ctx context.Context, req *messagev1.TriggerTypingRequest) (*messagev1.TriggerTypingResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}

	audience, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetUserId(), permissionViewChannel|permissionSendMessages)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixMilli()
	expiresAt := now + typingTTL.Milliseconds()
	s.publishTypingBestEffort(ctx, req.GetChannelId(), req.GetUserId(), audience, now, expiresAt)

	resp := new(messagev1.TriggerTypingResponse)
	resp.SetExpiresAt(expiresAt)
	return resp, nil
}

func (s *messageServer) publishTypingBestEffort(
	ctx context.Context,
	channelID, actorUserID int64,
	audience messageAudience,
	startedAt, expiresAt int64,
) {
	if s.svcCtx.Publisher == nil {
		return
	}
	key := fmt.Appendf(nil, "%d", channelID)
	publish := func(data typingEventPayload) {
		payload, err := json.Marshal(eventEnvelope[typingEventPayload]{
			Type:           EventTypeTypingStarted,
			Data:           data,
			IdempotencyKey: strconv.FormatInt(s.svcCtx.Snowflake.Generate().Int64(), 10),
		})
		if err != nil {
			logx.WithContext(ctx).Errorw("marshal typing event", logx.Field("error", err))
			return
		}
		publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.svcCtx.Cfg.Kafka.PublishTimeout())
		defer cancel()
		if err := s.svcCtx.Publisher.Publish(publishCtx, key, payload); err != nil {
			logx.WithContext(ctx).Errorw("publish typing event",
				logx.Field("channel_id", channelID),
				logx.Field("error", err),
			)
		}
	}

	base := typingEventPayload{
		ChannelID:   strconv.FormatInt(channelID, 10),
		ActorUserID: strconv.FormatInt(actorUserID, 10),
		StartedAt:   startedAt,
		ExpiresAt:   expiresAt,
	}
	if audience.guildID > 0 {
		base.GuildID = strconv.FormatInt(audience.guildID, 10)
		base.ParentChannelID = optionalIDString(audience.parentChannelID)
		publish(base)
		return
	}
	for _, recipientID := range audience.userIDs {
		if recipientID == actorUserID {
			continue
		}
		dmPayload := base
		dmPayload.UserID = strconv.FormatInt(recipientID, 10)
		publish(dmPayload)
	}
}
