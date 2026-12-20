package server

import (
	"context"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/services/message/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

const maxReactionEmojiBytes = 64

func validateReactionEmoji(emoji string) error {
	if emoji == "" || len(emoji) > maxReactionEmojiBytes || !utf8.ValidString(emoji) {
		return invalidRequest("emoji is invalid")
	}
	for _, r := range emoji {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return invalidRequest("emoji is invalid")
		}
	}
	return nil
}

func (s *messageServer) AddReaction(ctx context.Context, req *messagev1.AddReactionRequest) (*messagev1.AddReactionResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	if err := validateReactionEmoji(req.GetEmoji()); err != nil {
		return nil, err
	}

	audience, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetUserId(), permissionViewChannel|permissionSendMessages)
	if err != nil {
		return nil, err
	}

	var count int32
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		msg, err := txStore.GetMessageForUpdate(ctx, req.GetMessageId())
		if err != nil {
			return err
		}
		if msg.ChannelID != req.GetChannelId() {
			return notFound()
		}
		hasEmoji, err := txStore.HasMessageReactionEmoji(ctx, req.GetMessageId(), req.GetEmoji())
		if err != nil {
			return err
		}
		if !hasEmoji {
			emojiCount, err := txStore.CountMessageReactionEmojis(ctx, req.GetMessageId())
			if err != nil {
				return err
			}
			if emojiCount >= s.svcCtx.Cfg.Limits.Reactions() {
				return resourceLimitExceeded("reaction limit exceeded")
			}
		}
		added, err := txStore.AddMessageReaction(ctx, req.GetMessageId(), req.GetChannelId(), req.GetEmoji(), req.GetUserId(), timeNowMilli())
		if err != nil {
			return err
		}
		count, err = txStore.CountMessageReactionUsers(ctx, req.GetMessageId(), req.GetEmoji())
		if err != nil {
			return err
		}
		if !added {
			return nil
		}
		events, err := newReactionEvents(
			EventTypeMessageReactionAdded,
			req.GetChannelId(),
			req.GetMessageId(),
			req.GetUserId(),
			req.GetEmoji(),
			count,
			audience,
			s.svcCtx.Snowflake.Generate().Int64(),
		)
		if err != nil {
			return err
		}
		return s.enqueueMessageEvents(
			ctx,
			txStore,
			events,
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.MessageShards(),
			eventoutbox.MessageNotifyChannel,
		)
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(messagev1.AddReactionResponse)
	resp.SetReaction(messageReactionToProto(model.MessageReaction{
		Emoji: req.GetEmoji(),
		Count: count,
		Me:    true,
	}))
	return resp, nil
}

func (s *messageServer) RemoveReaction(ctx context.Context, req *messagev1.RemoveReactionRequest) (*messagev1.RemoveReactionResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}
	if err := validateReactionEmoji(req.GetEmoji()); err != nil {
		return nil, err
	}
	targetUserID := req.GetActorUserId()
	if req.HasTargetUserId() {
		if req.GetTargetUserId() <= 0 {
			return nil, invalidRequest("target user id must be positive")
		}
		targetUserID = req.GetTargetUserId()
	}
	requiredPerm := permissionViewChannel
	if targetUserID != req.GetActorUserId() {
		requiredPerm |= permissionManageMessages
	}
	audience, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetActorUserId(), requiredPerm)
	if err != nil {
		return nil, err
	}

	var count int32
	var me bool
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		msg, err := txStore.GetMessageForUpdate(ctx, req.GetMessageId())
		if err != nil {
			return err
		}
		if msg.ChannelID != req.GetChannelId() {
			return notFound()
		}
		removed, err := txStore.RemoveMessageReaction(ctx, req.GetMessageId(), req.GetEmoji(), targetUserID)
		if err != nil {
			return err
		}
		count, err = txStore.CountMessageReactionUsers(ctx, req.GetMessageId(), req.GetEmoji())
		if err != nil {
			return err
		}
		if targetUserID == req.GetActorUserId() {
			me = false
		} else {
			me, err = txStore.HasUserMessageReaction(ctx, req.GetMessageId(), req.GetEmoji(), req.GetActorUserId())
			if err != nil {
				return err
			}
		}
		if !removed {
			return nil
		}
		events, err := newReactionEvents(
			EventTypeMessageReactionRemoved,
			req.GetChannelId(),
			req.GetMessageId(),
			targetUserID,
			req.GetEmoji(),
			count,
			audience,
			s.svcCtx.Snowflake.Generate().Int64(),
		)
		if err != nil {
			return err
		}
		return s.enqueueMessageEvents(
			ctx,
			txStore,
			events,
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.MessageShards(),
			eventoutbox.MessageNotifyChannel,
		)
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(messagev1.RemoveReactionResponse)
	resp.SetReaction(messageReactionToProto(model.MessageReaction{
		Emoji: req.GetEmoji(),
		Count: count,
		Me:    me,
	}))
	return resp, nil
}

func (s *messageServer) ListReactionUsers(ctx context.Context, req *messagev1.ListReactionUsersRequest) (*messagev1.ListReactionUsersResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	if err := validateReactionEmoji(req.GetEmoji()); err != nil {
		return nil, err
	}
	token, err := readCursor(req.HasCursor(), req.GetCursor())
	if err != nil {
		return nil, err
	}
	payload, ok, err := cursor.Decode[reactionUsersPayload](s.svcCtx.Cursors, cursor.KindReactionUsers, token)
	if err != nil {
		return nil, invalidRequest("cursor is invalid")
	}
	var afterCreatedAt, afterUserID int64
	if ok {
		if payload.CallerUserID != req.GetUserId() ||
			payload.ChannelID != req.GetChannelId() ||
			payload.MessageID != req.GetMessageId() ||
			payload.Emoji != req.GetEmoji() ||
			payload.AfterCreatedAt <= 0 ||
			payload.AfterUserID <= 0 {
			return nil, invalidRequest("cursor is invalid")
		}
		afterCreatedAt = payload.AfterCreatedAt
		afterUserID = payload.AfterUserID
	}
	limit, err := normalizeLimit(req.GetLimit(), defaultMessageLimit, maxMessageLimit)
	if err != nil {
		return nil, err
	}
	if _, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	msg, err := s.svcCtx.Store.GetMessage(ctx, req.GetMessageId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if msg.ChannelID != req.GetChannelId() {
		return nil, notFound()
	}

	users, err := s.svcCtx.Store.ListReactionUsers(ctx, store.ListReactionUsersParams{
		MessageID:      req.GetMessageId(),
		Emoji:          req.GetEmoji(),
		AfterCreatedAt: afterCreatedAt,
		AfterUserID:    afterUserID,
		Limit:          limit + 1,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	page, hasMore := cursor.Trim(users, limit)
	userIDs := make([]int64, 0, len(page))
	for _, user := range page {
		userIDs = append(userIDs, user.UserID)
	}

	resp := new(messagev1.ListReactionUsersResponse)
	resp.SetUserIds(userIDs)
	if hasMore && len(page) > 0 {
		last := page[len(page)-1]
		next, err := s.svcCtx.Cursors.Encode(cursor.KindReactionUsers, reactionUsersPayload{
			CallerUserID:   req.GetUserId(),
			ChannelID:      req.GetChannelId(),
			MessageID:      req.GetMessageId(),
			Emoji:          req.GetEmoji(),
			AfterCreatedAt: last.CreatedAt,
			AfterUserID:    last.UserID,
		})
		if err != nil {
			return nil, status.Error(codes.Internal, "failed to encode cursor")
		}
		resp.SetNextCursor(next)
	}
	return resp, nil
}
