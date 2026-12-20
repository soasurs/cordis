package server

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

func (s *messageServer) requireChannelPinPermission(ctx context.Context, channelID, userID int64, checkBlocked bool) (messageAudience, error) {
	dmChannel, err := s.svcCtx.Store.GetDmChannel(ctx, channelID)
	if err == nil {
		if !dmChannel.Participates(userID) {
			return messageAudience{}, notFound()
		}
		if checkBlocked {
			otherID := dmChannel.OtherParticipant(userID)
			relationships, err := s.checkRelationships(ctx, userID, otherID, true)
			if err != nil {
				return messageAudience{}, err
			}
			if relationships[userID] == relationshipTypeBlocked || relationships[otherID] == relationshipTypeBlocked {
				return messageAudience{}, permissionDenied()
			}
		}
		return messageAudience{userIDs: []int64{dmChannel.UserLo, dmChannel.UserHi}}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return messageAudience{}, err
	}

	req := new(guildv1.AuthorizeGuildChannelRequest)
	req.SetChannelId(channelID)
	req.SetUserId(userID)
	req.SetPermission(permissionViewChannel | permissionManageMessages)
	resp, err := s.svcCtx.GuildClient.AuthorizeGuildChannel(ctx, req)
	if err != nil {
		return messageAudience{}, err
	}
	if !resp.GetAllowed() {
		return messageAudience{}, permissionDenied()
	}
	if resp.GetChannelType() == guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_CATEGORY ||
		resp.GetChannelType() == guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE {
		return messageAudience{}, invalidRequest("messages are only supported in text channels")
	}
	if resp.GetGuildId() <= 0 {
		return messageAudience{}, errors.New("guild channel authorization returned invalid guild id")
	}
	return messageAudience{guildID: resp.GetGuildId(), channelID: channelID, permissions: resp.GetPermissions()}, nil
}

func (s *messageServer) PinMessage(ctx context.Context, req *messagev1.PinMessageRequest) (*messagev1.PinMessageResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}

	audience, err := s.requireChannelPinPermission(ctx, req.GetChannelId(), req.GetActorUserId(), true)
	if err != nil {
		return nil, err
	}

	var pinnedAt int64
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		msg, err := txStore.GetMessageForUpdate(ctx, req.GetMessageId())
		if err != nil {
			return err
		}
		if msg.ChannelID != req.GetChannelId() {
			return notFound()
		}
		if err := txStore.LockChannelPins(ctx, req.GetChannelId()); err != nil {
			return err
		}
		existingPinnedAt, exists, err := txStore.GetPinnedMessage(ctx, req.GetChannelId(), req.GetMessageId())
		if err != nil {
			return err
		}
		if exists {
			pinnedAt = existingPinnedAt
			return nil
		}
		count, err := txStore.CountPinnedMessages(ctx, req.GetChannelId())
		if err != nil {
			return err
		}
		if count >= s.svcCtx.Cfg.Limits.PinnedMessages() {
			return resourceLimitExceeded("pinned message limit exceeded")
		}
		pinnedAt = timeNowMilli()
		inserted, err := txStore.PinMessage(ctx, req.GetChannelId(), req.GetMessageId(), req.GetActorUserId(), pinnedAt)
		if err != nil {
			return err
		}
		if !inserted {
			return nil
		}
		events, err := newPinEvents(
			EventTypeMessagePinned,
			req.GetChannelId(),
			req.GetMessageId(),
			req.GetActorUserId(),
			pinnedAt,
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

	resp := new(messagev1.PinMessageResponse)
	resp.SetPinned(true)
	resp.SetPinnedAt(pinnedAt)
	return resp, nil
}

func (s *messageServer) UnpinMessage(ctx context.Context, req *messagev1.UnpinMessageRequest) (*messagev1.UnpinMessageResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}

	audience, err := s.requireChannelPinPermission(ctx, req.GetChannelId(), req.GetActorUserId(), false)
	if err != nil {
		return nil, err
	}

	var unpinned bool
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		msg, err := txStore.GetMessageForUpdate(ctx, req.GetMessageId())
		if err != nil {
			return err
		}
		if msg.ChannelID != req.GetChannelId() {
			return notFound()
		}
		unpinned, err = txStore.UnpinMessage(ctx, req.GetChannelId(), req.GetMessageId())
		if err != nil {
			return err
		}
		if !unpinned {
			return nil
		}
		events, err := newPinEvents(
			EventTypeMessageUnpinned,
			req.GetChannelId(),
			req.GetMessageId(),
			req.GetActorUserId(),
			0,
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

	resp := new(messagev1.UnpinMessageResponse)
	resp.SetUnpinned(unpinned)
	return resp, nil
}

func (s *messageServer) ListPinnedMessages(ctx context.Context, req *messagev1.ListPinnedMessagesRequest) (*messagev1.ListPinnedMessagesResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	if _, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}

	items, err := s.svcCtx.Store.ListPinnedMessages(ctx, req.GetChannelId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	messages := make([]*model.Message, 0, len(items))
	messageIDs := make([]int64, 0, len(items))
	authorSet := make(map[int64]struct{}, len(items))
	authorIDs := make([]int64, 0, len(items))
	for _, item := range items {
		messages = append(messages, item.Message)
		messageIDs = append(messageIDs, item.Message.ID)
		if _, ok := authorSet[item.Message.AuthorID]; !ok {
			authorSet[item.Message.AuthorID] = struct{}{}
			authorIDs = append(authorIDs, item.Message.AuthorID)
		}
	}
	if err := s.hydrateAttachmentURLs(ctx, messages...); err != nil {
		return nil, err
	}
	mentionsByMessage, err := s.svcCtx.Store.ListMessagesMentions(ctx, messageIDs)
	if err != nil {
		return nil, mapStoreError(err)
	}
	reactionsByMessage, err := s.svcCtx.Store.ListMessagesReactions(ctx, messageIDs, req.GetUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	for _, msg := range messages {
		if mentions, ok := mentionsByMessage[msg.ID]; ok {
			msg.Mentions.UserIDs = mentions.UserIDs
			msg.Mentions.RoleIDs = mentions.RoleIDs
		}
		msg.Reactions = reactionsByMessage[msg.ID]
		msg.Pinned = true
	}

	var authors []*userv1.UserProfile
	if len(authorIDs) > 0 {
		const maxProfileBatchSize = 100
		slices.Sort(authorIDs)
		for chunk := range slices.Chunk(authorIDs, maxProfileBatchSize) {
			batchReq := new(userv1.BatchGetUserProfilesRequest)
			batchReq.SetUserIds(chunk)
			batchResp, err := s.svcCtx.UserClient.BatchGetUserProfiles(ctx, batchReq)
			if err != nil {
				return nil, err
			}
			if batchResp == nil {
				return nil, status.Error(codes.Internal, "user service returned an invalid response")
			}
			authors = append(authors, batchResp.GetProfiles()...)
		}
	}

	pbItems := make([]*messagev1.PinnedMessage, 0, len(items))
	for _, item := range items {
		pbItem := new(messagev1.PinnedMessage)
		pbItem.SetMessage(messageToProto(item.Message))
		pbItem.SetPinnedByUserId(item.PinnedByUserID)
		pbItem.SetPinnedAt(item.PinnedAt)
		pbItems = append(pbItems, pbItem)
	}

	resp := new(messagev1.ListPinnedMessagesResponse)
	resp.SetItems(pbItems)
	resp.SetAuthors(authors)
	return resp, nil
}
