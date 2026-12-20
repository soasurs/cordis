package server

import (
	"context"
	"slices"
	"time"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

const (
	minBulkDeleteMessages = 2
	maxBulkDeleteMessages = 100
)

func (s *messageServer) BulkDeleteMessages(
	ctx context.Context,
	req *messagev1.BulkDeleteMessagesRequest,
) (*messagev1.BulkDeleteMessagesResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}
	rawIDs := req.GetMessageIds()
	if len(rawIDs) < minBulkDeleteMessages || len(rawIDs) > maxBulkDeleteMessages {
		return nil, invalidRequest("bulk delete requires between 2 and 100 message ids")
	}
	seen := make(map[int64]struct{}, len(rawIDs))
	messageIDs := make([]int64, 0, len(rawIDs))
	for _, id := range rawIDs {
		if id <= 0 {
			return nil, invalidRequest("message id must be positive")
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		messageIDs = append(messageIDs, id)
	}
	if len(messageIDs) < minBulkDeleteMessages {
		return nil, invalidRequest("bulk delete requires at least 2 unique message ids")
	}
	slices.Sort(messageIDs)

	audience, err := s.requireChannelPermission(
		ctx, req.GetChannelId(), req.GetActorUserId(),
		permissionViewChannel|permissionManageMessages,
	)
	if err != nil {
		return nil, err
	}
	if audience.guildID == 0 {
		return nil, invalidRequest("bulk delete is only supported in guild channels")
	}

	deletedAt := time.Now().UnixMilli()
	var deleted []*model.Message
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		var txErr error
		deleted, txErr = txStore.BulkDeleteMessages(ctx, req.GetChannelId(), messageIDs, deletedAt)
		if txErr != nil {
			return txErr
		}
		if len(deleted) == 0 {
			return nil
		}
		deletedIDs := make([]int64, 0, len(deleted))
		for _, msg := range deleted {
			deletedIDs = append(deletedIDs, msg.ID)
		}
		slices.Sort(deletedIDs)

		unpinnedIDs, txErr := txStore.UnpinMessages(ctx, req.GetChannelId(), deletedIDs)
		if txErr != nil {
			return txErr
		}
		if audience.parentChannelID > 0 {
			if txErr := txStore.RefreshThreadActivity(ctx, audience.channelID); txErr != nil {
				return txErr
			}
		}
		lastMessageID, txErr := txStore.GetLastMessageID(ctx, req.GetChannelId())
		if txErr != nil {
			return txErr
		}

		events := make([]messageEvent, 0, len(unpinnedIDs)+1)
		for _, unpinnedID := range unpinnedIDs {
			unpinEvents, evErr := newPinEvents(
				EventTypeMessageUnpinned,
				req.GetChannelId(),
				unpinnedID,
				req.GetActorUserId(),
				0,
				audience,
				s.svcCtx.Snowflake.Generate().Int64(),
			)
			if evErr != nil {
				return evErr
			}
			events = append(events, unpinEvents...)
		}
		bulkEvent, evErr := newMessageDeletedBulkEvent(
			audience, deletedIDs, lastMessageID, deletedAt, s.svcCtx.Snowflake.Generate().Int64(),
		)
		if evErr != nil {
			return evErr
		}
		events = append(events, bulkEvent)
		return s.enqueueMessageEvents(
			ctx, txStore, events,
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.MessageShards(),
			eventoutbox.MessageNotifyChannel,
		)
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	deletedIDs := make([]int64, 0, len(deleted))
	for _, msg := range deleted {
		deletedIDs = append(deletedIDs, msg.ID)
		if len(msg.Attachments) > 0 {
			s.syncMessageAttachmentReferencesBestEffort(ctx, msg.ID, nil)
		}
	}
	slices.Sort(deletedIDs)

	resp := new(messagev1.BulkDeleteMessagesResponse)
	resp.SetDeletedMessageIds(deletedIDs)
	return resp, nil
}
