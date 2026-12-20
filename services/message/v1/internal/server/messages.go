package server

import (
	"bytes"
	"context"
	"time"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/soasurs/cordis/gen/media/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

const mediaRefSyncTimeout = 5 * time.Second

func (s *messageServer) CreateMessage(ctx context.Context, req *messagev1.CreateMessageRequest) (*messagev1.CreateMessageResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetAuthorId() <= 0 {
		return nil, invalidRequest("author id is required")
	}
	if err := validateIdempotencyKey(req, s.svcCtx.Cfg.Idempotency.KeyLength()); err != nil {
		return nil, err
	}
	if err := validateContent(req.GetContent()); err != nil {
		return nil, err
	}
	if len(req.GetAttachments()) > s.svcCtx.Cfg.Limits.Attachments() {
		return nil, resourceLimitExceeded("attachment limit exceeded")
	}
	if err := validateFlags(req.GetFlags()); err != nil {
		return nil, err
	}
	if req.GetContent() == "" && len(req.GetAttachments()) == 0 {
		return nil, invalidRequest("content or attachments are required")
	}

	messageType, err := normalizeMessageType(req.GetType())
	if err != nil {
		return nil, err
	}
	attachments, err := s.resolveAttachments(
		ctx,
		req.GetChannelId(),
		req.GetAuthorId(),
		req.GetAttachments(),
	)
	if err != nil {
		return nil, err
	}
	if messageType == messagev1.MessageType_MESSAGE_TYPE_REPLY && req.GetReferencedMessageId() <= 0 {
		return nil, invalidRequest("referenced message id is required")
	}
	if messageType != messagev1.MessageType_MESSAGE_TYPE_REPLY && req.GetReferencedMessageId() != 0 {
		return nil, invalidRequest("referenced message is only valid for reply messages")
	}
	if (req.GetReferencedMessageId() == 0) != (req.GetReferencedChannelId() == 0) {
		return nil, invalidRequest("referenced message and channel must be set together")
	}
	audience, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetAuthorId(), permissionSendMessages)
	if err != nil {
		return nil, err
	}
	var allowedMentions *messagev1.AllowedMentions
	if req.HasAllowedMentions() {
		allowedMentions = req.GetAllowedMentions()
	}
	mentions, err := s.resolveMentions(ctx, req.GetContent(), allowedMentions, audience, req.GetAuthorId())
	if err != nil {
		return nil, err
	}
	if err := validateMentionsSet(mentions, s.svcCtx.Cfg.Limits.Mentions()); err != nil {
		return nil, err
	}
	enforceSlowmode := audience.guildID > 0 &&
		audience.rateLimitPerUser > 0 &&
		audience.permissions&(permissionManageMessages|permissionManageChannels) == 0
	if enforceSlowmode && !req.HasIdempotencyKey() {
		lastCreatedAt, err := s.svcCtx.Store.GetLastAuthorMessageCreatedAt(ctx, req.GetChannelId(), req.GetAuthorId())
		if err != nil {
			return nil, mapStoreError(err)
		}
		if lastCreatedAt > 0 && time.Now().UnixMilli()-lastCreatedAt < int64(audience.rateLimitPerUser)*1000 {
			return nil, slowmodeActive()
		}
	}

	if req.GetReferencedMessageId() != 0 {
		if _, err := s.requireChannelPermission(ctx, req.GetReferencedChannelId(), req.GetAuthorId(), permissionViewChannel); err != nil {
			return nil, err
		}
		referencedMessage, err := s.svcCtx.Store.GetMessage(ctx, req.GetReferencedMessageId())
		if err != nil {
			return nil, mapStoreError(err)
		}
		if referencedMessage.ChannelID != req.GetReferencedChannelId() {
			return nil, invalidRequest("referenced channel does not match referenced message")
		}
	}
	author, err := s.getAuthor(ctx, req.GetAuthorId())
	if err != nil {
		return nil, err
	}

	var requestHash []byte
	if req.HasIdempotencyKey() {
		requestHash, err = createMessageRequestHash(
			req.GetChannelId(),
			req.GetContent(),
			messageType,
			req.GetFlags(),
			req.GetReferencedMessageId(),
			req.GetReferencedChannelId(),
			attachments,
			mentions,
		)
		if err != nil {
			return nil, err
		}
	}

	messageID := s.svcCtx.Snowflake.Generate().Int64()
	newAttachmentIDs := attachmentAssetIDs(attachments)
	if len(newAttachmentIDs) > 0 {
		if err := s.attachMessageAttachmentReferences(ctx, messageID, newAttachmentIDs); err != nil {
			return nil, err
		}
	}
	var created *model.Message
	createdNewMessage := !req.HasIdempotencyKey()

	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		if req.HasIdempotencyKey() {
			now := time.Now().UnixMilli()
			claim, err := txStore.ClaimMessageIdempotency(ctx, store.ClaimMessageIdempotencyParams{
				ActorUserID:    req.GetAuthorId(),
				Operation:      createMessageOperation,
				IdempotencyKey: req.GetIdempotencyKey(),
				RequestHash:    requestHash,
				MessageID:      messageID,
				CreatedAt:      now,
				ExpiresAt:      now + s.svcCtx.Cfg.Idempotency.CreateMessageTTL().Milliseconds(),
			})
			if err != nil {
				return err
			}
			if !bytes.Equal(claim.RequestHash, requestHash) {
				return idempotencyKeyReused()
			}
			if !claim.Claimed {
				created, err = txStore.GetMessage(ctx, claim.MessageID)
				if err != nil {
					return err
				}
				stored, err := txStore.ListMessageMentions(ctx, claim.MessageID)
				if err != nil {
					return err
				}
				created.Mentions = *stored
				return nil
			}
			createdNewMessage = true
		}

		if enforceSlowmode {
			if err := txStore.LockAuthorSlowmode(ctx, req.GetChannelId(), req.GetAuthorId()); err != nil {
				return err
			}
			lastCreatedAt, err := txStore.GetLastAuthorMessageCreatedAt(ctx, req.GetChannelId(), req.GetAuthorId())
			if err != nil {
				return err
			}
			if lastCreatedAt > 0 && time.Now().UnixMilli()-lastCreatedAt < int64(audience.rateLimitPerUser)*1000 {
				return slowmodeActive()
			}
		}

		message, err := txStore.CreateMessage(ctx, store.CreateMessageParams{
			MessageID:           messageID,
			ChannelID:           req.GetChannelId(),
			AuthorID:            req.GetAuthorId(),
			Content:             req.GetContent(),
			Type:                int32(messageType),
			Flags:               req.GetFlags(),
			ReferencedMessageID: req.GetReferencedMessageId(),
			ReferencedChannelID: req.GetReferencedChannelId(),
			Attachments:         attachments,
		})
		if err != nil {
			return err
		}
		created = message
		copyAttachmentURLs(created.Attachments, attachments)

		if err := txStore.ReplaceMessageMentions(ctx, messageID, mentions); err != nil {
			return err
		}
		created.Mentions = mentions
		if audience.guildID == 0 {
			if err := txStore.TouchDmChannelActivity(ctx, req.GetChannelId(), created.ID, created.CreatedAt); err != nil {
				return err
			}
		} else if audience.parentChannelID > 0 {
			if _, err := txStore.JoinThread(ctx, audience.channelID, req.GetAuthorId(), created.CreatedAt); err != nil {
				return err
			}
			if err := txStore.TouchThreadActivity(ctx, audience.channelID, created.ID, created.CreatedAt); err != nil {
				return err
			}
		}

		events, err := newMessageCreatedEvents(
			created,
			author,
			mentions,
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
		if len(newAttachmentIDs) > 0 {
			s.syncMessageAttachmentReferencesBestEffort(ctx, messageID, nil)
		}
		return nil, mapStoreError(err)
	}
	if !createdNewMessage && len(newAttachmentIDs) > 0 {
		s.syncMessageAttachmentReferencesBestEffort(ctx, messageID, nil)
	}
	if createdNewMessage {
		copyAttachmentURLs(created.Attachments, attachments)
	} else {
		if err := s.hydrateAttachmentURLs(ctx, created); err != nil {
			return nil, err
		}
		if err := s.hydrateMessageExtras(ctx, req.GetAuthorId(), created); err != nil {
			return nil, err
		}
	}

	resp := new(messagev1.CreateMessageResponse)
	resp.SetMessage(messageToProto(created))
	resp.SetAuthor(author)
	return resp, nil
}

func (s *messageServer) UpdateMessage(ctx context.Context, req *messagev1.UpdateMessageRequest) (*messagev1.UpdateMessageResponse, error) {
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}
	if !req.HasContent() && !req.HasFlags() && !req.HasAttachments() {
		return nil, invalidRequest("at least one field must be updated")
	}
	if req.HasAllowedMentions() && !req.HasContent() {
		return nil, invalidRequest("allowed_mentions requires content")
	}
	current, err := s.svcCtx.Store.GetMessage(ctx, req.GetMessageId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if current.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
		return nil, invalidRequest("thread starter messages cannot be edited")
	}
	requiredPermission := permissionViewChannel | permissionSendMessages
	hasModPermission := current.AuthorID != req.GetActorUserId()
	if hasModPermission {
		requiredPermission |= permissionManageMessages
	}
	audience, err := s.requireChannelPermission(ctx, current.ChannelID, req.GetActorUserId(), requiredPermission)
	if err != nil {
		return nil, err
	}
	author, err := s.getAuthor(ctx, current.AuthorID)
	if err != nil {
		return nil, err
	}

	params := store.UpdateMessageParams{
		MessageID:        req.GetMessageId(),
		ActorUserID:      req.GetActorUserId(),
		HasModPermission: hasModPermission,
	}
	attachmentURLSource := current.Attachments
	if req.HasContent() {
		content := req.GetContent()
		if err := validateContent(content); err != nil {
			return nil, err
		}
		params.Content = &content
	}
	if req.HasFlags() {
		flags := req.GetFlags()
		if err := validateFlags(flags); err != nil {
			return nil, err
		}
		flags |= current.Flags & int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD)
		params.Flags = &flags
	}
	var newAttachmentIDs []int64
	if req.HasAttachments() {
		if len(req.GetAttachments().GetAttachments()) > s.svcCtx.Cfg.Limits.Attachments() {
			return nil, resourceLimitExceeded("attachment limit exceeded")
		}
		attachments, err := s.resolveAttachments(
			ctx,
			current.ChannelID,
			req.GetActorUserId(),
			req.GetAttachments().GetAttachments(),
		)
		if err != nil {
			return nil, err
		}
		params.Attachments = &attachments
		attachmentURLSource = attachments
		newAttachmentIDs = attachmentAssetIDs(attachments)
	}
	var newMentions model.MessageMentions
	if req.HasContent() {
		var allowedMentions *messagev1.AllowedMentions
		if req.HasAllowedMentions() {
			allowedMentions = req.GetAllowedMentions()
		}
		newMentions, err = s.resolveMentions(ctx, req.GetContent(), allowedMentions, audience, req.GetActorUserId())
		if err != nil {
			return nil, err
		}
		if err := validateMentionsSet(newMentions, s.svcCtx.Cfg.Limits.Mentions()); err != nil {
			return nil, err
		}
	}
	if !req.HasAttachments() {
		if err := s.hydrateAttachmentURLs(ctx, current); err != nil {
			return nil, err
		}
		attachmentURLSource = current.Attachments
	}
	if req.HasAttachments() && len(newAttachmentIDs) > 0 {
		if err := s.attachMessageAttachmentReferences(ctx, req.GetMessageId(), newAttachmentIDs); err != nil {
			return nil, err
		}
	}

	var updated *model.Message
	var mentions model.MessageMentions
	var previousMentions model.MessageMentions

	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		message, err := txStore.UpdateMessage(ctx, params)
		if err != nil {
			return err
		}
		updated = message
		copyAttachmentURLs(updated.Attachments, attachmentURLSource)

		if req.HasContent() {
			stored, err := txStore.ListMessageMentions(ctx, req.GetMessageId())
			if err != nil {
				return err
			}
			previousMentions = *stored
			if err := txStore.ReplaceMessageMentions(ctx, req.GetMessageId(), newMentions); err != nil {
				return err
			}
			mentions = newMentions
		} else {
			stored, err := txStore.ListMessageMentions(ctx, req.GetMessageId())
			if err != nil {
				return err
			}
			mentions = *stored
		}
		events, err := newMessageUpdatedEvents(
			updated,
			author,
			mentions,
			previousMentions,
			req.HasContent(),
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
		if req.HasAttachments() && len(newAttachmentIDs) > 0 {
			s.syncMessageAttachmentReferencesBestEffort(ctx, req.GetMessageId(), attachmentAssetIDs(current.Attachments))
		}
		return nil, mapStoreError(err)
	}
	if req.HasAttachments() && (len(current.Attachments) > 0 || len(newAttachmentIDs) > 0) {
		s.syncMessageAttachmentReferencesBestEffort(ctx, req.GetMessageId(), newAttachmentIDs)
	}
	updated.Mentions = mentions
	copyAttachmentURLs(updated.Attachments, attachmentURLSource)
	if err := s.hydrateMessageExtras(ctx, req.GetActorUserId(), updated); err != nil {
		return nil, err
	}

	resp := new(messagev1.UpdateMessageResponse)
	resp.SetMessage(messageToProto(updated))
	resp.SetAuthor(author)
	return resp, nil
}

func (s *messageServer) DeleteMessage(ctx context.Context, req *messagev1.DeleteMessageRequest) (*messagev1.DeleteMessageResponse, error) {
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}
	current, err := s.svcCtx.Store.GetMessage(ctx, req.GetMessageId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if current.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
		return nil, invalidRequest("thread starter messages cannot be deleted")
	}
	requiredPermission := permissionViewChannel | permissionSendMessages
	hasModPermission := current.AuthorID != req.GetActorUserId()
	if hasModPermission {
		requiredPermission |= permissionManageMessages
	}
	audience, err := s.requireChannelPermission(ctx, current.ChannelID, req.GetActorUserId(), requiredPermission)
	if err != nil {
		return nil, err
	}

	var deleted *model.Message
	var mentions model.MessageMentions
	var lastMessageID int64
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		var err error
		stored, err := txStore.ListMessageMentions(ctx, req.GetMessageId())
		if err != nil {
			return err
		}
		mentions = *stored
		message, err := txStore.DeleteMessage(ctx, req.GetMessageId(), req.GetActorUserId(), hasModPermission)
		if err != nil {
			return err
		}
		if err := txStore.ReplaceMessageMentions(ctx, req.GetMessageId(), model.MessageMentions{}); err != nil {
			return err
		}
		unpinned, err := txStore.UnpinMessage(ctx, message.ChannelID, message.ID)
		if err != nil {
			return err
		}
		if audience.guildID == 0 {
			if err := txStore.RefreshDmChannelActivity(ctx, message.ChannelID); err != nil {
				return err
			}
		} else if audience.parentChannelID > 0 {
			if err := txStore.RefreshThreadActivity(ctx, audience.channelID); err != nil {
				return err
			}
		}
		deleted = message
		lastMessageID, err = txStore.GetLastMessageID(ctx, message.ChannelID)
		if err != nil {
			return err
		}
		if unpinned {
			unpinEvents, err := newPinEvents(
				EventTypeMessageUnpinned,
				message.ChannelID,
				message.ID,
				req.GetActorUserId(),
				0,
				audience,
				s.svcCtx.Snowflake.Generate().Int64(),
			)
			if err != nil {
				return err
			}
			if err := s.enqueueMessageEvents(
				ctx,
				txStore,
				unpinEvents,
				s.svcCtx.Cfg.Kafka.EventTopic(),
				s.svcCtx.Cfg.Outbox.MessageShards(),
				eventoutbox.MessageNotifyChannel,
			); err != nil {
				return err
			}
		}
		events, err := newMessageDeletedEvents(
			deleted,
			lastMessageID,
			mentions,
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
	if deleted != nil && len(deleted.Attachments) > 0 {
		s.syncMessageAttachmentReferencesBestEffort(ctx, deleted.ID, nil)
	}

	resp := new(messagev1.DeleteMessageResponse)
	resp.SetOk(true)
	return resp, nil
}

func (s *messageServer) GetMessage(ctx context.Context, req *messagev1.GetMessageRequest) (*messagev1.GetMessageResponse, error) {
	if req.GetMessageId() <= 0 {
		return nil, invalidRequest("message id is required")
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	message, err := s.svcCtx.Store.GetMessage(ctx, req.GetMessageId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if _, err := s.requireChannelPermission(ctx, message.ChannelID, req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	if err := s.hydrateAttachmentURLs(ctx, message); err != nil {
		return nil, err
	}
	mentions, err := s.svcCtx.Store.ListMessageMentions(ctx, message.ID)
	if err != nil {
		return nil, mapStoreError(err)
	}
	message.Mentions.UserIDs = mentions.UserIDs
	message.Mentions.RoleIDs = mentions.RoleIDs
	message.Mentions.ChannelIDs = mentions.ChannelIDs
	message.Mentions.Everyone = mentions.Everyone
	if err := s.hydrateMessageExtras(ctx, req.GetUserId(), message); err != nil {
		return nil, err
	}
	author, err := s.getAuthor(ctx, message.AuthorID)
	if err != nil {
		return nil, err
	}

	resp := new(messagev1.GetMessageResponse)
	resp.SetMessage(messageToProto(message))
	resp.SetAuthor(author)
	return resp, nil
}

func (s *messageServer) ListMessages(ctx context.Context, req *messagev1.ListMessagesRequest) (*messagev1.ListMessagesResponse, error) {
	if req.GetChannelId() <= 0 {
		return nil, invalidRequest("channel id is required")
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	if _, err := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	limit, err := normalizeLimit(req.GetLimit(), defaultMessageLimit, maxMessageLimit)
	if err != nil {
		return nil, err
	}

	params := store.ListMessagesParams{
		ChannelID: req.GetChannelId(),
		Limit:     limit,
	}
	switch {
	case req.HasBefore():
		if req.GetBefore() <= 0 {
			return nil, invalidRequest("before cursor must be positive")
		}
		params.Before = req.GetBefore()
	case req.HasAfter():
		if req.GetAfter() <= 0 {
			return nil, invalidRequest("after cursor must be positive")
		}
		params.After = req.GetAfter()
	case req.HasAround():
		if req.GetAround() <= 0 {
			return nil, invalidRequest("around cursor must be positive")
		}
		params.Around = req.GetAround()
	}

	messages, err := s.svcCtx.Store.ListMessages(ctx, params)
	if err != nil {
		return nil, err
	}
	if err := s.hydrateAttachmentURLs(ctx, messages...); err != nil {
		return nil, err
	}
	messageIDs := make([]int64, 0, len(messages))
	for _, message := range messages {
		messageIDs = append(messageIDs, message.ID)
	}
	mentionsByMessage, err := s.svcCtx.Store.ListMessagesMentions(ctx, messageIDs)
	if err != nil {
		return nil, mapStoreError(err)
	}
	for _, message := range messages {
		if mentions, ok := mentionsByMessage[message.ID]; ok {
			message.Mentions.UserIDs = mentions.UserIDs
			message.Mentions.RoleIDs = mentions.RoleIDs
			message.Mentions.ChannelIDs = mentions.ChannelIDs
			message.Mentions.Everyone = mentions.Everyone
		}
	}
	if err := s.hydrateMessageExtras(ctx, req.GetUserId(), messages...); err != nil {
		return nil, err
	}
	resp := new(messagev1.ListMessagesResponse)
	resp.SetMessages(messagesToProto(messages))
	setListCursors(resp, messages)
	return resp, nil
}

func messagesToProto(messages []*model.Message) []*messagev1.Message {
	values := make([]*messagev1.Message, 0, len(messages))
	for _, message := range messages {
		values = append(values, messageToProto(message))
	}
	return values
}

func (s *messageServer) getAuthor(ctx context.Context, userID int64) (*userv1.UserProfile, error) {
	req := new(userv1.GetUserProfileRequest)
	req.SetUserId(userID)
	resp, err := s.svcCtx.UserClient.GetUserProfile(ctx, req)
	if err != nil {
		return nil, err
	}
	profile := resp.GetProfile()
	if profile == nil || profile.GetUserId() != userID {
		return nil, status.Error(codes.Internal, "user service returned an invalid profile")
	}
	return profile, nil
}

func setListCursors(resp *messagev1.ListMessagesResponse, messages []*model.Message) {
	if len(messages) == 0 {
		return
	}
	minID := messages[0].ID
	maxID := messages[0].ID
	for _, message := range messages[1:] {
		if message.ID < minID {
			minID = message.ID
		}
		if message.ID > maxID {
			maxID = message.ID
		}
	}
	resp.SetBeforeCursor(minID)
	resp.SetAfterCursor(maxID)
}

func attachmentAssetIDs(attachments []model.Attachment) []int64 {
	if len(attachments) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(attachments))
	for _, attachment := range attachments {
		if attachment.AssetID > 0 {
			ids = append(ids, attachment.AssetID)
		}
	}
	return ids
}

func (s *messageServer) attachMessageAttachmentReferences(ctx context.Context, messageID int64, assetIDs []int64) error {
	req := new(mediav1.AttachAssetReferencesRequest)
	req.SetOwnerType(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT)
	req.SetOwnerId(messageID)
	req.SetAssetIds(assetIDs)
	_, err := s.svcCtx.MediaClient.AttachAssetReferences(ctx, req)
	return err
}

func (s *messageServer) syncMessageAttachmentReferencesBestEffort(ctx context.Context, messageID int64, assetIDs []int64) {
	syncCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mediaRefSyncTimeout)
	defer cancel()
	req := new(mediav1.SyncAssetReferencesRequest)
	req.SetOwnerType(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT)
	req.SetOwnerId(messageID)
	if len(assetIDs) > 0 {
		req.SetAssetIds(assetIDs)
	}
	if _, err := s.svcCtx.MediaClient.SyncAssetReferences(syncCtx, req); err != nil {
		logx.WithContext(ctx).Errorw("sync message attachment references",
			logx.Field("message_id", messageID),
			logx.Field("err", err),
		)
	}
}

func (s *messageServer) hydrateMessageExtras(ctx context.Context, viewerUserID int64, messages ...*model.Message) error {
	if len(messages) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(messages))
	for _, msg := range messages {
		ids = append(ids, msg.ID)
	}
	reactionsByMessage, err := s.svcCtx.Store.ListMessagesReactions(ctx, ids, viewerUserID)
	if err != nil {
		return mapStoreError(err)
	}
	pinnedIDs, err := s.svcCtx.Store.ListPinnedMessageIDs(ctx, ids)
	if err != nil {
		return mapStoreError(err)
	}
	for _, msg := range messages {
		msg.Reactions = reactionsByMessage[msg.ID]
		msg.Pinned = pinnedIDs[msg.ID]
	}
	return nil
}
