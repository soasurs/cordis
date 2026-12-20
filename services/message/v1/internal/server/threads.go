package server

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/services/message/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

const (
	defaultThreadAutoArchiveMinutes int32 = 1440
	maxThreadNameRunes              int   = 100
)

func searchMessagesParams(channelIDs []int64, query string, authorID int64, hasAttachments bool, beforeID int64, limit int) store.SearchMessagesParams {
	return store.SearchMessagesParams{
		ChannelIDs:     channelIDs,
		Query:          query,
		AuthorID:       authorID,
		HasAttachments: hasAttachments,
		BeforeID:       beforeID,
		Limit:          limit,
	}
}

func normalizeThreadName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", invalidRequest("thread name is required")
	}
	if utf8.RuneCountInString(name) > maxThreadNameRunes {
		return "", invalidRequest("thread name is too long")
	}
	return name, nil
}

func normalizeAutoArchiveMinutes(minutes int32, requiredDefault bool) (int32, error) {
	if minutes == 0 && requiredDefault {
		return defaultThreadAutoArchiveMinutes, nil
	}
	switch minutes {
	case 60, 1440, 4320, 10080:
		return minutes, nil
	default:
		return 0, invalidRequest("auto_archive_duration_minutes must be 60, 1440, 4320, or 10080")
	}
}

func (s *messageServer) CreateThread(
	ctx context.Context,
	req *messagev1.CreateThreadRequest,
) (*messagev1.CreateThreadResponse, error) {
	if req.GetParentChannelId() <= 0 {
		return nil, invalidRequest("parent channel id is required")
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}
	if req.GetStarterMessageId() < 0 {
		return nil, invalidRequest("starter message id must not be negative")
	}
	name, err := normalizeThreadName(req.GetName())
	if err != nil {
		return nil, err
	}
	autoArchive, err := normalizeAutoArchiveMinutes(req.GetAutoArchiveDurationMinutes(), true)
	if err != nil {
		return nil, err
	}

	audience, err := s.requireChannelPermission(
		ctx, req.GetParentChannelId(), req.GetActorUserId(),
		permissionViewChannel|permissionSendMessages,
	)
	if err != nil {
		return nil, err
	}
	if audience.guildID == 0 {
		return nil, invalidRequest("threads are only supported in guild text channels")
	}
	if audience.parentChannelID > 0 {
		return nil, invalidRequest("threads cannot be nested inside another thread")
	}

	author, err := s.getAuthor(ctx, req.GetActorUserId())
	if err != nil {
		return nil, err
	}

	var starterAuthor *userv1.UserProfile
	if req.GetStarterMessageId() > 0 {
		preStarter, preErr := s.svcCtx.Store.GetMessage(ctx, req.GetStarterMessageId())
		if preErr != nil {
			return nil, mapStoreError(preErr)
		}
		if preStarter.ChannelID != req.GetParentChannelId() {
			return nil, invalidRequest("starter message does not belong to parent channel")
		}
		if preStarter.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
			return nil, invalidRequest("thread starter messages cannot have threads")
		}
		if preStarter.Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD) != 0 {
			return nil, invalidRequest("message already has a thread")
		}
		starterAuthor = author
		if preStarter.AuthorID != author.GetUserId() {
			starterAuthor, err = s.getAuthor(ctx, preStarter.AuthorID)
			if err != nil {
				return nil, err
			}
		}
	}

	now := time.Now().UnixMilli()
	threadID := s.svcCtx.Snowflake.Generate().Int64()
	if req.GetStarterMessageId() > 0 {
		threadID = req.GetStarterMessageId()
	}

	var created *model.Thread
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		var updatedStarter *model.Message
		var starterMentions model.MessageMentions
		if req.GetStarterMessageId() > 0 {
			starter, txErr := txStore.GetMessageForUpdate(ctx, req.GetStarterMessageId())
			if txErr != nil {
				return txErr
			}
			if starter.ChannelID != req.GetParentChannelId() {
				return invalidRequest("starter message does not belong to parent channel")
			}
			if starter.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
				return invalidRequest("thread starter messages cannot have threads")
			}
			if starter.Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD) != 0 {
				return invalidRequest("message already has a thread")
			}
			updatedStarter, txErr = txStore.SetMessageHasThreadFlag(ctx, starter.ID, true, now)
			if txErr != nil {
				return txErr
			}
			storedMentions, txErr := txStore.ListMessageMentions(ctx, starter.ID)
			if txErr != nil {
				return txErr
			}
			starterMentions = *storedMentions
		}

		starterCreateParams := store.CreateMessageParams{
			MessageID: s.svcCtx.Snowflake.Generate().Int64(),
			ChannelID: threadID,
			AuthorID:  req.GetActorUserId(),
			Content:   name,
			Type:      int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER),
		}
		if req.GetStarterMessageId() > 0 {
			starterCreateParams.ReferencedMessageID = req.GetStarterMessageId()
			starterCreateParams.ReferencedChannelID = req.GetParentChannelId()
		}
		starterMsg, txErr := txStore.CreateMessage(ctx, starterCreateParams)
		if txErr != nil {
			return txErr
		}

		created, txErr = txStore.CreateThread(ctx, &model.Thread{
			ID:                         threadID,
			GuildID:                    audience.guildID,
			ParentChannelID:            req.GetParentChannelId(),
			StarterMessageID:           req.GetStarterMessageId(),
			CreatorUserID:              req.GetActorUserId(),
			Name:                       name,
			AutoArchiveDurationMinutes: autoArchive,
			MessageCount:               0,
			LastMessageID:              starterMsg.ID,
			LastActivityAt:             starterMsg.CreatedAt,
			CreatedAt:                  now,
			UpdatedAt:                  now,
		})
		if txErr != nil {
			return txErr
		}
		if _, txErr := txStore.JoinThread(ctx, created.ID, req.GetActorUserId(), now); txErr != nil {
			return txErr
		}
		created.MemberCount = 1
		created.Joined = true

		events := make([]messageEvent, 0, 3)
		threadEvent, evErr := newThreadEvent(EventTypeThreadCreated, created, s.svcCtx.Snowflake.Generate().Int64())
		if evErr != nil {
			return evErr
		}
		events = append(events, threadEvent)

		threadAudience := messageAudience{
			guildID:         audience.guildID,
			channelID:       created.ID,
			parentChannelID: created.ParentChannelID,
		}
		starterCreatedEvents, evErr := newMessageCreatedEvents(
			starterMsg, author, model.MessageMentions{}, threadAudience, s.svcCtx.Snowflake.Generate().Int64(),
		)
		if evErr != nil {
			return evErr
		}
		events = append(events, starterCreatedEvents...)

		if updatedStarter != nil {
			if starterAuthor == nil {
				starterAuthor = author
			}
			updatedEvents, evErr := newMessageUpdatedEvents(
				updatedStarter, starterAuthor, starterMentions, model.MessageMentions{}, false, audience,
				s.svcCtx.Snowflake.Generate().Int64(),
			)
			if evErr != nil {
				return evErr
			}
			events = append(events, updatedEvents...)
		}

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

	resp := new(messagev1.CreateThreadResponse)
	resp.SetThread(threadToProto(created))
	return resp, nil
}

func (s *messageServer) GetThread(
	ctx context.Context,
	req *messagev1.GetThreadRequest,
) (*messagev1.GetThreadResponse, error) {
	if req.GetThreadId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalidRequest("thread id and user id are required")
	}
	thread, err := s.svcCtx.Store.GetThread(ctx, req.GetThreadId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if _, err := s.authorizeGuildChannel(ctx, thread.ParentChannelID, req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	memberCount, err := s.svcCtx.Store.CountThreadMembers(ctx, thread.ID)
	if err != nil {
		return nil, mapStoreError(err)
	}
	joined, err := s.svcCtx.Store.IsThreadMember(ctx, thread.ID, req.GetUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	thread.MemberCount = memberCount
	thread.Joined = joined

	resp := new(messagev1.GetThreadResponse)
	resp.SetThread(threadToProto(thread))
	return resp, nil
}

func (s *messageServer) ListThreads(
	ctx context.Context,
	req *messagev1.ListThreadsRequest,
) (*messagev1.ListThreadsResponse, error) {
	if req.GetParentChannelId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalidRequest("parent channel id and user id are required")
	}
	limit, err := normalizeLimit(req.GetLimit(), defaultMessageLimit, maxMessageLimit)
	if err != nil {
		return nil, err
	}
	token, err := readCursor(req.HasCursor(), req.GetCursor())
	if err != nil {
		return nil, err
	}
	var beforeAct, beforeID int64
	if token != "" {
		payload, ok, decErr := cursor.Decode[channelThreadsPayload](s.svcCtx.Cursors, cursor.KindChannelThreads, token)
		if decErr != nil {
			return nil, invalidRequest("cursor is invalid")
		}
		if ok && (payload.UserID != req.GetUserId() ||
			payload.ParentChannelID != req.GetParentChannelId() ||
			payload.Archived != req.GetArchived() ||
			payload.BeforeLastActivityAt <= 0 ||
			payload.BeforeID <= 0) {
			return nil, invalidRequest("cursor is invalid")
		}
		beforeAct = payload.BeforeLastActivityAt
		beforeID = payload.BeforeID
	}

	if _, err := s.authorizeGuildChannel(ctx, req.GetParentChannelId(), req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	threads, err := s.svcCtx.Store.ListThreads(ctx, store.ListThreadsParams{
		ParentChannelID:      req.GetParentChannelId(),
		Archived:             req.GetArchived(),
		BeforeLastActivityAt: beforeAct,
		BeforeID:             beforeID,
		Limit:                limit + 1,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	page, hasMore := cursor.Trim(threads, limit)
	if len(page) > 0 {
		threadIDs := make([]int64, 0, len(page))
		for _, thread := range page {
			threadIDs = append(threadIDs, thread.ID)
		}
		statsByThread, statsErr := s.svcCtx.Store.ListThreadMemberStats(ctx, threadIDs, req.GetUserId())
		if statsErr != nil {
			return nil, mapStoreError(statsErr)
		}
		for _, thread := range page {
			if stats, ok := statsByThread[thread.ID]; ok {
				thread.MemberCount = stats.MemberCount
				thread.Joined = stats.Joined
			}
		}
	}

	protoThreads := make([]*messagev1.Thread, 0, len(page))
	for _, thread := range page {
		protoThreads = append(protoThreads, threadToProto(thread))
	}
	resp := new(messagev1.ListThreadsResponse)
	resp.SetThreads(protoThreads)
	if hasMore && len(page) > 0 {
		last := page[len(page)-1]
		next, encErr := s.svcCtx.Cursors.Encode(cursor.KindChannelThreads, channelThreadsPayload{
			UserID:               req.GetUserId(),
			ParentChannelID:      req.GetParentChannelId(),
			Archived:             req.GetArchived(),
			BeforeLastActivityAt: last.LastActivityAt,
			BeforeID:             last.ID,
		})
		if encErr != nil {
			return nil, status.Error(codes.Internal, "failed to encode cursor")
		}
		resp.SetNextCursor(next)
	}
	return resp, nil
}

func (s *messageServer) UpdateThread(
	ctx context.Context,
	req *messagev1.UpdateThreadRequest,
) (*messagev1.UpdateThreadResponse, error) {
	if req.GetThreadId() <= 0 || req.GetActorUserId() <= 0 {
		return nil, invalidRequest("thread id and actor user id are required")
	}
	params := store.UpdateThreadParams{
		ThreadID:  req.GetThreadId(),
		UpdatedAt: time.Now().UnixMilli(),
	}
	hasField := false
	if req.HasName() {
		name, err := normalizeThreadName(req.GetName())
		if err != nil {
			return nil, err
		}
		params.Name = &name
		hasField = true
	}
	if req.HasArchived() {
		archived := req.GetArchived()
		params.Archived = &archived
		hasField = true
	}
	if req.HasLocked() {
		locked := req.GetLocked()
		params.Locked = &locked
		hasField = true
	}
	if req.HasAutoArchiveDurationMinutes() {
		minutes, err := normalizeAutoArchiveMinutes(req.GetAutoArchiveDurationMinutes(), false)
		if err != nil {
			return nil, err
		}
		params.AutoArchiveDurationMinutes = &minutes
		hasField = true
	}
	if !hasField {
		return nil, invalidRequest("at least one thread field is required")
	}

	thread, err := s.svcCtx.Store.GetThread(ctx, req.GetThreadId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	authResp, err := s.authorizeGuildChannel(ctx, thread.ParentChannelID, req.GetActorUserId(), permissionViewChannel)
	if err != nil {
		return nil, err
	}
	canManage := authResp.GetPermissions()&permissionManageThreads != 0
	isCreator := thread.CreatorUserID == req.GetActorUserId()
	if !canManage {
		if !isCreator || authResp.GetPermissions()&permissionSendMessages == 0 {
			return nil, permissionDenied()
		}
		if params.Locked != nil || thread.Locked {
			return nil, permissionDenied()
		}
	}

	var updated *model.Thread
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		if !canManage {
			txThread, txErr := txStore.GetThreadForUpdate(ctx, req.GetThreadId())
			if txErr != nil {
				return txErr
			}
			if txThread.Locked {
				return store.ErrPermissionDenied
			}
		}
		var txErr error
		updated, txErr = txStore.UpdateThread(ctx, params)
		if txErr != nil {
			return txErr
		}
		memberCount, txErr := txStore.CountThreadMembers(ctx, updated.ID)
		if txErr != nil {
			return txErr
		}
		joined, txErr := txStore.IsThreadMember(ctx, updated.ID, req.GetActorUserId())
		if txErr != nil {
			return txErr
		}
		updated.MemberCount = memberCount
		updated.Joined = joined
		event, evErr := newThreadEvent(EventTypeThreadUpdated, updated, s.svcCtx.Snowflake.Generate().Int64())
		if evErr != nil {
			return evErr
		}
		return s.enqueueMessageEvents(
			ctx, txStore, []messageEvent{event},
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.MessageShards(),
			eventoutbox.MessageNotifyChannel,
		)
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(messagev1.UpdateThreadResponse)
	resp.SetThread(threadToProto(updated))
	return resp, nil
}

func (s *messageServer) DeleteThread(
	ctx context.Context,
	req *messagev1.DeleteThreadRequest,
) (*messagev1.DeleteThreadResponse, error) {
	if req.GetThreadId() <= 0 || req.GetActorUserId() <= 0 {
		return nil, invalidRequest("thread id and actor user id are required")
	}
	thread, err := s.svcCtx.Store.GetThread(ctx, req.GetThreadId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	authResp, err := s.authorizeGuildChannel(ctx, thread.ParentChannelID, req.GetActorUserId(), permissionViewChannel)
	if err != nil {
		return nil, err
	}
	canManage := authResp.GetPermissions()&permissionManageThreads != 0
	isCreator := thread.CreatorUserID == req.GetActorUserId()
	if !canManage && (!isCreator || thread.Locked || authResp.GetPermissions()&permissionSendMessages == 0) {
		return nil, permissionDenied()
	}

	var starterAuthor *userv1.UserProfile
	if thread.StarterMessageID > 0 {
		preStarter, preErr := s.svcCtx.Store.GetMessage(ctx, thread.StarterMessageID)
		if preErr != nil && !errors.Is(preErr, sql.ErrNoRows) {
			return nil, mapStoreError(preErr)
		}
		if preStarter != nil {
			starterAuthor, err = s.getAuthor(ctx, preStarter.AuthorID)
			if err != nil {
				return nil, err
			}
		}
	}

	deletedAt := time.Now().UnixMilli()
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		if !canManage {
			txThread, txErr := txStore.GetThreadForUpdate(ctx, req.GetThreadId())
			if txErr != nil {
				return txErr
			}
			if txThread.Locked {
				return store.ErrPermissionDenied
			}
		}
		deleted, txErr := txStore.DeleteThread(ctx, req.GetThreadId(), deletedAt)
		if txErr != nil {
			return txErr
		}
		events := make([]messageEvent, 0, 2)
		if deleted.StarterMessageID > 0 {
			updatedStarter, flagErr := txStore.SetMessageHasThreadFlag(ctx, deleted.StarterMessageID, false, deletedAt)
			if flagErr != nil && !errors.Is(flagErr, sql.ErrNoRows) {
				return flagErr
			}
			if updatedStarter != nil && starterAuthor != nil {
				storedMentions, mErr := txStore.ListMessageMentions(ctx, updatedStarter.ID)
				if mErr != nil {
					return mErr
				}
				parentAudience := messageAudience{
					guildID:   deleted.GuildID,
					channelID: deleted.ParentChannelID,
				}
				updatedEvents, evErr := newMessageUpdatedEvents(
					updatedStarter, starterAuthor, *storedMentions, model.MessageMentions{}, false, parentAudience,
					s.svcCtx.Snowflake.Generate().Int64(),
				)
				if evErr != nil {
					return evErr
				}
				events = append(events, updatedEvents...)
			}
		}
		threadEvent, evErr := newThreadDeletedEvent(deleted, s.svcCtx.Snowflake.Generate().Int64())
		if evErr != nil {
			return evErr
		}
		events = append(events, threadEvent)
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

	resp := new(messagev1.DeleteThreadResponse)
	resp.SetOk(true)
	return resp, nil
}

func (s *messageServer) JoinThread(
	ctx context.Context,
	req *messagev1.JoinThreadRequest,
) (*messagev1.JoinThreadResponse, error) {
	if req.GetThreadId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalidRequest("thread id and user id are required")
	}
	thread, err := s.svcCtx.Store.GetThread(ctx, req.GetThreadId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if _, err := s.authorizeGuildChannel(ctx, thread.ParentChannelID, req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	if thread.Archived {
		return nil, invalidRequest("thread is archived")
	}
	if _, err := s.svcCtx.Store.JoinThread(ctx, thread.ID, req.GetUserId(), time.Now().UnixMilli()); err != nil {
		return nil, mapStoreError(err)
	}
	resp := new(messagev1.JoinThreadResponse)
	resp.SetOk(true)
	return resp, nil
}

func (s *messageServer) LeaveThread(
	ctx context.Context,
	req *messagev1.LeaveThreadRequest,
) (*messagev1.LeaveThreadResponse, error) {
	if req.GetThreadId() <= 0 || req.GetUserId() <= 0 {
		return nil, invalidRequest("thread id and user id are required")
	}
	thread, err := s.svcCtx.Store.GetThread(ctx, req.GetThreadId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if _, err := s.authorizeGuildChannel(ctx, thread.ParentChannelID, req.GetUserId(), permissionViewChannel); err != nil {
		return nil, err
	}
	if _, err := s.svcCtx.Store.LeaveThread(ctx, thread.ID, req.GetUserId()); err != nil {
		return nil, mapStoreError(err)
	}
	resp := new(messagev1.LeaveThreadResponse)
	resp.SetOk(true)
	return resp, nil
}
