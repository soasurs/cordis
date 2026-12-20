package server

import (
	"context"
	"database/sql"
	"slices"
	"sort"
	"strings"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

func (s *fakeStore) LockAuthorSlowmode(_ context.Context, _, _ int64) error {
	s.slowmodeLocks++
	return nil
}

func (s *fakeStore) GetLastAuthorMessageCreatedAt(_ context.Context, channelID, authorID int64) (int64, error) {
	var latest int64
	for _, msg := range s.messages {
		if msg.ChannelID == channelID && msg.AuthorID == authorID && msg.CreatedAt > latest {
			latest = msg.CreatedAt
		}
	}
	return latest, nil
}

func (s *fakeStore) BulkDeleteMessages(_ context.Context, channelID int64, messageIDs []int64, deletedAt int64) ([]*model.Message, error) {
	wanted := make(map[int64]struct{}, len(messageIDs))
	for _, id := range messageIDs {
		wanted[id] = struct{}{}
	}
	var deleted []*model.Message
	for id, msg := range s.messages {
		if _, ok := wanted[id]; !ok || msg.ChannelID != channelID || msg.DeletedAt != 0 || msg.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
			continue
		}
		msg.DeletedAt = deletedAt
		msg.UpdatedAt = deletedAt
		msg.Revision++
		delete(s.mentions, id)
		deleted = append(deleted, cloneMessage(msg))
	}
	sort.Slice(deleted, func(i, j int) bool { return deleted[i].ID < deleted[j].ID })
	return deleted, nil
}

func (s *fakeStore) UnpinMessages(_ context.Context, channelID int64, messageIDs []int64) ([]int64, error) {
	var unpinned []int64
	for _, id := range messageIDs {
		if _, ok := s.pins[channelID][id]; ok {
			delete(s.pins[channelID], id)
			unpinned = append(unpinned, id)
		}
	}
	slices.Sort(unpinned)
	return unpinned, nil
}

func (s *fakeStore) SearchMessages(_ context.Context, params store.SearchMessagesParams) ([]*model.Message, error) {
	allowed := make(map[int64]struct{}, len(params.ChannelIDs))
	for _, id := range params.ChannelIDs {
		allowed[id] = struct{}{}
	}
	query := strings.ToLower(strings.TrimSpace(params.Query))
	var results []*model.Message
	for _, msg := range s.messages {
		if msg.DeletedAt != 0 {
			continue
		}
		if _, ok := allowed[msg.ChannelID]; !ok {
			continue
		}
		if params.AuthorID > 0 && msg.AuthorID != params.AuthorID {
			continue
		}
		if params.HasAttachments && len(msg.Attachments) == 0 {
			continue
		}
		if params.BeforeID > 0 && msg.ID >= params.BeforeID {
			continue
		}
		if !strings.Contains(strings.ToLower(msg.Content), query) {
			continue
		}
		results = append(results, cloneMessage(msg))
	}
	sort.Slice(results, func(i, j int) bool { return results[i].ID > results[j].ID })
	if params.Limit > 0 && len(results) > params.Limit {
		results = results[:params.Limit]
	}
	return results, nil
}

func cloneThread(thread *model.Thread) *model.Thread {
	if thread == nil {
		return nil
	}
	copied := *thread
	return &copied
}

func (s *fakeStore) CreateThread(_ context.Context, thread *model.Thread) (*model.Thread, error) {
	if _, exists := s.threads[thread.ID]; exists {
		return nil, store.ErrThreadAlreadyExists
	}
	copied := cloneThread(thread)
	s.threads[copied.ID] = copied
	return cloneThread(copied), nil
}

func (s *fakeStore) GetThread(_ context.Context, threadID int64) (*model.Thread, error) {
	thread := s.threads[threadID]
	if thread == nil || thread.DeletedAt != 0 {
		return nil, sql.ErrNoRows
	}
	return cloneThread(thread), nil
}

func (s *fakeStore) GetThreadForUpdate(ctx context.Context, threadID int64) (*model.Thread, error) {
	return s.GetThread(ctx, threadID)
}

func (s *fakeStore) ListThreads(_ context.Context, params store.ListThreadsParams) ([]*model.Thread, error) {
	var result []*model.Thread
	for _, thread := range s.threads {
		if thread.DeletedAt != 0 || thread.ParentChannelID != params.ParentChannelID || thread.Archived != params.Archived {
			continue
		}
		if params.BeforeLastActivityAt > 0 &&
			(thread.LastActivityAt > params.BeforeLastActivityAt ||
				(thread.LastActivityAt == params.BeforeLastActivityAt && thread.ID >= params.BeforeID)) {
			continue
		}
		result = append(result, cloneThread(thread))
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].LastActivityAt != result[j].LastActivityAt {
			return result[i].LastActivityAt > result[j].LastActivityAt
		}
		return result[i].ID > result[j].ID
	})
	if params.Limit > 0 && len(result) > params.Limit {
		result = result[:params.Limit]
	}
	return result, nil
}

func (s *fakeStore) ListThreadIDsByParentChannels(_ context.Context, parentChannelIDs []int64) ([]int64, error) {
	allowed := make(map[int64]struct{}, len(parentChannelIDs))
	for _, id := range parentChannelIDs {
		allowed[id] = struct{}{}
	}
	var ids []int64
	for _, thread := range s.threads {
		if thread.DeletedAt == 0 {
			if _, ok := allowed[thread.ParentChannelID]; ok {
				ids = append(ids, thread.ID)
			}
		}
	}
	slices.Sort(ids)
	return ids, nil
}

func (s *fakeStore) UpdateThread(_ context.Context, params store.UpdateThreadParams) (*model.Thread, error) {
	thread := s.threads[params.ThreadID]
	if thread == nil || thread.DeletedAt != 0 {
		return nil, sql.ErrNoRows
	}
	if params.Name != nil {
		thread.Name = *params.Name
	}
	if params.Archived != nil {
		thread.Archived = *params.Archived
	}
	if params.Locked != nil {
		thread.Locked = *params.Locked
	}
	if params.AutoArchiveDurationMinutes != nil {
		thread.AutoArchiveDurationMinutes = *params.AutoArchiveDurationMinutes
	}
	thread.UpdatedAt = params.UpdatedAt
	return cloneThread(thread), nil
}

func (s *fakeStore) DeleteThread(_ context.Context, threadID, deletedAt int64) (*model.Thread, error) {
	thread := s.threads[threadID]
	if thread == nil || thread.DeletedAt != 0 {
		return nil, sql.ErrNoRows
	}
	thread.DeletedAt = deletedAt
	thread.UpdatedAt = deletedAt
	return cloneThread(thread), nil
}

func (s *fakeStore) JoinThread(_ context.Context, threadID, userID, joinedAt int64) (bool, error) {
	if s.threadMembers[threadID] == nil {
		s.threadMembers[threadID] = make(map[int64]int64)
	}
	if _, exists := s.threadMembers[threadID][userID]; exists {
		return false, nil
	}
	s.threadMembers[threadID][userID] = joinedAt
	return true, nil
}

func (s *fakeStore) LeaveThread(_ context.Context, threadID, userID int64) (bool, error) {
	if _, exists := s.threadMembers[threadID][userID]; !exists {
		return false, nil
	}
	delete(s.threadMembers[threadID], userID)
	return true, nil
}

func (s *fakeStore) IsThreadMember(_ context.Context, threadID, userID int64) (bool, error) {
	_, exists := s.threadMembers[threadID][userID]
	return exists, nil
}

func (s *fakeStore) CountThreadMembers(_ context.Context, threadID int64) (int32, error) {
	return int32(len(s.threadMembers[threadID])), nil
}

func (s *fakeStore) ListThreadMemberStats(_ context.Context, threadIDs []int64, userID int64) (map[int64]store.ThreadMemberStats, error) {
	stats := make(map[int64]store.ThreadMemberStats, len(threadIDs))
	for _, threadID := range threadIDs {
		members := s.threadMembers[threadID]
		_, joined := members[userID]
		stats[threadID] = store.ThreadMemberStats{
			MemberCount: int32(len(members)),
			Joined:      joined,
		}
	}
	return stats, nil
}

func (s *fakeStore) TouchThreadActivity(_ context.Context, threadID, messageID, activityAt int64) error {
	thread := s.threads[threadID]
	if thread == nil || thread.DeletedAt != 0 {
		return nil
	}
	thread.MessageCount++
	if messageID > thread.LastMessageID {
		thread.LastMessageID = messageID
	}
	if activityAt > thread.LastActivityAt {
		thread.LastActivityAt = activityAt
	}
	if activityAt > thread.UpdatedAt {
		thread.UpdatedAt = activityAt
	}
	return nil
}

func (s *fakeStore) RefreshThreadActivity(_ context.Context, threadID int64) error {
	thread := s.threads[threadID]
	if thread == nil || thread.DeletedAt != 0 {
		return nil
	}
	var count int32
	var lastID, lastAt int64
	for _, msg := range s.messages {
		if msg.ChannelID != threadID || msg.DeletedAt != 0 {
			continue
		}
		if msg.Type != int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
			count++
		}
		if msg.ID > lastID {
			lastID = msg.ID
		}
		if msg.CreatedAt > lastAt {
			lastAt = msg.CreatedAt
		}
	}
	thread.MessageCount = count
	thread.LastMessageID = lastID
	if lastAt > 0 {
		thread.LastActivityAt = lastAt
	} else {
		thread.LastActivityAt = thread.CreatedAt
	}
	return nil
}

func (s *fakeStore) SetMessageHasThreadFlag(_ context.Context, messageID int64, hasThread bool, updatedAt int64) (*model.Message, error) {
	msg := s.messages[messageID]
	if msg == nil || msg.DeletedAt != 0 {
		return nil, sql.ErrNoRows
	}
	flag := int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD)
	if hasThread {
		msg.Flags |= flag
	} else {
		msg.Flags &^= flag
	}
	msg.UpdatedAt = updatedAt
	msg.Revision++
	return cloneMessage(msg), nil
}
