package server

import (
	"context"
	"database/sql"
	"sort"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

type fakePin struct {
	pinnedByUserID int64
	pinnedAt       int64
}

type fakeNotificationKey struct {
	userID    int64
	scopeType int16
	targetID  int64
}

func (s *fakeStore) GetMessageForUpdate(ctx context.Context, messageID int64) (*model.Message, error) {
	return s.GetMessage(ctx, messageID)
}

func (s *fakeStore) AddMessageReaction(_ context.Context, messageID, _ int64, emoji string, userID, createdAt int64) (bool, error) {
	if s.reactions[messageID] == nil {
		s.reactions[messageID] = make(map[string]map[int64]int64)
	}
	if s.reactions[messageID][emoji] == nil {
		s.reactions[messageID][emoji] = make(map[int64]int64)
	}
	if _, exists := s.reactions[messageID][emoji][userID]; exists {
		return false, nil
	}
	s.reactions[messageID][emoji][userID] = createdAt
	return true, nil
}

func (s *fakeStore) RemoveMessageReaction(_ context.Context, messageID int64, emoji string, userID int64) (bool, error) {
	byEmoji := s.reactions[messageID]
	if byEmoji == nil {
		return false, nil
	}
	users := byEmoji[emoji]
	if users == nil {
		return false, nil
	}
	if _, ok := users[userID]; !ok {
		return false, nil
	}
	delete(users, userID)
	if len(users) == 0 {
		delete(byEmoji, emoji)
	}
	return true, nil
}

func (s *fakeStore) CountMessageReactionEmojis(_ context.Context, messageID int64) (int, error) {
	return len(s.reactions[messageID]), nil
}

func (s *fakeStore) HasMessageReactionEmoji(_ context.Context, messageID int64, emoji string) (bool, error) {
	return len(s.reactions[messageID][emoji]) > 0, nil
}

func (s *fakeStore) CountMessageReactionUsers(_ context.Context, messageID int64, emoji string) (int32, error) {
	return int32(len(s.reactions[messageID][emoji])), nil
}

func (s *fakeStore) HasUserMessageReaction(_ context.Context, messageID int64, emoji string, userID int64) (bool, error) {
	_, ok := s.reactions[messageID][emoji][userID]
	return ok, nil
}

func (s *fakeStore) ListMessagesReactions(_ context.Context, messageIDs []int64, viewerUserID int64) (map[int64][]model.MessageReaction, error) {
	result := make(map[int64][]model.MessageReaction, len(messageIDs))
	for _, msgID := range messageIDs {
		byEmoji := s.reactions[msgID]
		if len(byEmoji) == 0 {
			continue
		}
		type item struct {
			emoji string
			first int64
			count int32
			me    bool
		}
		items := make([]item, 0, len(byEmoji))
		for emoji, users := range byEmoji {
			var first int64
			me := false
			for uid, at := range users {
				if first == 0 || at < first {
					first = at
				}
				if uid == viewerUserID {
					me = true
				}
			}
			items = append(items, item{emoji: emoji, first: first, count: int32(len(users)), me: me})
		}
		sort.Slice(items, func(i, j int) bool {
			if items[i].first != items[j].first {
				return items[i].first < items[j].first
			}
			return items[i].emoji < items[j].emoji
		})
		for _, it := range items {
			result[msgID] = append(result[msgID], model.MessageReaction{Emoji: it.emoji, Count: it.count, Me: it.me})
		}
	}
	return result, nil
}

func (s *fakeStore) ListReactionUsers(_ context.Context, params store.ListReactionUsersParams) ([]model.ReactionUser, error) {
	users := s.reactions[params.MessageID][params.Emoji]
	rows := make([]model.ReactionUser, 0, len(users))
	for uid, at := range users {
		if params.AfterCreatedAt != 0 && (at < params.AfterCreatedAt || (at == params.AfterCreatedAt && uid <= params.AfterUserID)) {
			continue
		}
		rows = append(rows, model.ReactionUser{UserID: uid, CreatedAt: at})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].CreatedAt != rows[j].CreatedAt {
			return rows[i].CreatedAt < rows[j].CreatedAt
		}
		return rows[i].UserID < rows[j].UserID
	})
	if len(rows) > params.Limit {
		rows = rows[:params.Limit]
	}
	return rows, nil
}

func (s *fakeStore) LockChannelPins(context.Context, int64) error { return nil }

func (s *fakeStore) GetPinnedMessage(_ context.Context, channelID, messageID int64) (int64, bool, error) {
	pin, ok := s.pins[channelID][messageID]
	if !ok {
		return 0, false, nil
	}
	return pin.pinnedAt, true, nil
}

func (s *fakeStore) CountPinnedMessages(_ context.Context, channelID int64) (int, error) {
	count := 0
	for msgID := range s.pins[channelID] {
		if m := s.messages[msgID]; m != nil && m.DeletedAt == 0 {
			count++
		}
	}
	return count, nil
}

func (s *fakeStore) PinMessage(_ context.Context, channelID, messageID, pinnedByUserID, pinnedAt int64) (bool, error) {
	if s.pins[channelID] == nil {
		s.pins[channelID] = make(map[int64]fakePin)
	}
	if _, exists := s.pins[channelID][messageID]; exists {
		return false, nil
	}
	s.pins[channelID][messageID] = fakePin{pinnedByUserID: pinnedByUserID, pinnedAt: pinnedAt}
	return true, nil
}

func (s *fakeStore) UnpinMessage(_ context.Context, channelID, messageID int64) (bool, error) {
	if _, ok := s.pins[channelID][messageID]; !ok {
		return false, nil
	}
	delete(s.pins[channelID], messageID)
	return true, nil
}

func (s *fakeStore) ListPinnedMessageIDs(_ context.Context, messageIDs []int64) (map[int64]bool, error) {
	result := make(map[int64]bool)
	wanted := make(map[int64]struct{}, len(messageIDs))
	for _, id := range messageIDs {
		wanted[id] = struct{}{}
	}
	for _, byMsg := range s.pins {
		for msgID := range byMsg {
			if _, ok := wanted[msgID]; ok {
				result[msgID] = true
			}
		}
	}
	return result, nil
}

func (s *fakeStore) ListPinnedMessages(_ context.Context, channelID int64) ([]*model.PinnedMessage, error) {
	var items []*model.PinnedMessage
	for msgID, pin := range s.pins[channelID] {
		msg := s.messages[msgID]
		if msg == nil || msg.DeletedAt != 0 {
			continue
		}
		cloned := cloneMessage(msg)
		cloned.Pinned = true
		items = append(items, &model.PinnedMessage{
			Message:        cloned,
			PinnedByUserID: pin.pinnedByUserID,
			PinnedAt:       pin.pinnedAt,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].PinnedAt != items[j].PinnedAt {
			return items[i].PinnedAt > items[j].PinnedAt
		}
		return items[i].Message.ID > items[j].Message.ID
	})
	return items, nil
}

func (s *fakeStore) GetNotificationSetting(_ context.Context, userID int64, scopeType int16, targetID int64) (*model.NotificationSetting, error) {
	setting, ok := s.notificationSettings[fakeNotificationKey{userID: userID, scopeType: scopeType, targetID: targetID}]
	if !ok {
		return nil, sql.ErrNoRows
	}
	copied := *setting
	return &copied, nil
}

func (s *fakeStore) ListUserNotificationSettings(_ context.Context, userID int64) ([]*model.NotificationSetting, error) {
	var out []*model.NotificationSetting
	for k, setting := range s.notificationSettings {
		if k.userID == userID {
			copied := *setting
			out = append(out, &copied)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ScopeType != out[j].ScopeType {
			return out[i].ScopeType < out[j].ScopeType
		}
		return out[i].TargetID < out[j].TargetID
	})
	return out, nil
}

func (s *fakeStore) UpsertNotificationSetting(_ context.Context, setting *model.NotificationSetting) (*model.NotificationSetting, error) {
	copied := *setting
	s.notificationSettings[fakeNotificationKey{userID: setting.UserID, scopeType: setting.ScopeType, targetID: setting.TargetID}] = &copied
	ret := copied
	return &ret, nil
}

func (s *fakeStore) ListUsersNotificationSettings(_ context.Context, userIDs []int64, guildID, channelID, parentChannelID int64) ([]*model.NotificationSetting, error) {
	allowed := make(map[int64]struct{}, len(userIDs))
	for _, userID := range userIDs {
		allowed[userID] = struct{}{}
	}
	var out []*model.NotificationSetting
	for key, setting := range s.notificationSettings {
		if _, ok := allowed[key.userID]; !ok {
			continue
		}
		if (guildID > 0 && key.scopeType == 1 && key.targetID == guildID) ||
			(key.scopeType == 2 && (key.targetID == channelID || (parentChannelID > 0 && key.targetID == parentChannelID))) {
			copied := *setting
			out = append(out, &copied)
		}
	}
	return out, nil
}

func (s *fakeStore) UpsertPushToken(_ context.Context, token *model.PushToken) (*model.PushToken, error) {
	key := fakePushKey{userID: token.UserID, deviceID: token.DeviceID}
	if existing, ok := s.pushTokens[key]; ok {
		copied := *token
		copied.ID = existing.ID
		copied.CreatedAt = existing.CreatedAt
		s.pushTokens[key] = &copied
		ret := copied
		return &ret, nil
	}
	copied := *token
	s.pushTokens[key] = &copied
	ret := copied
	return &ret, nil
}

func (s *fakeStore) GetPushToken(_ context.Context, userID int64, deviceID string) (*model.PushToken, error) {
	existing, ok := s.pushTokens[fakePushKey{userID: userID, deviceID: deviceID}]
	if !ok {
		return nil, sql.ErrNoRows
	}
	copied := *existing
	return &copied, nil
}

func (s *fakeStore) DeletePushToken(_ context.Context, userID int64, deviceID string) (bool, error) {
	key := fakePushKey{userID: userID, deviceID: deviceID}
	if _, ok := s.pushTokens[key]; !ok {
		return false, nil
	}
	delete(s.pushTokens, key)
	return true, nil
}

func (s *fakeStore) DeletePushTokenByID(_ context.Context, id int64) (bool, error) {
	for key, token := range s.pushTokens {
		if token.ID == id {
			delete(s.pushTokens, key)
			return true, nil
		}
	}
	return false, nil
}

func (s *fakeStore) ListUserPushTokens(_ context.Context, userID int64) ([]*model.PushToken, error) {
	var out []*model.PushToken
	for key, token := range s.pushTokens {
		if key.userID == userID {
			copied := *token
			out = append(out, &copied)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedAt != out[j].UpdatedAt {
			return out[i].UpdatedAt > out[j].UpdatedAt
		}
		return out[i].ID > out[j].ID
	})
	return out, nil
}

func (s *fakeStore) ListUsersPushTokens(_ context.Context, userIDs []int64) ([]*model.PushToken, error) {
	allowed := make(map[int64]struct{}, len(userIDs))
	for _, userID := range userIDs {
		allowed[userID] = struct{}{}
	}
	var out []*model.PushToken
	for key, token := range s.pushTokens {
		if _, ok := allowed[key.userID]; ok {
			copied := *token
			out = append(out, &copied)
		}
	}
	return out, nil
}

func (s *fakeStore) CountUserPushTokens(_ context.Context, userID int64) (int, error) {
	count := 0
	for key := range s.pushTokens {
		if key.userID == userID {
			count++
		}
	}
	return count, nil
}
