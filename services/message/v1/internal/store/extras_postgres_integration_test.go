//go:build integration

package store

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

func testMessageReactions(t *testing.T, s Store) {
	ctx := t.Context()
	_, err := s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 8101, ChannelID: 8201, AuthorID: 8301, Content: "react target", Type: 1,
	})
	require.NoError(t, err)

	added, err := s.AddMessageReaction(ctx, 8101, 8201, "👍", 8301, 1000)
	require.NoError(t, err)
	require.True(t, added)
	// Idempotent conflict
	added, err = s.AddMessageReaction(ctx, 8101, 8201, "👍", 8301, 1001)
	require.NoError(t, err)
	require.False(t, added)
	added, err = s.AddMessageReaction(ctx, 8101, 8201, "👍", 8302, 2000)
	require.NoError(t, err)
	require.True(t, added)
	added, err = s.AddMessageReaction(ctx, 8101, 8201, "🔥", 8302, 3000)
	require.NoError(t, err)
	require.True(t, added)

	emojiCount, err := s.CountMessageReactionEmojis(ctx, 8101)
	require.NoError(t, err)
	require.Equal(t, 2, emojiCount)

	hasEmoji, err := s.HasMessageReactionEmoji(ctx, 8101, "👍")
	require.NoError(t, err)
	require.True(t, hasEmoji)
	hasEmoji, err = s.HasMessageReactionEmoji(ctx, 8101, "🎉")
	require.NoError(t, err)
	require.False(t, hasEmoji)

	userCount, err := s.CountMessageReactionUsers(ctx, 8101, "👍")
	require.NoError(t, err)
	require.Equal(t, int32(2), userCount)

	me, err := s.HasUserMessageReaction(ctx, 8101, "👍", 8301)
	require.NoError(t, err)
	require.True(t, me)
	me, err = s.HasUserMessageReaction(ctx, 8101, "🔥", 8301)
	require.NoError(t, err)
	require.False(t, me)

	agg, err := s.ListMessagesReactions(ctx, []int64{8101}, 8301)
	require.NoError(t, err)
	require.Len(t, agg[8101], 2)
	require.Equal(t, model.MessageReaction{Emoji: "👍", Count: 2, Me: true}, agg[8101][0])
	require.Equal(t, model.MessageReaction{Emoji: "🔥", Count: 1, Me: false}, agg[8101][1])

	page1, err := s.ListReactionUsers(ctx, ListReactionUsersParams{MessageID: 8101, Emoji: "👍", Limit: 1})
	require.NoError(t, err)
	require.Len(t, page1, 1)
	require.Equal(t, int64(8301), page1[0].UserID)

	page2, err := s.ListReactionUsers(ctx, ListReactionUsersParams{
		MessageID: 8101, Emoji: "👍", AfterCreatedAt: page1[0].CreatedAt, AfterUserID: page1[0].UserID, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, page2, 1)
	require.Equal(t, int64(8302), page2[0].UserID)

	removed, err := s.RemoveMessageReaction(ctx, 8101, "👍", 8301)
	require.NoError(t, err)
	require.True(t, removed)
	removed, err = s.RemoveMessageReaction(ctx, 8101, "👍", 8301)
	require.NoError(t, err)
	require.False(t, removed)
}

func testPinnedMessages(t *testing.T, s Store) {
	ctx := t.Context()
	for _, id := range []int64{8401, 8402} {
		_, err := s.CreateMessage(ctx, CreateMessageParams{
			MessageID: id, ChannelID: 8501, AuthorID: 8301, Content: "pin", Type: 1,
		})
		require.NoError(t, err)
	}

	require.NoError(t, s.Transact(ctx, func(tx Store) error {
		return tx.LockChannelPins(ctx, 8501)
	}))

	inserted, err := s.PinMessage(ctx, 8501, 8401, 8301, 1000)
	require.NoError(t, err)
	require.True(t, inserted)
	inserted, err = s.PinMessage(ctx, 8501, 8401, 8301, 2000)
	require.NoError(t, err)
	require.False(t, inserted)

	pinnedAt, exists, err := s.GetPinnedMessage(ctx, 8501, 8401)
	require.NoError(t, err)
	require.True(t, exists)
	require.Equal(t, int64(1000), pinnedAt)

	inserted, err = s.PinMessage(ctx, 8501, 8402, 8302, 2000)
	require.NoError(t, err)
	require.True(t, inserted)

	ids, err := s.ListPinnedMessageIDs(ctx, []int64{8401, 8402, 8499})
	require.NoError(t, err)
	require.True(t, ids[8401])
	require.True(t, ids[8402])
	require.False(t, ids[8499])

	count, err := s.CountPinnedMessages(ctx, 8501)
	require.NoError(t, err)
	require.Equal(t, 2, count)

	// Ordered pinned_at DESC, message_id DESC.
	pins, err := s.ListPinnedMessages(ctx, 8501)
	require.NoError(t, err)
	require.Len(t, pins, 2)
	require.Equal(t, int64(8402), pins[0].Message.ID)
	require.Equal(t, int64(8401), pins[1].Message.ID)

	// Soft-deleting a pinned message excludes it from count and list.
	_, err = s.DeleteMessage(ctx, 8402, 8301, false)
	require.NoError(t, err)
	count, err = s.CountPinnedMessages(ctx, 8501)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	pins, err = s.ListPinnedMessages(ctx, 8501)
	require.NoError(t, err)
	require.Len(t, pins, 1)
	require.Equal(t, int64(8401), pins[0].Message.ID)

	unpinned, err := s.UnpinMessage(ctx, 8501, 8401)
	require.NoError(t, err)
	require.True(t, unpinned)
	unpinned, err = s.UnpinMessage(ctx, 8501, 8401)
	require.NoError(t, err)
	require.False(t, unpinned)
}

func testNotificationSettings(t *testing.T, s Store) {
	ctx := t.Context()
	_, err := s.GetNotificationSetting(ctx, 8601, 1, 9001)
	require.ErrorIs(t, err, sql.ErrNoRows)

	first, err := s.UpsertNotificationSetting(ctx, &model.NotificationSetting{
		UserID: 8601, ScopeType: 1, TargetID: 9001, NotificationLevel: 2, Muted: true, MutedUntil: 5000, SuppressEveryone: true, UpdatedAt: 1000,
	})
	require.NoError(t, err)
	require.True(t, first.Muted)
	require.Equal(t, int64(5000), first.MutedUntil)

	// Channel scope setting
	_, err = s.UpsertNotificationSetting(ctx, &model.NotificationSetting{
		UserID: 8601, ScopeType: 2, TargetID: 7001, NotificationLevel: 1, Muted: false, UpdatedAt: 1001,
	})
	require.NoError(t, err)

	// Update guild setting in place inside a transaction (exercises FOR UPDATE).
	var updated *model.NotificationSetting
	require.NoError(t, s.Transact(ctx, func(tx Store) error {
		cur, err := tx.GetNotificationSetting(ctx, 8601, 1, 9001)
		if err != nil {
			return err
		}
		cur.SuppressRoles = true
		cur.UpdatedAt = 2000
		updated, err = tx.UpsertNotificationSetting(ctx, cur)
		return err
	}))
	require.True(t, updated.SuppressEveryone)
	require.True(t, updated.SuppressRoles)
	require.Equal(t, int64(2000), updated.UpdatedAt)

	list, err := s.ListUserNotificationSettings(ctx, 8601)
	require.NoError(t, err)
	require.Len(t, list, 2)
	require.Equal(t, int16(1), list[0].ScopeType)
	require.Equal(t, int16(2), list[1].ScopeType)
}
