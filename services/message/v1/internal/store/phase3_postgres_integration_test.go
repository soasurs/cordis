//go:build integration

package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

func testMessagePhase3(t *testing.T, s Store) {
	ctx := t.Context()
	now := time.Now().UnixMilli()
	const (
		guildID   = int64(81000)
		channelID = int64(82000)
		authorID  = int64(83000)
		otherID   = int64(83001)
	)

	// Create messages including mention_channel_ids and attachments.
	m1, err := s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 90001, ChannelID: channelID, AuthorID: authorID,
		Content: "欢迎来到 cordis 中文检索测试", Type: 1,
	})
	require.NoError(t, err)
	require.NoError(t, s.ReplaceMessageMentions(ctx, m1.ID, model.MessageMentions{
		UserIDs: []int64{otherID}, ChannelIDs: []int64{channelID, channelID + 1}, Everyone: false,
	}))
	storedMentions, err := s.ListMessageMentions(ctx, m1.ID)
	require.NoError(t, err)
	require.Equal(t, []int64{channelID, channelID + 1}, storedMentions.ChannelIDs)

	m2, err := s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 90002, ChannelID: channelID, AuthorID: otherID,
		Content: "cordis attachment report", Type: 1,
		Attachments: []model.Attachment{{AssetID: 55, Filename: "a.png", Size: 10, ContentType: "image/png"}},
	})
	require.NoError(t, err)

	m3, err := s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 90003, ChannelID: channelID, AuthorID: authorID,
		Content: "to be bulk deleted", Type: 1,
	})
	require.NoError(t, err)
	_, err = s.PinMessage(ctx, channelID, m3.ID, authorID, now)
	require.NoError(t, err)

	// SearchMessages: FTS + pg_trgm CJK substring + author + has_attachments + before_id.
	cjk, err := s.SearchMessages(ctx, SearchMessagesParams{
		ChannelIDs: []int64{channelID}, Query: "中文检索", Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, cjk, 1)
	require.Equal(t, m1.ID, cjk[0].ID)

	withAtt, err := s.SearchMessages(ctx, SearchMessagesParams{
		ChannelIDs: []int64{channelID}, Query: "cordis", HasAttachments: true, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, withAtt, 1)
	require.Equal(t, m2.ID, withAtt[0].ID)

	byAuthor, err := s.SearchMessages(ctx, SearchMessagesParams{
		ChannelIDs: []int64{channelID}, Query: "cordis", AuthorID: authorID, Limit: 10,
	})
	require.NoError(t, err)
	require.Len(t, byAuthor, 1)
	require.Equal(t, m1.ID, byAuthor[0].ID)

	// Slowmode lock + GetLastAuthorMessageCreatedAt sees even deleted messages.
	require.NoError(t, s.LockAuthorSlowmode(ctx, channelID, authorID))
	lastBeforeDelete, err := s.GetLastAuthorMessageCreatedAt(ctx, channelID, authorID)
	require.NoError(t, err)
	require.GreaterOrEqual(t, lastBeforeDelete, m3.CreatedAt)

	// Bulk delete m3 + m2, verifying unpinning returns m3 and slowmode still sees m3.
	deleted, err := s.BulkDeleteMessages(ctx, channelID, []int64{m2.ID, m3.ID}, now+10)
	require.NoError(t, err)
	require.Len(t, deleted, 2)
	unpinned, err := s.UnpinMessages(ctx, channelID, []int64{m2.ID, m3.ID})
	require.NoError(t, err)
	require.Equal(t, []int64{m3.ID}, unpinned)

	lastAfterDelete, err := s.GetLastAuthorMessageCreatedAt(ctx, channelID, authorID)
	require.NoError(t, err)
	require.Equal(t, lastBeforeDelete, lastAfterDelete)

	// Threads lifecycle.
	flagged, err := s.SetMessageHasThreadFlag(ctx, m1.ID, true, now+20)
	require.NoError(t, err)
	require.NotZero(t, flagged.Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD))

	thread, err := s.CreateThread(ctx, &model.Thread{
		ID: m1.ID, GuildID: guildID, ParentChannelID: channelID,
		StarterMessageID: m1.ID, CreatorUserID: authorID, Name: "int-thread",
		AutoArchiveDurationMinutes: 1440, LastActivityAt: now + 20, CreatedAt: now + 20, UpdatedAt: now + 20,
	})
	require.NoError(t, err)

	joined, err := s.JoinThread(ctx, thread.ID, authorID, now+21)
	require.NoError(t, err)
	require.True(t, joined)
	count, err := s.CountThreadMembers(ctx, thread.ID)
	require.NoError(t, err)
	require.Equal(t, int32(1), count)

	stats, err := s.ListThreadMemberStats(ctx, []int64{thread.ID, thread.ID + 999}, authorID)
	require.NoError(t, err)
	require.Equal(t, ThreadMemberStats{MemberCount: 1, Joined: true}, stats[thread.ID])
	_, hasMissing := stats[thread.ID+999]
	require.False(t, hasMissing)

	// Starter message excluded from message_count on refresh and protected from bulk delete.
	_, err = s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 91001, ChannelID: thread.ID, AuthorID: authorID,
		Content: "starter", Type: int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER),
	})
	require.NoError(t, err)
	_, err = s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 91002, ChannelID: thread.ID, AuthorID: otherID,
		Content: "reply 1", Type: 1,
	})
	require.NoError(t, err)
	bulkThreadDeleted, err := s.BulkDeleteMessages(ctx, thread.ID, []int64{91001, 91002}, now+25)
	require.NoError(t, err)
	require.Len(t, bulkThreadDeleted, 1)
	require.Equal(t, int64(91002), bulkThreadDeleted[0].ID)
	// Recreate reply 1 to verify activity refresh.
	_, err = s.CreateMessage(ctx, CreateMessageParams{
		MessageID: 91003, ChannelID: thread.ID, AuthorID: otherID,
		Content: "reply 2", Type: 1,
	})
	require.NoError(t, err)
	require.NoError(t, s.TouchThreadActivity(ctx, thread.ID, 91003, now+30))
	require.NoError(t, s.RefreshThreadActivity(ctx, thread.ID))
	reloaded, err := s.GetThread(ctx, thread.ID)
	require.NoError(t, err)
	require.Equal(t, int32(1), reloaded.MessageCount)
	require.Equal(t, int64(91003), reloaded.LastMessageID)

	threadIDs, err := s.ListThreadIDsByParentChannels(ctx, []int64{channelID})
	require.NoError(t, err)
	require.Equal(t, []int64{thread.ID}, threadIDs)

	newName := "renamed-thread"
	updated, err := s.UpdateThread(ctx, UpdateThreadParams{
		ThreadID: thread.ID, Name: &newName, UpdatedAt: now + 40,
	})
	require.NoError(t, err)
	require.Equal(t, "renamed-thread", updated.Name)
	require.Equal(t, int32(1440), updated.AutoArchiveDurationMinutes)

	listed, err := s.ListThreads(ctx, ListThreadsParams{ParentChannelID: channelID, Archived: false, Limit: 10})
	require.NoError(t, err)
	require.Len(t, listed, 1)

	left, err := s.LeaveThread(ctx, thread.ID, authorID)
	require.NoError(t, err)
	require.True(t, left)

	_, err = s.DeleteThread(ctx, thread.ID, now+50)
	require.NoError(t, err)
	unflagged, err := s.SetMessageHasThreadFlag(ctx, m1.ID, false, now+50)
	require.NoError(t, err)
	require.Zero(t, unflagged.Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD))

	_, err = s.CreateThread(ctx, &model.Thread{
		ID: m1.ID, GuildID: guildID, ParentChannelID: channelID,
		StarterMessageID: m1.ID, CreatorUserID: authorID, Name: "dup-thread",
		AutoArchiveDurationMinutes: 1440, LastActivityAt: now + 60, CreatedAt: now + 60, UpdatedAt: now + 60,
	})
	require.ErrorIs(t, err, ErrThreadAlreadyExists)
}
