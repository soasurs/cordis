package server

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/pkg/rpcerror"
	"github.com/soasurs/cordis/services/message/v1/config"
)

func TestAllowedMentionsHereChannelsAndMentionableRoles(t *testing.T) {
	mentionableRole := guildRole(41)
	mentionableRole.SetMentionable(true)
	privateRole := guildRole(42)
	privateRole.SetMentionable(false)

	ch := new(guildv1.GuildChannel)
	ch.SetId(77)
	ch.SetGuildId(9001)
	ch.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT)

	guildClient := &fakeGuildClient{
		permissions: permissionViewChannel | permissionSendMessages,
		roles:       []*guildv1.GuildRole{mentionableRole, privateRole},
		channels:    []*guildv1.GuildChannel{ch},
	}
	fakeStore := newFakeStore()
	srv := newExtrasTestServer(t, fakeStore, guildClient, newFakeUserClient(), new(fakePublisher), config.Config{})

	// @here requires MENTION_EVERYONE unless suppressed via allowed_mentions.
	hereReq := createMentionRequest("hi @here")
	_, err := srv.CreateMessage(t.Context(), hereReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	suppress := new(messagev1.AllowedMentions)
	hereReq.SetAllowedMentions(suppress)
	hereResp, err := srv.CreateMessage(t.Context(), hereReq)
	require.NoError(t, err)
	require.False(t, hereResp.GetMessage().GetMentionEveryone())

	// Mentionable role allowed without MENTION_EVERYONE; non-mentionable rejected.
	okRoleReq := createMentionRequest("ping <@&41> <#77> <#999>")
	okRoleResp, err := srv.CreateMessage(t.Context(), okRoleReq)
	require.NoError(t, err)
	require.Equal(t, []int64{41}, okRoleResp.GetMessage().GetMentionRoleIds())
	require.Equal(t, []int64{77}, okRoleResp.GetMessage().GetMentionChannelIds())

	badRoleReq := createMentionRequest("ping <@&42>")
	_, err = srv.CreateMessage(t.Context(), badRoleReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Mutual exclusion: parse:USERS + users rejected.
	invalidAllowed := new(messagev1.AllowedMentions)
	invalidAllowed.SetParse([]messagev1.MentionParseType{messagev1.MentionParseType_MENTION_PARSE_TYPE_USERS})
	invalidAllowed.SetUsers([]int64{30})
	badReq := createMentionRequest("hi <@30>")
	badReq.SetAllowedMentions(invalidAllowed)
	_, err = srv.CreateMessage(t.Context(), badReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Explicit user allowlist keeps only listed users.
	allowUsers := new(messagev1.AllowedMentions)
	allowUsers.SetUsers([]int64{31})
	explicitReq := createMentionRequest("hi <@30> <@31>")
	explicitReq.SetAllowedMentions(allowUsers)
	explicitResp, err := srv.CreateMessage(t.Context(), explicitReq)
	require.NoError(t, err)
	require.Equal(t, []int64{31}, explicitResp.GetMessage().GetMentionUserIds())

	// Default role (@everyone role ID) is ignored in role mention resolution.
	defaultRole := guildRole(9001)
	defaultRole.SetIsDefault(true)
	guildClient.roles = append(guildClient.roles, defaultRole)
	defaultRoleReq := createMentionRequest("ping <@&9001>")
	defaultRoleResp, err := srv.CreateMessage(t.Context(), defaultRoleReq)
	require.NoError(t, err)
	require.Empty(t, defaultRoleResp.GetMessage().GetMentionRoleIds())

	// UpdateMessage rejects allowed_mentions without content.
	badUpdate := new(messagev1.UpdateMessageRequest)
	badUpdate.SetMessageId(explicitResp.GetMessage().GetId())
	badUpdate.SetActorUserId(20)
	badUpdate.SetFlags(0)
	badUpdate.SetAllowedMentions(allowUsers)
	_, err = srv.UpdateMessage(t.Context(), badUpdate)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestCreateMessageSlowmodeAndModeratorBypass(t *testing.T) {
	guildClient := &fakeGuildClient{
		permissions:      permissionViewChannel | permissionSendMessages,
		rateLimitPerUser: 60,
	}
	fakeStore := newFakeStore()
	srv := newExtrasTestServer(t, fakeStore, guildClient, newFakeUserClient(), new(fakePublisher), config.Config{})

	first := createMentionRequest("first")
	_, err := srv.CreateMessage(t.Context(), first)
	require.NoError(t, err)

	second := createMentionRequest("second")
	_, err = srv.CreateMessage(t.Context(), second)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.True(t, rpcerror.Is(err, rpcerror.MessageDomain, rpcerror.MessageSlowmodeActive))

	// Idempotent retry of a new message still enforces lock inside TX.
	third := createMentionRequest("third")
	third.SetIdempotencyKey("slow-key-1")
	_, err = srv.CreateMessage(t.Context(), third)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Greater(t, fakeStore.slowmodeLocks, 0)

	// Moderator with MANAGE_MESSAGES bypasses slowmode.
	guildClient.permissions = permissionViewChannel | permissionSendMessages | permissionManageMessages
	_, err = srv.CreateMessage(t.Context(), createMentionRequest("mod message"))
	require.NoError(t, err)
}

func TestBulkDeleteMessagesUnpinsAndEmitsEvent(t *testing.T) {
	guildClient := &fakeGuildClient{
		allowManageMessages: true,
		permissions:         permissionViewChannel | permissionSendMessages | permissionManageMessages,
	}
	fakeStore := newFakeStore()
	srv := newExtrasTestServer(t, fakeStore, guildClient, newFakeUserClient(), new(fakePublisher), config.Config{})

	m1, err := srv.CreateMessage(t.Context(), createMentionRequest("m1"))
	require.NoError(t, err)
	m2, err := srv.CreateMessage(t.Context(), createMentionRequest("m2"))
	require.NoError(t, err)

	pinReq := new(messagev1.PinMessageRequest)
	pinReq.SetChannelId(10)
	pinReq.SetMessageId(m1.GetMessage().GetId())
	pinReq.SetActorUserId(20)
	_, err = srv.PinMessage(t.Context(), pinReq)
	require.NoError(t, err)

	// Reject < 2 IDs.
	bad := new(messagev1.BulkDeleteMessagesRequest)
	bad.SetChannelId(10)
	bad.SetActorUserId(20)
	bad.SetMessageIds([]int64{m1.GetMessage().GetId()})
	_, err = srv.BulkDeleteMessages(t.Context(), bad)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	req := new(messagev1.BulkDeleteMessagesRequest)
	req.SetChannelId(10)
	req.SetActorUserId(20)
	req.SetMessageIds([]int64{m1.GetMessage().GetId(), m2.GetMessage().GetId()})
	resp, err := srv.BulkDeleteMessages(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, resp.GetDeletedMessageIds(), 2)

	var seenBulk, seenUnpin bool
	for _, rec := range fakeStore.messageOutbox {
		var env eventEnvelope[json.RawMessage]
		require.NoError(t, json.Unmarshal(rec.Payload, &env))
		if env.Type == EventTypeMessageDeletedBulk {
			seenBulk = true
		}
		if env.Type == EventTypeMessageUnpinned {
			seenUnpin = true
		}
	}
	require.True(t, seenBulk)
	require.True(t, seenUnpin)
}

func TestSearchMessagesFiltersAndCursorBinding(t *testing.T) {
	ch1 := new(guildv1.GuildChannel)
	ch1.SetId(10)
	ch1.SetGuildId(9001)
	ch1.SetType(guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT)

	guildClient := &fakeGuildClient{
		permissions: permissionViewChannel | permissionSendMessages,
		channels:    []*guildv1.GuildChannel{ch1},
	}
	fakeStore := newFakeStore()
	srv := newExtrasTestServer(t, fakeStore, guildClient, newFakeUserClient(), new(fakePublisher), config.Config{})

	_, err := srv.CreateMessage(t.Context(), createMentionRequest("hello cordis world"))
	require.NoError(t, err)
	_, err = srv.CreateMessage(t.Context(), createMentionRequest("another cordis note"))
	require.NoError(t, err)

	req := new(messagev1.SearchMessagesRequest)
	req.SetUserId(20)
	req.SetGuildId(9001)
	req.SetQuery("cordis")
	req.SetLimit(1)
	page1, err := srv.SearchMessages(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, page1.GetMessages(), 1)
	require.Len(t, page1.GetAuthors(), 1)
	require.True(t, page1.HasNextCursor())

	// Reusing cursor with different query fails.
	bad := new(messagev1.SearchMessagesRequest)
	bad.SetUserId(20)
	bad.SetGuildId(9001)
	bad.SetQuery("other")
	bad.SetCursor(page1.GetNextCursor())
	_, err = srv.SearchMessages(t.Context(), bad)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	req.SetCursor(page1.GetNextCursor())
	page2, err := srv.SearchMessages(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, page2.GetMessages(), 1)
	require.False(t, page2.HasNextCursor())
}

func TestThreadLifecycleAndPermissions(t *testing.T) {
	guildClient := &fakeGuildClient{
		permissions: permissionViewChannel | permissionSendMessages | permissionManageThreads,
	}
	fakeStore := newFakeStore()
	srv := newExtrasTestServer(t, fakeStore, guildClient, newFakeUserClient(), new(fakePublisher), config.Config{})

	starter, err := srv.CreateMessage(t.Context(), createMentionRequest("starter message"))
	require.NoError(t, err)
	starterID := starter.GetMessage().GetId()

	// Create thread attached to starter message.
	createReq := new(messagev1.CreateThreadRequest)
	createReq.SetParentChannelId(10)
	createReq.SetActorUserId(20)
	createReq.SetStarterMessageId(starterID)
	createReq.SetName("discussion")
	createResp, err := srv.CreateThread(t.Context(), createReq)
	require.NoError(t, err)
	thread := createResp.GetThread()
	require.Equal(t, starterID, thread.GetId())
	require.True(t, thread.GetJoined())
	require.Equal(t, int32(1), thread.GetMemberCount())

	// Starter message now carries MESSAGE_FLAG_HAS_THREAD.
	require.NotZero(t, fakeStore.messages[starterID].Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD))

	// Updating starter flags preserves HAS_THREAD.
	updMsg := new(messagev1.UpdateMessageRequest)
	updMsg.SetMessageId(starterID)
	updMsg.SetActorUserId(20)
	updMsg.SetFlags(int32(messagev1.MessageFlag_MESSAGE_FLAG_SUPPRESS_NOTIFICATIONS))
	updMsgResp, err := srv.UpdateMessage(t.Context(), updMsg)
	require.NoError(t, err)
	require.NotZero(t, updMsgResp.GetMessage().GetFlags()&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD))

	// Sending message inside thread increments message_count and sets parent_channel_id in event.
	replyReq := new(messagev1.CreateMessageRequest)
	replyReq.SetChannelId(thread.GetId())
	replyReq.SetAuthorId(21)
	replyReq.SetContent("thread reply")
	_, err = srv.CreateMessage(t.Context(), replyReq)
	require.NoError(t, err)
	require.Equal(t, int32(1), fakeStore.threads[thread.GetId()].MessageCount)

	// Cannot edit or delete MESSAGE_TYPE_THREAD_STARTER, and bulk delete skips it.
	var starterMsgID int64
	var starterMsgRef, starterChRef int64
	for id, msg := range fakeStore.messages {
		if msg.ChannelID == thread.GetId() && msg.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
			starterMsgID = id
			starterMsgRef = msg.ReferencedMessageID
			starterChRef = msg.ReferencedChannelID
		}
	}
	require.NotZero(t, starterMsgID)
	require.Equal(t, starterID, starterMsgRef)
	require.Equal(t, int64(10), starterChRef)
	editStarter := new(messagev1.UpdateMessageRequest)
	editStarter.SetMessageId(starterMsgID)
	editStarter.SetActorUserId(20)
	editStarter.SetContent("nope")
	_, err = srv.UpdateMessage(t.Context(), editStarter)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	delStarterMsg := new(messagev1.DeleteMessageRequest)
	delStarterMsg.SetMessageId(starterMsgID)
	delStarterMsg.SetActorUserId(20)
	_, err = srv.DeleteMessage(t.Context(), delStarterMsg)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Cannot create a thread from a MESSAGE_TYPE_THREAD_STARTER message.
	nestedStarter := new(messagev1.CreateThreadRequest)
	nestedStarter.SetParentChannelId(10)
	nestedStarter.SetActorUserId(20)
	nestedStarter.SetStarterMessageId(starterMsgID)
	nestedStarter.SetName("nested")
	_, err = srv.CreateThread(t.Context(), nestedStarter)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Bulk delete inside thread skips MESSAGE_TYPE_THREAD_STARTER.
	extraReply, err := srv.CreateMessage(t.Context(), replyReq)
	require.NoError(t, err)
	guildClient.allowManageMessages = true
	bulkThread := new(messagev1.BulkDeleteMessagesRequest)
	bulkThread.SetChannelId(thread.GetId())
	bulkThread.SetActorUserId(20)
	bulkThread.SetMessageIds([]int64{starterMsgID, extraReply.GetMessage().GetId()})
	bulkResp, err := srv.BulkDeleteMessages(t.Context(), bulkThread)
	require.NoError(t, err)
	require.Equal(t, []int64{extraReply.GetMessage().GetId()}, bulkResp.GetDeletedMessageIds())

	// ListThreads returns batched member_count and joined.
	listReq := new(messagev1.ListThreadsRequest)
	listReq.SetParentChannelId(10)
	listReq.SetUserId(20)
	listResp, err := srv.ListThreads(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, listResp.GetThreads(), 1)
	require.Equal(t, int32(2), listResp.GetThreads()[0].GetMemberCount())
	require.True(t, listResp.GetThreads()[0].GetJoined())

	// Lock & archive thread.
	updThread := new(messagev1.UpdateThreadRequest)
	updThread.SetThreadId(thread.GetId())
	updThread.SetActorUserId(20)
	updThread.SetLocked(true)
	updThread.SetArchived(true)
	updResp, err := srv.UpdateThread(t.Context(), updThread)
	require.NoError(t, err)
	require.True(t, updResp.GetThread().GetLocked())
	require.True(t, updResp.GetThread().GetArchived())

	// Non-manager creator cannot rename or delete a locked thread.
	guildClient.permissions = permissionViewChannel | permissionSendMessages
	renameLocked := new(messagev1.UpdateThreadRequest)
	renameLocked.SetThreadId(thread.GetId())
	renameLocked.SetActorUserId(20)
	renameLocked.SetName("renamed")
	_, err = srv.UpdateThread(t.Context(), renameLocked)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	delLocked := new(messagev1.DeleteThreadRequest)
	delLocked.SetThreadId(thread.GetId())
	delLocked.SetActorUserId(20)
	_, err = srv.DeleteThread(t.Context(), delLocked)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Timed-out creator (missing SEND_MESSAGES) cannot update or delete an unlocked thread.
	guildClient.permissions = permissionViewChannel | permissionSendMessages | permissionManageThreads
	unlockReq := new(messagev1.UpdateThreadRequest)
	unlockReq.SetThreadId(thread.GetId())
	unlockReq.SetActorUserId(20)
	unlockReq.SetLocked(false)
	unlockReq.SetArchived(false)
	_, err = srv.UpdateThread(t.Context(), unlockReq)
	require.NoError(t, err)

	guildClient.permissions = permissionViewChannel
	_, err = srv.UpdateThread(t.Context(), renameLocked)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = srv.DeleteThread(t.Context(), delLocked)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Re-archive to check posting guard, then delete as manager.
	guildClient.permissions = permissionViewChannel | permissionSendMessages | permissionManageThreads
	reArchive := new(messagev1.UpdateThreadRequest)
	reArchive.SetThreadId(thread.GetId())
	reArchive.SetActorUserId(20)
	reArchive.SetArchived(true)
	_, err = srv.UpdateThread(t.Context(), reArchive)
	require.NoError(t, err)

	// Posting to archived thread fails.
	_, err = srv.CreateMessage(t.Context(), replyReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Delete thread clears HAS_THREAD on starter message.
	delReq := new(messagev1.DeleteThreadRequest)
	delReq.SetThreadId(thread.GetId())
	delReq.SetActorUserId(20)
	delResp, err := srv.DeleteThread(t.Context(), delReq)
	require.NoError(t, err)
	require.True(t, delResp.GetOk())
	require.Zero(t, fakeStore.messages[starterID].Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD))

	// Recreating a thread on the same starter message is rejected.
	_, err = srv.CreateThread(t.Context(), createReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
