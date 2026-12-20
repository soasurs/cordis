package server

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/pkg/snowflake"
	"github.com/soasurs/cordis/services/message/v1/config"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/svc"
)

func newExtrasTestServer(
	t *testing.T,
	fakeStore *fakeStore,
	guildClient *fakeGuildClient,
	userClient *fakeUserClient,
	publisher *fakePublisher,
	cfg config.Config,
) messagev1.MessageServiceServer {
	t.Helper()
	node, err := snowflake.New()
	require.NoError(t, err)
	codec, err := cursor.NewCodec("test-cursor-secret-at-least-32-bytes!")
	require.NoError(t, err)
	if guildClient == nil {
		guildClient = &fakeGuildClient{}
	}
	if userClient == nil {
		userClient = newFakeUserClient()
	}
	svcCtx := &svc.ServiceContext{
		Cfg:         cfg,
		Store:       fakeStore,
		Snowflake:   node,
		Cursors:     codec,
		GuildClient: guildClient,
		UserClient:  userClient,
	}
	if publisher != nil {
		svcCtx.Publisher = publisher
	}
	return New(svcCtx)
}

func seedTestMessage(fake *fakeStore, id, channelID, authorID, createdAt int64, content string) *model.Message {
	msg := &model.Message{
		ID:        id,
		ChannelID: channelID,
		AuthorID:  authorID,
		Content:   content,
		Type:      int32(messagev1.MessageType_MESSAGE_TYPE_DEFAULT),
		CreatedAt: createdAt,
		UpdatedAt: createdAt,
		Revision:  1,
	}
	fake.messages[id] = msg
	return msg
}

func TestAddAndRemoveReactionGuild(t *testing.T) {
	fake := newFakeStore()
	seedTestMessage(fake, 1001, 7001, 2001, 100, "hello")
	guild := &fakeGuildClient{allowManageMessages: true}
	srv := newExtrasTestServer(t, fake, guild, nil, nil, config.Config{
		Limits: config.ResourceLimitsConfig{ReactionsPerMessage: 2},
	})

	// Add reaction
	addReq := new(messagev1.AddReactionRequest)
	addReq.SetChannelId(7001)
	addReq.SetMessageId(1001)
	addReq.SetUserId(2001)
	addReq.SetEmoji("👍")
	addResp, err := srv.AddReaction(t.Context(), addReq)
	require.NoError(t, err)
	require.Equal(t, "👍", addResp.GetReaction().GetEmoji())
	require.Equal(t, int32(1), addResp.GetReaction().GetCount())
	require.True(t, addResp.GetReaction().GetMe())
	require.Len(t, fake.messageOutbox, 1)
	var addedEnv eventEnvelope[reactionEventPayload]
	require.NoError(t, json.Unmarshal(fake.messageOutbox[0].Payload, &addedEnv))
	require.Equal(t, EventTypeMessageReactionAdded, addedEnv.Type)
	require.Equal(t, "9001", addedEnv.Data.GuildID)
	require.Empty(t, addedEnv.Data.UserID)
	require.Equal(t, "2001", addedEnv.Data.ActorUserID)
	require.Equal(t, int32(1), addedEnv.Data.Count)

	// Idempotent duplicate add emits no extra outbox event
	addResp, err = srv.AddReaction(t.Context(), addReq)
	require.NoError(t, err)
	require.Equal(t, int32(1), addResp.GetReaction().GetCount())
	require.True(t, addResp.GetReaction().GetMe())
	require.Len(t, fake.messageOutbox, 1)

	// Second user adds same emoji (count=2)
	addReq2 := new(messagev1.AddReactionRequest)
	addReq2.SetChannelId(7001)
	addReq2.SetMessageId(1001)
	addReq2.SetUserId(2002)
	addReq2.SetEmoji("👍")
	addResp, err = srv.AddReaction(t.Context(), addReq2)
	require.NoError(t, err)
	require.Equal(t, int32(2), addResp.GetReaction().GetCount())
	require.Len(t, fake.messageOutbox, 2)

	// Second distinct emoji succeeds, third hits limit
	addReq.SetEmoji("🔥")
	_, err = srv.AddReaction(t.Context(), addReq)
	require.NoError(t, err)
	addReq.SetEmoji("🎉")
	_, err = srv.AddReaction(t.Context(), addReq)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	// Invalid emojis rejected
	for _, bad := range []string{"", " ", "a b", "a\nb", strings.Repeat("👍", 20)} {
		badReq := new(messagev1.AddReactionRequest)
		badReq.SetChannelId(7001)
		badReq.SetMessageId(1001)
		badReq.SetUserId(2001)
		badReq.SetEmoji(bad)
		_, err = srv.AddReaction(t.Context(), badReq)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}

	// Wrong channel_id returns NotFound
	wrongCh := new(messagev1.AddReactionRequest)
	wrongCh.SetChannelId(7099)
	wrongCh.SetMessageId(1001)
	wrongCh.SetUserId(2001)
	wrongCh.SetEmoji("👍")
	_, err = srv.AddReaction(t.Context(), wrongCh)
	require.Equal(t, codes.NotFound, status.Code(err))

	// Remove rejects explicit non-positive target_user_id
	badTarget := new(messagev1.RemoveReactionRequest)
	badTarget.SetChannelId(7001)
	badTarget.SetMessageId(1001)
	badTarget.SetActorUserId(2001)
	badTarget.SetTargetUserId(0)
	badTarget.SetEmoji("👍")
	_, err = srv.RemoveReaction(t.Context(), badTarget)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	badTarget.SetTargetUserId(-5)
	_, err = srv.RemoveReaction(t.Context(), badTarget)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Moderator removes another user's reaction while keeping own me=true
	rmOther := new(messagev1.RemoveReactionRequest)
	rmOther.SetChannelId(7001)
	rmOther.SetMessageId(1001)
	rmOther.SetActorUserId(2001)
	rmOther.SetTargetUserId(2002)
	rmOther.SetEmoji("👍")
	rmResp, err := srv.RemoveReaction(t.Context(), rmOther)
	require.NoError(t, err)
	require.Equal(t, int32(1), rmResp.GetReaction().GetCount())
	require.True(t, rmResp.GetReaction().GetMe())

	// Non-moderator cannot remove another user's reaction
	guild.allowManageMessages = false
	addReq2.SetEmoji("👍")
	_, err = srv.AddReaction(t.Context(), addReq2)
	require.NoError(t, err)
	_, err = srv.RemoveReaction(t.Context(), rmOther)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// User can remove own reaction; idempotent second removal emits nothing
	rmSelf := new(messagev1.RemoveReactionRequest)
	rmSelf.SetChannelId(7001)
	rmSelf.SetMessageId(1001)
	rmSelf.SetActorUserId(2001)
	rmSelf.SetEmoji("👍")
	rmResp, err = srv.RemoveReaction(t.Context(), rmSelf)
	require.NoError(t, err)
	require.Equal(t, int32(1), rmResp.GetReaction().GetCount())
	require.False(t, rmResp.GetReaction().GetMe())
	outboxBefore := len(fake.messageOutbox)
	rmResp, err = srv.RemoveReaction(t.Context(), rmSelf)
	require.NoError(t, err)
	require.Equal(t, int32(1), rmResp.GetReaction().GetCount())
	require.Len(t, fake.messageOutbox, outboxBefore)

	// Denied without SEND_MESSAGES / VIEW_CHANNEL
	guild.denyAll = true
	_, err = srv.AddReaction(t.Context(), addReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestReactionsDMAndListUsersPagination(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 500, 1001, 2002)
	seedTestMessage(fake, 1001, 500, 1001, 100, "dm")
	srv := newExtrasTestServer(t, fake, nil, friendedUserClient(1001, 2002), nil, config.Config{})

	add := new(messagev1.AddReactionRequest)
	add.SetChannelId(500)
	add.SetMessageId(1001)
	add.SetUserId(1001)
	add.SetEmoji("❤️")
	_, err := srv.AddReaction(t.Context(), add)
	require.NoError(t, err)
	// DM fans out 1 event per participant with user_id set and guild_id empty
	require.Len(t, fake.messageOutbox, 2)
	var recipients []string
	for _, rec := range fake.messageOutbox {
		var env eventEnvelope[reactionEventPayload]
		require.NoError(t, json.Unmarshal(rec.Payload, &env))
		require.Empty(t, env.Data.GuildID)
		require.Equal(t, "1001", env.Data.ActorUserID)
		recipients = append(recipients, env.Data.UserID)
	}
	require.ElementsMatch(t, []string{"1001", "2002"}, recipients)

	add.SetUserId(2002)
	_, err = srv.AddReaction(t.Context(), add)
	require.NoError(t, err)

	// DM participant cannot remove the other participant's reaction
	rmOther := new(messagev1.RemoveReactionRequest)
	rmOther.SetChannelId(500)
	rmOther.SetMessageId(1001)
	rmOther.SetActorUserId(1001)
	rmOther.SetTargetUserId(2002)
	rmOther.SetEmoji("❤️")
	_, err = srv.RemoveReaction(t.Context(), rmOther)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// ListReactionUsers cursor pagination
	listReq := new(messagev1.ListReactionUsersRequest)
	listReq.SetChannelId(500)
	listReq.SetMessageId(1001)
	listReq.SetUserId(1001)
	listReq.SetEmoji("❤️")
	listReq.SetLimit(1)
	page1, err := srv.ListReactionUsers(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, page1.GetUserIds(), 1)
	require.True(t, page1.HasNextCursor())

	// Wrong emoji cursor rejected
	badEmoji := new(messagev1.ListReactionUsersRequest)
	badEmoji.SetChannelId(500)
	badEmoji.SetMessageId(1001)
	badEmoji.SetUserId(1001)
	badEmoji.SetEmoji("👍")
	badEmoji.SetCursor(page1.GetNextCursor())
	_, err = srv.ListReactionUsers(t.Context(), badEmoji)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Cross-user cursor rejected
	wrongUser := new(messagev1.ListReactionUsersRequest)
	wrongUser.SetChannelId(500)
	wrongUser.SetMessageId(1001)
	wrongUser.SetUserId(2002)
	wrongUser.SetEmoji("❤️")
	wrongUser.SetCursor(page1.GetNextCursor())
	_, err = srv.ListReactionUsers(t.Context(), wrongUser)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Tampered cursor rejected
	tampered := new(messagev1.ListReactionUsersRequest)
	tampered.SetChannelId(500)
	tampered.SetMessageId(1001)
	tampered.SetUserId(1001)
	tampered.SetEmoji("❤️")
	tampered.SetCursor(page1.GetNextCursor() + "x")
	_, err = srv.ListReactionUsers(t.Context(), tampered)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Valid next page
	listReq.SetCursor(page1.GetNextCursor())
	page2, err := srv.ListReactionUsers(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, page2.GetUserIds(), 1)
	require.False(t, page2.HasNextCursor())
	require.ElementsMatch(t, []int64{1001, 2002}, append(page1.GetUserIds(), page2.GetUserIds()...))
}

func TestPinsHydrationAndDeleteAutoUnpin(t *testing.T) {
	fake := newFakeStore()
	seedTestMessage(fake, 1001, 7001, 2001, 100, "first")
	seedTestMessage(fake, 1002, 7001, 2002, 200, "second")
	guild := &fakeGuildClient{allowManageMessages: false}
	srv := newExtrasTestServer(t, fake, guild, newFakeUserClient(), nil, config.Config{
		Limits: config.ResourceLimitsConfig{PinnedMessagesPerChannel: 1},
	})

	pinReq := new(messagev1.PinMessageRequest)
	pinReq.SetChannelId(7001)
	pinReq.SetMessageId(1001)
	pinReq.SetActorUserId(2001)

	// Non-moderator denied
	_, err := srv.PinMessage(t.Context(), pinReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Moderator pins
	guild.allowManageMessages = true
	pinResp, err := srv.PinMessage(t.Context(), pinReq)
	require.NoError(t, err)
	require.True(t, pinResp.GetPinned())
	require.Positive(t, pinResp.GetPinnedAt())
	require.Len(t, fake.messageOutbox, 1)
	var pinEnv eventEnvelope[pinEventPayload]
	require.NoError(t, json.Unmarshal(fake.messageOutbox[0].Payload, &pinEnv))
	require.Equal(t, EventTypeMessagePinned, pinEnv.Type)
	require.Equal(t, "9001", pinEnv.Data.GuildID)
	require.Equal(t, "2001", pinEnv.Data.PinnedByUserID)

	// Idempotent re-pin keeps original pinned_at and emits no new event
	pinResp2, err := srv.PinMessage(t.Context(), pinReq)
	require.NoError(t, err)
	require.Equal(t, pinResp.GetPinnedAt(), pinResp2.GetPinnedAt())
	require.Len(t, fake.messageOutbox, 1)

	// Cap enforced
	pinReq2 := new(messagev1.PinMessageRequest)
	pinReq2.SetChannelId(7001)
	pinReq2.SetMessageId(1002)
	pinReq2.SetActorUserId(2001)
	_, err = srv.PinMessage(t.Context(), pinReq2)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	// Wrong channel rejected
	wrongCh := new(messagev1.PinMessageRequest)
	wrongCh.SetChannelId(7099)
	wrongCh.SetMessageId(1001)
	wrongCh.SetActorUserId(2001)
	_, err = srv.PinMessage(t.Context(), wrongCh)
	require.Equal(t, codes.NotFound, status.Code(err))

	// Add reaction to verify hydration on GetMessage, ListMessages, UpdateMessage, ListPinnedMessages
	addReact := new(messagev1.AddReactionRequest)
	addReact.SetChannelId(7001)
	addReact.SetMessageId(1001)
	addReact.SetUserId(2001)
	addReact.SetEmoji("⭐")
	_, err = srv.AddReaction(t.Context(), addReact)
	require.NoError(t, err)

	getReq := new(messagev1.GetMessageRequest)
	getReq.SetMessageId(1001)
	getReq.SetUserId(2001)
	getResp, err := srv.GetMessage(t.Context(), getReq)
	require.NoError(t, err)
	require.True(t, getResp.GetMessage().GetPinned())
	require.Len(t, getResp.GetMessage().GetReactions(), 1)
	require.True(t, getResp.GetMessage().GetReactions()[0].GetMe())

	listReq := new(messagev1.ListMessagesRequest)
	listReq.SetChannelId(7001)
	listReq.SetUserId(2001)
	listResp, err := srv.ListMessages(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, listResp.GetMessages(), 2)
	for _, m := range listResp.GetMessages() {
		if m.GetId() == 1001 {
			require.True(t, m.GetPinned())
			require.Len(t, m.GetReactions(), 1)
		} else {
			require.False(t, m.GetPinned())
		}
	}

	updReq := new(messagev1.UpdateMessageRequest)
	updReq.SetMessageId(1001)
	updReq.SetActorUserId(2001)
	updReq.SetContent("first edited")
	updResp, err := srv.UpdateMessage(t.Context(), updReq)
	require.NoError(t, err)
	require.True(t, updResp.GetMessage().GetPinned())
	require.Len(t, updResp.GetMessage().GetReactions(), 1)

	listPinsReq := new(messagev1.ListPinnedMessagesRequest)
	listPinsReq.SetChannelId(7001)
	listPinsReq.SetUserId(2001)
	pinsResp, err := srv.ListPinnedMessages(t.Context(), listPinsReq)
	require.NoError(t, err)
	require.Len(t, pinsResp.GetItems(), 1)
	require.Equal(t, int64(1001), pinsResp.GetItems()[0].GetMessage().GetId())
	require.True(t, pinsResp.GetItems()[0].GetMessage().GetPinned())
	require.Len(t, pinsResp.GetItems()[0].GetMessage().GetReactions(), 1)
	require.Len(t, pinsResp.GetAuthors(), 1)

	// Deleting a pinned message auto-unpins it and emits message.unpinned + message.deleted
	outboxBefore := len(fake.messageOutbox)
	delReq := new(messagev1.DeleteMessageRequest)
	delReq.SetMessageId(1001)
	delReq.SetActorUserId(2001)
	_, err = srv.DeleteMessage(t.Context(), delReq)
	require.NoError(t, err)
	require.Len(t, fake.messageOutbox, outboxBefore+2)
	var ev1, ev2 eventEnvelope[json.RawMessage]
	require.NoError(t, json.Unmarshal(fake.messageOutbox[outboxBefore].Payload, &ev1))
	require.NoError(t, json.Unmarshal(fake.messageOutbox[outboxBefore+1].Payload, &ev2))
	require.Equal(t, EventTypeMessageUnpinned, ev1.Type)
	require.Equal(t, EventTypeMessageDeleted, ev2.Type)

	pinsAfter, err := srv.ListPinnedMessages(t.Context(), listPinsReq)
	require.NoError(t, err)
	require.Empty(t, pinsAfter.GetItems())

	// Unpin on already-unpinned message returns false and emits no event
	unpinReq := new(messagev1.UnpinMessageRequest)
	unpinReq.SetChannelId(7001)
	unpinReq.SetMessageId(1002)
	unpinReq.SetActorUserId(2001)
	unpinResp, err := srv.UnpinMessage(t.Context(), unpinReq)
	require.NoError(t, err)
	require.False(t, unpinResp.GetUnpinned())
}

func TestPinsDMBlockCheck(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 500, 1001, 2002)
	seedTestMessage(fake, 1001, 500, 1001, 100, "dm")
	users := friendedUserClient(1001, 2002)
	srv := newExtrasTestServer(t, fake, nil, users, nil, config.Config{})

	pinReq := new(messagev1.PinMessageRequest)
	pinReq.SetChannelId(500)
	pinReq.SetMessageId(1001)
	pinReq.SetActorUserId(1001)
	_, err := srv.PinMessage(t.Context(), pinReq)
	require.NoError(t, err)

	unpinReq := new(messagev1.UnpinMessageRequest)
	unpinReq.SetChannelId(500)
	unpinReq.SetMessageId(1001)
	unpinReq.SetActorUserId(1001)
	unpinResp, err := srv.UnpinMessage(t.Context(), unpinReq)
	require.NoError(t, err)
	require.True(t, unpinResp.GetUnpinned())

	users.set(2002, 1001, userv1.RelationshipType_RELATIONSHIP_TYPE_BLOCKED)
	_, err = srv.PinMessage(t.Context(), pinReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestDmActivityOrderingOnCreateAndDelete(t *testing.T) {
	fake := newFakeStore()
	ch1 := seedDmChannel(fake, 501, 1001, 2002)
	ch1.CreatedAt = 100
	ch1.LastActivityAt = 100
	ch2 := seedDmChannel(fake, 502, 1001, 2003)
	ch2.CreatedAt = 200
	ch2.LastActivityAt = 200
	users := friendedUserClient(1001, 2002)
	users.set(1001, 2003, userv1.RelationshipType_RELATIONSHIP_TYPE_FRIEND)
	users.set(2003, 1001, userv1.RelationshipType_RELATIONSHIP_TYPE_FRIEND)
	srv := newExtrasTestServer(t, fake, nil, users, nil, config.Config{})

	createReq := new(messagev1.CreateMessageRequest)
	createReq.SetChannelId(501)
	createReq.SetAuthorId(1001)
	createReq.SetContent("bump 501")
	resp, err := srv.CreateMessage(t.Context(), createReq)
	require.NoError(t, err)
	msgID := resp.GetMessage().GetId()

	listReq := new(messagev1.ListDmChannelsRequest)
	listReq.SetUserId(1001)
	listResp, err := srv.ListDmChannels(t.Context(), listReq)
	require.NoError(t, err)
	require.Equal(t, int64(501), listResp.GetChannels()[0].GetId())
	require.Equal(t, msgID, listResp.GetChannels()[0].GetLastMessageId())
	require.Equal(t, resp.GetMessage().GetCreatedAt(), listResp.GetChannels()[0].GetLastActivityAt())

	readyReq := new(messagev1.GetUserReadyStateRequest)
	readyReq.SetUserId(1001)
	readyResp, err := srv.GetUserReadyState(t.Context(), readyReq)
	require.NoError(t, err)
	require.Equal(t, int64(501), readyResp.GetDmChannels()[0].GetId())
	require.Equal(t, msgID, readyResp.GetDmChannels()[0].GetLastMessageId())

	delReq := new(messagev1.DeleteMessageRequest)
	delReq.SetMessageId(msgID)
	delReq.SetActorUserId(1001)
	_, err = srv.DeleteMessage(t.Context(), delReq)
	require.NoError(t, err)

	listResp, err = srv.ListDmChannels(t.Context(), listReq)
	require.NoError(t, err)
	require.Equal(t, int64(502), listResp.GetChannels()[0].GetId())
	require.Equal(t, int64(0), listResp.GetChannels()[1].GetLastMessageId())
	require.Equal(t, int64(100), listResp.GetChannels()[1].GetLastActivityAt())
}

func TestTriggerTypingGuildDMAndBestEffort(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 500, 1001, 2002)
	pub := &fakePublisher{}
	guild := &fakeGuildClient{}
	srv := newExtrasTestServer(t, fake, guild, friendedUserClient(1001, 2002), pub, config.Config{})

	// Guild typing publishes 1 record with guild_id and actor_user_id
	req := new(messagev1.TriggerTypingRequest)
	req.SetChannelId(7001)
	req.SetUserId(1001)
	resp, err := srv.TriggerTyping(t.Context(), req)
	require.NoError(t, err)
	require.Positive(t, resp.GetExpiresAt())
	require.Len(t, pub.records, 1)
	var guildEnv eventEnvelope[typingEventPayload]
	require.NoError(t, json.Unmarshal(pub.records[0].payload, &guildEnv))
	require.Equal(t, EventTypeTypingStarted, guildEnv.Type)
	require.Equal(t, "9001", guildEnv.Data.GuildID)
	require.Empty(t, guildEnv.Data.UserID)
	require.Equal(t, "7001", guildEnv.Data.ChannelID)
	require.Equal(t, "1001", guildEnv.Data.ActorUserID)
	require.Equal(t, resp.GetExpiresAt(), guildEnv.Data.ExpiresAt)

	// DM typing publishes only for the other participant (skips self)
	pub.records = nil
	dmReq := new(messagev1.TriggerTypingRequest)
	dmReq.SetChannelId(500)
	dmReq.SetUserId(1001)
	_, err = srv.TriggerTyping(t.Context(), dmReq)
	require.NoError(t, err)
	require.Len(t, pub.records, 1)
	var dmEnv eventEnvelope[typingEventPayload]
	require.NoError(t, json.Unmarshal(pub.records[0].payload, &dmEnv))
	require.Empty(t, dmEnv.Data.GuildID)
	require.Equal(t, "2002", dmEnv.Data.UserID)
	require.Equal(t, "1001", dmEnv.Data.ActorUserID)

	// Publish error is swallowed (best-effort)
	pub.err = errors.New("kafka down")
	_, err = srv.TriggerTyping(t.Context(), dmReq)
	require.NoError(t, err)

	// Denied without SEND_MESSAGES
	guild.denyAll = true
	_, err = srv.TriggerTyping(t.Context(), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Nil publisher is safe
	nilPubSrv := newExtrasTestServer(t, fake, &fakeGuildClient{}, friendedUserClient(1001, 2002), nil, config.Config{})
	resp, err = nilPubSrv.TriggerTyping(t.Context(), req)
	require.NoError(t, err)
	require.Positive(t, resp.GetExpiresAt())
}

func TestNotificationSettingsPartialUpdateValidationAndReady(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 500, 1001, 2002)
	guild := &fakeGuildClient{visibleTextChannelIDs: []int64{7001}}
	srv := newExtrasTestServer(t, fake, guild, friendedUserClient(1001, 2002), nil, config.Config{})

	// Empty update rejected
	empty := new(messagev1.UpdateNotificationSettingRequest)
	empty.SetUserId(1001)
	empty.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	empty.SetTargetId(9001)
	_, err := srv.UpdateNotificationSetting(t.Context(), empty)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// muted=false && muted_until>0 rejected
	conflict := new(messagev1.UpdateNotificationSettingRequest)
	conflict.SetUserId(1001)
	conflict.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	conflict.SetTargetId(9001)
	conflict.SetMuted(false)
	conflict.SetMutedUntil(99999)
	_, err = srv.UpdateNotificationSetting(t.Context(), conflict)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Negative muted_until rejected
	neg := new(messagev1.UpdateNotificationSettingRequest)
	neg.SetUserId(1001)
	neg.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	neg.SetTargetId(9001)
	neg.SetMutedUntil(-1)
	_, err = srv.UpdateNotificationSetting(t.Context(), neg)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Invalid scope / level rejected
	badScope := new(messagev1.UpdateNotificationSettingRequest)
	badScope.SetUserId(1001)
	badScope.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_UNSPECIFIED)
	badScope.SetTargetId(9001)
	badScope.SetMuted(true)
	_, err = srv.UpdateNotificationSetting(t.Context(), badScope)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	badLevel := new(messagev1.UpdateNotificationSettingRequest)
	badLevel.SetUserId(1001)
	badLevel.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	badLevel.SetTargetId(9001)
	badLevel.SetNotificationLevel(messagev1.NotificationLevel_NOTIFICATION_LEVEL_UNSPECIFIED)
	_, err = srv.UpdateNotificationSetting(t.Context(), badLevel)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Setting muted_until>0 without muted auto-sets muted=true
	u1 := new(messagev1.UpdateNotificationSettingRequest)
	u1.SetUserId(1001)
	u1.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	u1.SetTargetId(9001)
	u1.SetNotificationLevel(messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS)
	u1.SetMutedUntil(123456)
	r1, err := srv.UpdateNotificationSetting(t.Context(), u1)
	require.NoError(t, err)
	require.True(t, r1.GetSetting().GetMuted())
	require.Equal(t, int64(123456), r1.GetSetting().GetMutedUntil())
	require.Equal(t, messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS, r1.GetSetting().GetNotificationLevel())
	require.Len(t, fake.readStateOutbox, 1)
	var env eventEnvelope[notificationSettingPayload]
	require.NoError(t, json.Unmarshal(fake.readStateOutbox[0].Payload, &env))
	require.Equal(t, EventTypeNotificationUpdated, env.Type)
	require.Equal(t, "1001", env.Data.UserID)
	require.Equal(t, "9001", env.Data.TargetID)

	// Partial update preserves muted & notification_level
	u2 := new(messagev1.UpdateNotificationSettingRequest)
	u2.SetUserId(1001)
	u2.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	u2.SetTargetId(9001)
	u2.SetSuppressEveryone(true)
	r2, err := srv.UpdateNotificationSetting(t.Context(), u2)
	require.NoError(t, err)
	require.True(t, r2.GetSetting().GetMuted())
	require.Equal(t, int64(123456), r2.GetSetting().GetMutedUntil())
	require.Equal(t, messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS, r2.GetSetting().GetNotificationLevel())
	require.True(t, r2.GetSetting().GetSuppressEveryone())

	// muted=false without muted_until clears muted_until=0
	u3 := new(messagev1.UpdateNotificationSettingRequest)
	u3.SetUserId(1001)
	u3.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	u3.SetTargetId(9001)
	u3.SetMuted(false)
	r3, err := srv.UpdateNotificationSetting(t.Context(), u3)
	require.NoError(t, err)
	require.False(t, r3.GetSetting().GetMuted())
	require.Equal(t, int64(0), r3.GetSetting().GetMutedUntil())

	// DM channel notification setting works
	uDM := new(messagev1.UpdateNotificationSettingRequest)
	uDM.SetUserId(1001)
	uDM.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_CHANNEL)
	uDM.SetTargetId(500)
	uDM.SetMuted(true)
	_, err = srv.UpdateNotificationSetting(t.Context(), uDM)
	require.NoError(t, err)

	// Unauthorized guild channel denied
	guild.denyAll = true
	uCh := new(messagev1.UpdateNotificationSettingRequest)
	uCh.SetUserId(1001)
	uCh.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_CHANNEL)
	uCh.SetTargetId(7001)
	uCh.SetMuted(true)
	_, err = srv.UpdateNotificationSetting(t.Context(), uCh)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	guild.denyAll = false

	// ListNotificationSettings & READY include both settings
	listReq := new(messagev1.ListNotificationSettingsRequest)
	listReq.SetUserId(1001)
	listResp, err := srv.ListNotificationSettings(t.Context(), listReq)
	require.NoError(t, err)
	require.Len(t, listResp.GetSettings(), 2)

	readyReq := new(messagev1.GetUserReadyStateRequest)
	readyReq.SetUserId(1001)
	readyResp, err := srv.GetUserReadyState(t.Context(), readyReq)
	require.NoError(t, err)
	require.Len(t, readyResp.GetNotificationSettings(), 2)
}

func TestGetGuildChannelTypeCheck(t *testing.T) {
	fake := newFakeStore()
	seedTestMessage(fake, 1001, 7001, 2001, 100, "x")
	guild := &fakeGuildClient{allowManageMessages: true, channelType: guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE}
	srv := newExtrasTestServer(t, fake, guild, nil, nil, config.Config{})

	pinReq := new(messagev1.PinMessageRequest)
	pinReq.SetChannelId(7001)
	pinReq.SetMessageId(1001)
	pinReq.SetActorUserId(2001)
	_, err := srv.PinMessage(t.Context(), pinReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
