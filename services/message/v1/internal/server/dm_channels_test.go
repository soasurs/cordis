package server

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/pkg/outbox"
	"github.com/soasurs/cordis/pkg/rpcerror"
	"github.com/soasurs/cordis/pkg/snowflake"
	"github.com/soasurs/cordis/services/message/v1/config"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
	"github.com/soasurs/cordis/services/message/v1/internal/svc"
)

// fakeUserClient stores one relationship row per direction, mirroring the
// user service's directed model.
type fakeUserClient struct {
	userv1.UserServiceClient
	mu                   sync.Mutex
	relationships        map[[2]int64]int32
	getProfileRequests   []int64
	batchProfileRequests [][]int64
	getProfileErr        error
	missingUsers         map[int64]bool
}

func newFakeUserClient() *fakeUserClient {
	return &fakeUserClient{relationships: make(map[[2]int64]int32)}
}

func (f *fakeUserClient) set(userID, targetID int64, relationshipType userv1.RelationshipType) {
	f.relationships[[2]int64{userID, targetID}] = int32(relationshipType)
}

func (f *fakeUserClient) CheckRelationships(_ context.Context, req *userv1.CheckRelationshipsRequest, _ ...grpc.CallOption) (*userv1.CheckRelationshipsResponse, error) {
	var values []*userv1.Relationship
	appendRow := func(userID, targetID int64) {
		if relationshipType, ok := f.relationships[[2]int64{userID, targetID}]; ok {
			row := new(userv1.Relationship)
			row.SetUserId(userID)
			row.SetTargetId(targetID)
			row.SetType(userv1.RelationshipType(relationshipType))
			values = append(values, row)
		}
	}
	for _, targetID := range req.GetTargetIds() {
		appendRow(req.GetUserId(), targetID)
		if req.GetIncludeReverse() {
			appendRow(targetID, req.GetUserId())
		}
	}
	resp := new(userv1.CheckRelationshipsResponse)
	resp.SetRelationships(values)
	return resp, nil
}

func (f *fakeUserClient) GetUserProfile(_ context.Context, req *userv1.GetUserProfileRequest, _ ...grpc.CallOption) (*userv1.GetUserProfileResponse, error) {
	f.mu.Lock()
	f.getProfileRequests = append(f.getProfileRequests, req.GetUserId())
	err := f.getProfileErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	resp := new(userv1.GetUserProfileResponse)
	resp.SetProfile(testUserProfile(req.GetUserId()))
	return resp, nil
}

func (f *fakeUserClient) BatchGetUserProfiles(_ context.Context, req *userv1.BatchGetUserProfilesRequest, _ ...grpc.CallOption) (*userv1.BatchGetUserProfilesResponse, error) {
	userIDs := append([]int64(nil), req.GetUserIds()...)
	f.mu.Lock()
	f.batchProfileRequests = append(f.batchProfileRequests, userIDs)
	err := f.getProfileErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	profiles := make([]*userv1.UserProfile, 0, len(userIDs))
	for _, userID := range userIDs {
		if f.missingUsers[userID] {
			continue
		}
		profiles = append(profiles, testUserProfile(userID))
	}
	resp := new(userv1.BatchGetUserProfilesResponse)
	resp.SetProfiles(profiles)
	return resp, nil
}

func (f *fakeUserClient) profileRequests() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.getProfileRequests...)
}

func (f *fakeUserClient) batchRequests() [][]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	values := make([][]int64, len(f.batchProfileRequests))
	for i, request := range f.batchProfileRequests {
		values[i] = append([]int64(nil), request...)
	}
	return values
}

func newDmTestServer(t *testing.T, fakeStore store.Store, publisher *fakePublisher, userClient userv1.UserServiceClient) messagev1.MessageServiceServer {
	t.Helper()
	node, err := snowflake.New()
	require.NoError(t, err)
	codec, err := cursor.NewCodec("test-cursor-secret-at-least-32-bytes!")
	require.NoError(t, err)
	return New(&svc.ServiceContext{
		Cfg:         config.Config{Kafka: config.KafkaConfig{}},
		Store:       fakeStore,
		Snowflake:   node,
		Cursors:     codec,
		GuildClient: &fakeGuildClient{},
		UserClient:  userClient,
	})
}

func friendedUserClient(a, b int64) *fakeUserClient {
	client := newFakeUserClient()
	client.set(a, b, userv1.RelationshipType_RELATIONSHIP_TYPE_FRIEND)
	client.set(b, a, userv1.RelationshipType_RELATIONSHIP_TYPE_FRIEND)
	return client
}

func seedDmChannel(fake *fakeStore, channelID, userLo, userHi int64) *model.DmChannel {
	channel := &model.DmChannel{ID: channelID, UserLo: userLo, UserHi: userHi, CreatedAt: 1, LastActivityAt: 1}
	fake.dmChannels[channelID] = channel
	return channel
}

func TestCreateDmChannelRequiresFriendship(t *testing.T) {
	fake := newFakeStore()
	publisher := new(fakePublisher)
	server := newDmTestServer(t, fake, publisher, newFakeUserClient())

	req := new(messagev1.CreateDmChannelRequest)
	req.SetUserId(1001)
	req.SetTargetId(2002)
	_, err := server.CreateDmChannel(context.Background(), req)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	require.True(t, rpcerror.Is(err, rpcerror.MessageDomain, rpcerror.MessageDmRequiresFriendship))
	require.Empty(t, fake.messageOutbox)
}

func TestCreateDmChannelIsIdempotentAndPublishesOnce(t *testing.T) {
	fake := newFakeStore()
	publisher := new(fakePublisher)
	server := newDmTestServer(t, fake, publisher, friendedUserClient(1001, 2002))

	req := new(messagev1.CreateDmChannelRequest)
	req.SetUserId(1001)
	req.SetTargetId(2002)
	resp, err := server.CreateDmChannel(context.Background(), req)
	require.NoError(t, err)
	channel := resp.GetChannel()
	require.Equal(t, int64(1001), channel.GetUserLo())
	require.Equal(t, int64(2002), channel.GetUserHi())

	// One user-routed record per participant.
	require.Len(t, fake.messageOutbox, 2)
	channelKey := strconv.FormatInt(channel.GetId(), 10)
	require.Equal(t, channelKey, string(fake.messageOutbox[0].Key))
	require.Equal(t, channelKey, string(fake.messageOutbox[1].Key))
	require.Equal(t, EventTypeDmChannelCreated, fake.messageOutbox[0].EventType)
	require.Equal(t, 0, fake.messageOutbox[0].DeliveryIndex)
	require.Equal(t, 1, fake.messageOutbox[1].DeliveryIndex)
	var envelope eventEnvelope[dmChannelCreatedPayload]
	require.NoError(t, json.Unmarshal(fake.messageOutbox[0].Payload, &envelope))
	require.Equal(t, EventTypeDmChannelCreated, envelope.Type)
	require.Equal(t, "1001", envelope.Data.UserID)
	require.Equal(t, "2002", envelope.Data.RecipientID)
	require.Equal(t, "2002", envelope.Data.Recipient.UserID)

	// Reopening returns the same channel without new events.
	again, err := server.CreateDmChannel(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, channel.GetId(), again.GetChannel().GetId())
	require.Len(t, fake.messageOutbox, 2)

	// The reverse direction also lands on the same channel.
	req.SetUserId(2002)
	req.SetTargetId(1001)
	reverse, err := server.CreateDmChannel(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, channel.GetId(), reverse.GetChannel().GetId())
	require.Len(t, fake.messageOutbox, 2)
}

func TestCreateDmChannelValidation(t *testing.T) {
	server := newDmTestServer(t, newFakeStore(), nil, newFakeUserClient())

	req := new(messagev1.CreateDmChannelRequest)
	req.SetUserId(1001)
	req.SetTargetId(1001)
	_, err := server.CreateDmChannel(context.Background(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestDmMessagesFlowBetweenParticipants(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 500, 1001, 2002)
	publisher := new(fakePublisher)
	server := newDmTestServer(t, fake, publisher, friendedUserClient(1001, 2002))

	createReq := new(messagev1.CreateMessageRequest)
	createReq.SetChannelId(500)
	createReq.SetAuthorId(1001)
	createReq.SetContent("hello dm")
	created, err := server.CreateMessage(context.Background(), createReq)
	require.NoError(t, err)
	messageID := created.GetMessage().GetId()
	requireDmMessageOutboxRecords(t, fake.messageOutbox[:2], EventTypeMessageCreated)
	require.Empty(t, fake.readStateOutbox)

	// The other participant reads; outsiders see nothing.
	getReq := new(messagev1.GetMessageRequest)
	getReq.SetMessageId(messageID)
	getReq.SetUserId(2002)
	_, err = server.GetMessage(context.Background(), getReq)
	require.NoError(t, err)

	getReq.SetUserId(3003)
	_, err = server.GetMessage(context.Background(), getReq)
	require.Equal(t, codes.NotFound, status.Code(err))

	// DMs have no moderators: the peer cannot edit the author's message.
	updateReq := new(messagev1.UpdateMessageRequest)
	updateReq.SetMessageId(messageID)
	updateReq.SetActorUserId(2002)
	updateReq.SetContent("edited")
	_, err = server.UpdateMessage(context.Background(), updateReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	updateReq.SetActorUserId(1001)
	_, err = server.UpdateMessage(context.Background(), updateReq)
	require.NoError(t, err)
	requireDmMessageOutboxRecords(t, fake.messageOutbox[2:4], EventTypeMessageUpdated)

	deleteReq := new(messagev1.DeleteMessageRequest)
	deleteReq.SetMessageId(messageID)
	deleteReq.SetActorUserId(1001)
	_, err = server.DeleteMessage(context.Background(), deleteReq)
	require.NoError(t, err)
	requireDmDeletedOutboxRecords(t, fake.messageOutbox[4:6])
}

func requireDmMessageOutboxRecords(t *testing.T, records []outbox.Record, eventType string) {
	t.Helper()
	require.Len(t, records, 2)
	for i, userID := range []string{"1001", "2002"} {
		var envelope eventEnvelope[messagePayload]
		require.NoError(t, json.Unmarshal(records[i].Payload, &envelope))
		require.Equal(t, envelope.Data.ChannelID, string(records[i].Key))
		require.Equal(t, eventType, envelope.Type)
		require.Equal(t, i, records[i].DeliveryIndex)
		require.Equal(t, userID, envelope.Data.UserID)
		require.Equal(t, "1001", envelope.Data.Author.UserID)
		require.Empty(t, envelope.Data.GuildID)
	}
}

func requireDmDeletedOutboxRecords(t *testing.T, records []outbox.Record) {
	t.Helper()
	require.Len(t, records, 2)
	for i, userID := range []string{"1001", "2002"} {
		var envelope eventEnvelope[messageDeletedPayload]
		require.NoError(t, json.Unmarshal(records[i].Payload, &envelope))
		require.Equal(t, envelope.Data.ChannelID, string(records[i].Key))
		require.Equal(t, EventTypeMessageDeleted, envelope.Type)
		require.Equal(t, i, records[i].DeliveryIndex)
		require.Equal(t, userID, envelope.Data.UserID)
		require.Empty(t, envelope.Data.GuildID)
	}
}

func TestDmMessagesBlockedByEitherSide(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 500, 1001, 2002)
	userClient := friendedUserClient(1001, 2002)
	server := newDmTestServer(t, fake, nil, userClient)

	createReq := new(messagev1.CreateMessageRequest)
	createReq.SetChannelId(500)
	createReq.SetAuthorId(1001)
	createReq.SetContent("hello")

	// The sender blocked the recipient.
	userClient.set(1001, 2002, userv1.RelationshipType_RELATIONSHIP_TYPE_BLOCKED)
	_, err := server.CreateMessage(context.Background(), createReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// The recipient blocked the sender.
	userClient.set(1001, 2002, userv1.RelationshipType_RELATIONSHIP_TYPE_FRIEND)
	userClient.set(2002, 1001, userv1.RelationshipType_RELATIONSHIP_TYPE_BLOCKED)
	_, err = server.CreateMessage(context.Background(), createReq)
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Reading history stays possible while blocked.
	listReq := new(messagev1.ListMessagesRequest)
	listReq.SetChannelId(500)
	listReq.SetUserId(1001)
	_, err = server.ListMessages(context.Background(), listReq)
	require.NoError(t, err)
}

func TestListDmChannelsPaginates(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 501, 1001, 2002)
	seedDmChannel(fake, 502, 1001, 2003)
	seedDmChannel(fake, 503, 2004, 9999)
	server := newDmTestServer(t, fake, nil, newFakeUserClient())

	req := new(messagev1.ListDmChannelsRequest)
	req.SetUserId(1001)
	resp, err := server.ListDmChannels(context.Background(), req)
	require.NoError(t, err)
	require.Len(t, resp.GetChannels(), 2)
	require.Equal(t, int64(502), resp.GetChannels()[0].GetId())
	require.False(t, resp.HasNextCursor())

	codec, err := cursor.NewCodec("test-cursor-secret-at-least-32-bytes!")
	require.NoError(t, err)
	token, err := codec.Encode(cursor.KindDmChannels, dmChannelsPayload{UserID: 1001, LastActivityAt: fake.dmChannels[502].LastActivityAt, ID: 502})
	require.NoError(t, err)
	req.SetCursor(token)
	req.SetLimit(1)
	resp, err = server.ListDmChannels(context.Background(), req)
	require.NoError(t, err)
	require.Len(t, resp.GetChannels(), 1)
	require.Equal(t, int64(501), resp.GetChannels()[0].GetId())
	require.False(t, resp.HasNextCursor())
}

func TestListDmChannelsPagesWithServerCursors(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 501, 1001, 2002)
	seedDmChannel(fake, 502, 1001, 2003)
	seedDmChannel(fake, 503, 1001, 2004)
	server := newDmTestServer(t, fake, nil, newFakeUserClient())

	seen := make([]int64, 0, 3)
	req := new(messagev1.ListDmChannelsRequest)
	req.SetUserId(1001)
	req.SetLimit(1)
	for {
		resp, err := server.ListDmChannels(context.Background(), req)
		require.NoError(t, err)
		require.Len(t, resp.GetChannels(), 1)
		seen = append(seen, resp.GetChannels()[0].GetId())
		if !resp.HasNextCursor() {
			break
		}
		req.SetCursor(resp.GetNextCursor())
	}
	require.Equal(t, []int64{503, 502, 501}, seen)
}

func TestListDmChannelsRejectsBadCursors(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 501, 1001, 2002)
	server := newDmTestServer(t, fake, nil, newFakeUserClient())

	assertRejectsBadCursors(t, cursor.KindDmChannels, dmChannelsPayload{UserID: 1001, LastActivityAt: 1, ID: 501}, func(token string) error {
		req := new(messagev1.ListDmChannelsRequest)
		req.SetUserId(1001)
		req.SetCursor(token)
		_, err := server.ListDmChannels(context.Background(), req)
		return err
	})
}

func TestListDmChannelsRejectsCrossUserCursor(t *testing.T) {
	fake := newFakeStore()
	seedDmChannel(fake, 501, 1001, 2002)
	server := newDmTestServer(t, fake, nil, newFakeUserClient())

	codec, err := cursor.NewCodec("test-cursor-secret-at-least-32-bytes!")
	require.NoError(t, err)
	token, err := codec.Encode(cursor.KindDmChannels, dmChannelsPayload{UserID: 2002, LastActivityAt: 1, ID: 501})
	require.NoError(t, err)
	req := new(messagev1.ListDmChannelsRequest)
	req.SetUserId(1001)
	req.SetCursor(token)
	_, err = server.ListDmChannels(context.Background(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func assertRejectsBadCursors(t *testing.T, expectKind string, payload any, call func(token string) error) {
	t.Helper()
	require.Equal(t, codes.InvalidArgument, status.Code(call("")))

	codec, err := cursor.NewCodec("test-cursor-secret-at-least-32-bytes!")
	require.NoError(t, err)
	wrong, err := codec.Encode(cursor.KindUserGuilds, payload)
	require.NoError(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(call(wrong)))

	good, err := codec.Encode(expectKind, payload)
	require.NoError(t, err)
	require.Equal(t, codes.InvalidArgument, status.Code(call(good+"x")))
}
