package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/services/dispatcher/v1/config"
	"github.com/soasurs/cordis/services/dispatcher/v1/internal/discovery"
)

func TestNewRejectsDuplicateKafkaIsolationKeys(t *testing.T) {
	t.Run("topic", func(t *testing.T) {
		cfg := config.Config{Kafka: config.KafkaConfig{
			Seeds:        []string{"127.0.0.1:9092"},
			GuildTopic:   "duplicate",
			MessageTopic: "duplicate",
		}}
		require.PanicsWithValue(t, "dispatcher kafka topics must be unique", func() {
			New(cfg, nil, nil, nil, nil)
		})
	})

	t.Run("consumer group", func(t *testing.T) {
		cfg := config.Config{Kafka: config.KafkaConfig{
			Seeds:                []string{"127.0.0.1:9092"},
			GuildConsumerGroup:   "duplicate",
			MessageConsumerGroup: "duplicate",
		}}
		require.PanicsWithValue(t, "dispatcher kafka consumer groups must be unique", func() {
			New(cfg, nil, nil, nil, nil)
		})
	})
}

func TestDispatchRecordRoutesGuildMessageByGuild(t *testing.T) {
	resolver := &fakeResolver{}
	server := &Server{resolver: resolver}
	value := []byte(`{"t":"` + realtime.EventMessageCreated + `","d":{"id":"1","guild_id":"8001","channel_id":"7001"},"idempotency_key":"1"}`)
	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Equal(t, discovery.RouteGuild, resolver.kind)
	require.Equal(t, int64(8001), resolver.id)
}

func TestDispatchRecordRoutesDmMessageByRecipient(t *testing.T) {
	resolver := &fakeResolver{}
	server := &Server{resolver: resolver}
	value := []byte(`{"t":"` + realtime.EventMessageCreated + `","d":{"id":"1","channel_id":"7001","user_id":"1001"},"idempotency_key":"2"}`)
	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Equal(t, discovery.RouteUser, resolver.kind)
	require.Equal(t, int64(1001), resolver.id)
}

func TestDispatchRecordRoutesReadUpdateByUser(t *testing.T) {
	resolver := &fakeResolver{}
	server := &Server{resolver: resolver}
	value := []byte(`{"t":"` + realtime.EventMessageReadUpdated + `","d":{"user_id":"1001","channel_id":"7001","last_read_message_id":"8001"},"idempotency_key":"3"}`)
	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Equal(t, discovery.RouteUser, resolver.kind)
	require.Equal(t, int64(1001), resolver.id)
}

func TestDispatchRecordRoutesPresencePreferenceOnlyToUser(t *testing.T) {
	resolver := &fakeResolver{}
	server := &Server{resolver: resolver}
	value := []byte(`{"t":"` + realtime.EventPresencePreferenceUpdated +
		`","d":{"user_id":"1001","status":"idle","version":"4"},"idempotency_key":"4"}`)

	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})

	require.NoError(t, err)
	require.False(t, permanent)
	require.Equal(t, discovery.RouteUser, resolver.kind)
	require.Equal(t, int64(1001), resolver.id)
}

func TestDispatchRecordRejectsMessageWithoutAggregateRoute(t *testing.T) {
	server := &Server{resolver: &fakeResolver{}}
	value := []byte(`{"t":"` + realtime.EventMessageCreated + `","d":{"id":"1","channel_id":"7001"},"idempotency_key":"4"}`)
	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})
	require.Error(t, err)
	require.True(t, permanent)
}

func TestDispatchRecordAcceptsStringGuildIDs(t *testing.T) {
	resolver := &fakeResolver{}
	server := &Server{resolver: resolver}
	value := []byte(`{"t":"` + realtime.EventGuildUpdated + `","d":{"id":"8001"},"idempotency_key":"5"}`)
	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Equal(t, discovery.RouteGuild, resolver.kind)
	require.Equal(t, int64(8001), resolver.id)
}

func TestDispatchRecordRejectsUnderscoreEventName(t *testing.T) {
	server := &Server{resolver: &fakeResolver{}}
	value := []byte(`{"t":"message_created","d":{"id":"1","channel_id":"7001"},"idempotency_key":"6"}`)
	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})
	require.Error(t, err)
	require.True(t, permanent)
}

type captureSessionClient struct {
	sessionv1.SessionServiceClient
	guildReqs        []*sessionv1.DispatchGuildEventRequest
	guildMessageReqs []*sessionv1.DispatchGuildMessageEventRequest
	userReqs         []*sessionv1.DispatchUserEventRequest
	err              error
}

func (c *captureSessionClient) DispatchGuildEvent(_ context.Context, req *sessionv1.DispatchGuildEventRequest, _ ...grpc.CallOption) (*sessionv1.DispatchGuildEventResponse, error) {
	c.guildReqs = append(c.guildReqs, req)
	return new(sessionv1.DispatchGuildEventResponse), c.err
}

func (c *captureSessionClient) DispatchGuildMessageEvent(_ context.Context, req *sessionv1.DispatchGuildMessageEventRequest, _ ...grpc.CallOption) (*sessionv1.DispatchGuildMessageEventResponse, error) {
	c.guildMessageReqs = append(c.guildMessageReqs, req)
	return new(sessionv1.DispatchGuildMessageEventResponse), c.err
}

func (c *captureSessionClient) DispatchUserEvent(_ context.Context, req *sessionv1.DispatchUserEventRequest, _ ...grpc.CallOption) (*sessionv1.DispatchUserEventResponse, error) {
	c.userReqs = append(c.userReqs, req)
	return new(sessionv1.DispatchUserEventResponse), c.err
}

type staticNodeResolver struct {
	kind  discovery.RouteKind
	id    int64
	nodes []discovery.Node
}

func (r *staticNodeResolver) Resolve(_ context.Context, kind discovery.RouteKind, id int64) ([]discovery.Node, error) {
	r.kind = kind
	r.id = id
	return r.nodes, nil
}

func TestDispatchRecordRoutesReactionsPinsAndNotificationSettings(t *testing.T) {
	tests := []struct {
		name      string
		eventType string
		data      string
		wantKind  discovery.RouteKind
		wantID    int64
		isGuild   bool
	}{
		{
			name:      "guild reaction added",
			eventType: realtime.EventMessageReactionAdded,
			data:      `{"guild_id":"8001","channel_id":"7001","message_id":"100","actor_user_id":"10","emoji":"👍","count":1}`,
			wantKind:  discovery.RouteGuild,
			wantID:    8001,
			isGuild:   true,
		},
		{
			name:      "dm reaction removed",
			eventType: realtime.EventMessageReactionRemoved,
			data:      `{"user_id":"1001","channel_id":"7001","message_id":"100","actor_user_id":"2002","emoji":"👍","count":0}`,
			wantKind:  discovery.RouteUser,
			wantID:    1001,
		},
		{
			name:      "guild message pinned",
			eventType: realtime.EventMessagePinned,
			data:      `{"guild_id":"8001","channel_id":"7001","message_id":"100","pinned_by_user_id":"10","pinned_at":1}`,
			wantKind:  discovery.RouteGuild,
			wantID:    8001,
			isGuild:   true,
		},
		{
			name:      "dm message unpinned",
			eventType: realtime.EventMessageUnpinned,
			data:      `{"user_id":"1001","channel_id":"7001","message_id":"100"}`,
			wantKind:  discovery.RouteUser,
			wantID:    1001,
		},
		{
			name:      "notification setting updated",
			eventType: realtime.EventNotificationSettingUpdated,
			data:      `{"user_id":"1001","scope_type":1,"target_id":"8001","muted":true}`,
			wantKind:  discovery.RouteUser,
			wantID:    1001,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &captureSessionClient{}
			resolver := &staticNodeResolver{nodes: []discovery.Node{{ID: "s1", RPCAddress: "addr-1"}}}
			srv := &Server{
				resolver: resolver,
				clients:  map[string]sessionv1.SessionServiceClient{"addr-1": client},
			}
			value := fmt.Appendf(nil, `{"t":"%s","d":%s,"idempotency_key":"10"}`, tt.eventType, tt.data)
			permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: value})
			require.NoError(t, err)
			require.False(t, permanent)
			require.Equal(t, tt.wantKind, resolver.kind)
			require.Equal(t, tt.wantID, resolver.id)
			if tt.isGuild {
				require.Len(t, client.guildMessageReqs, 1)
				require.False(t, client.guildMessageReqs[0].GetEvent().GetEphemeral())
			} else {
				require.Len(t, client.userReqs, 1)
				require.False(t, client.userReqs[0].GetEvent().GetEphemeral())
			}
		})
	}

	// Missing user_id on notification.setting.updated is permanent error
	srv := &Server{resolver: &fakeResolver{}}
	permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{
		Value: []byte(`{"t":"` + realtime.EventNotificationSettingUpdated + `","d":{"scope_type":1,"target_id":"8001"},"idempotency_key":"10"}`),
	})
	require.Error(t, err)
	require.True(t, permanent)
}

func TestDispatchRecordTypingStartedIsEphemeralAndDropsOnError(t *testing.T) {
	t.Run("guild typing sets ephemeral", func(t *testing.T) {
		client := &captureSessionClient{}
		resolver := &staticNodeResolver{nodes: []discovery.Node{{ID: "s1", RPCAddress: "addr-1"}}}
		srv := &Server{resolver: resolver, clients: map[string]sessionv1.SessionServiceClient{"addr-1": client}}
		value := []byte(`{"t":"` + realtime.EventTypingStarted + `","d":{"guild_id":"8001","channel_id":"7001","actor_user_id":"10"},"idempotency_key":"11"}`)
		permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: value})
		require.NoError(t, err)
		require.False(t, permanent)
		require.Equal(t, discovery.RouteGuild, resolver.kind)
		require.Len(t, client.guildMessageReqs, 1)
		require.True(t, client.guildMessageReqs[0].GetEvent().GetEphemeral())
	})

	t.Run("dm typing sets ephemeral", func(t *testing.T) {
		client := &captureSessionClient{}
		resolver := &staticNodeResolver{nodes: []discovery.Node{{ID: "s1", RPCAddress: "addr-1"}}}
		srv := &Server{resolver: resolver, clients: map[string]sessionv1.SessionServiceClient{"addr-1": client}}
		value := []byte(`{"t":"` + realtime.EventTypingStarted + `","d":{"user_id":"1001","channel_id":"7001","actor_user_id":"2002"},"idempotency_key":"12"}`)
		permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: value})
		require.NoError(t, err)
		require.False(t, permanent)
		require.Equal(t, discovery.RouteUser, resolver.kind)
		require.Len(t, client.userReqs, 1)
		require.True(t, client.userReqs[0].GetEvent().GetEphemeral())
	})

	t.Run("dispatch error is dropped without retry", func(t *testing.T) {
		client := &captureSessionClient{err: errors.New("session unavailable")}
		resolver := &staticNodeResolver{nodes: []discovery.Node{{ID: "s1", RPCAddress: "addr-1"}}}
		srv := &Server{resolver: resolver, clients: map[string]sessionv1.SessionServiceClient{"addr-1": client}}
		value := []byte(`{"t":"` + realtime.EventTypingStarted + `","d":{"guild_id":"8001","channel_id":"7001","actor_user_id":"10"},"idempotency_key":"13"}`)
		permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: value})
		require.NoError(t, err)
		require.False(t, permanent)
	})
}

func TestDispatchRecordRejectsInvalidIdempotencyKey(t *testing.T) {
	server := &Server{resolver: &fakeResolver{}}
	values := []string{"", "abc", "0", "-1", "+1", "01", "999999999999999999999999"}
	for _, value := range values {
		t.Run(value, func(t *testing.T) {
			recordValue := []byte(`{"t":"` + realtime.EventMessageCreated + `","d":{"id":"1","guild_id":"8001","channel_id":"7001"},"idempotency_key":"` + value + `"}`)
			permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: recordValue})

			require.EqualError(t, err, "invalid idempotency key")
			require.True(t, permanent)
		})
	}
}

func TestDispatchRecordRoutesProfileAudience(t *testing.T) {
	resolver := newCollectingResolver()
	server := &Server{
		resolver: resolver,
		userClient: staticRelationshipClient{relationships: []relationshipValue{
			{targetID: 2001, relationshipType: userv1.RelationshipType_RELATIONSHIP_TYPE_FRIEND},
			{targetID: 2002, relationshipType: userv1.RelationshipType_RELATIONSHIP_TYPE_INCOMING},
			{targetID: 2003, relationshipType: userv1.RelationshipType_RELATIONSHIP_TYPE_BLOCKED},
		}},
		guildClient:   staticGuildClient{guildIDs: []int64{8001, 8001, 8002}},
		messageClient: staticMessageClient{recipientIDs: []int64{2001, 3001}},
	}
	value := []byte(`{"t":"` + realtime.EventUserProfileUpdated + `","d":{"user_id":"1001","username":"user"},"idempotency_key":"7"}`)

	permanent, err := server.dispatchRecord(t.Context(), &kgo.Record{Value: value})

	require.NoError(t, err)
	require.False(t, permanent)
	require.ElementsMatch(t, []string{
		"guilds:8001",
		"guilds:8002",
		"users:1001",
		"users:2001",
		"users:2002",
		"users:3001",
	}, resolver.routes())
}

func TestEventConstantsUseDotSeparator(t *testing.T) {
	require.Equal(t, "message.created", realtime.EventMessageCreated)
	require.Equal(t, "message.read.updated", realtime.EventMessageReadUpdated)
	require.Equal(t, "user.profile.updated", realtime.EventUserProfileUpdated)
}

func TestDispatchPresenceSchedulesUserAlongsideGuilds(t *testing.T) {
	resolver := &blockingGuildResolver{userStarted: make(chan struct{})}
	server := &Server{resolver: resolver, userClient: emptyRelationshipClient{}}
	routing := eventRouting{GuildIDs: make([]eventID, 0, presenceDispatchConcurrency+1)}
	for guildID := 1; guildID <= presenceDispatchConcurrency+1; guildID++ {
		routing.GuildIDs = append(routing.GuildIDs, eventID(guildID))
	}
	done := make(chan error, 1)
	go func() {
		done <- server.dispatchPresence(t.Context(), 1001, eventEnvelope{Type: realtime.EventPresenceUpdated}, routing, 0)
	}()

	select {
	case <-resolver.userStarted:
	case <-time.After(time.Second):
		t.Fatal("user dispatch was delayed behind the Guild concurrency limit")
	}
	require.Error(t, <-done)
}

func TestForEachNodeDispatchesConcurrentlyAndAggregatesErrors(t *testing.T) {
	stub := struct{ sessionv1.SessionServiceClient }{}
	srv := &Server{
		clients: map[string]sessionv1.SessionServiceClient{
			"node-a:3006": stub,
			"node-b:3006": stub,
		},
	}

	nodes := []discovery.Node{
		{ID: "node-a", Generation: "g1", RPCAddress: "node-a:3006"},
		{ID: "node-b", Generation: "g1", RPCAddress: "node-b:3006"},
	}

	// Barrier proves both calls run concurrently rather than serially.
	bothEntered := make(chan struct{})
	var enteredMu sync.Mutex
	entered := 0
	var callsMu sync.Mutex
	var called []sessionv1.SessionServiceClient
	sentinelErr := errors.New("node-a unavailable")
	var callIdx int

	err := srv.forEachNode(t.Context(), nodes, func(ctx context.Context, client sessionv1.SessionServiceClient) error {
		callsMu.Lock()
		myIdx := callIdx
		callIdx++
		called = append(called, client)
		callsMu.Unlock()

		enteredMu.Lock()
		entered++
		if entered == 2 {
			close(bothEntered)
		}
		enteredMu.Unlock()

		select {
		case <-bothEntered:
		case <-ctx.Done():
			return ctx.Err()
		}
		if myIdx == 0 {
			return sentinelErr
		}
		return nil
	})
	require.ErrorIs(t, err, sentinelErr)
	require.Len(t, called, 2)
}

type fakeResolver struct {
	kind discovery.RouteKind
	id   int64
}

type collectingResolver struct {
	mu     sync.Mutex
	values []string
}

func newCollectingResolver() *collectingResolver {
	return new(collectingResolver)
}

func (r *collectingResolver) Resolve(_ context.Context, kind discovery.RouteKind, id int64) ([]discovery.Node, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.values = append(r.values, fmt.Sprintf("%s:%d", kind, id))
	return nil, nil
}

func (r *collectingResolver) routes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.values...)
}

func (f *fakeResolver) Resolve(_ context.Context, kind discovery.RouteKind, id int64) ([]discovery.Node, error) {
	f.kind = kind
	f.id = id
	return nil, nil
}

type blockingGuildResolver struct {
	userStarted chan struct{}
}

func (r *blockingGuildResolver) Resolve(ctx context.Context, kind discovery.RouteKind, _ int64) ([]discovery.Node, error) {
	if kind == discovery.RouteUser {
		close(r.userStarted)
		return nil, errors.New("stop dispatch")
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

type emptyRelationshipClient struct {
	userv1.UserServiceClient
}

type relationshipValue struct {
	targetID         int64
	relationshipType userv1.RelationshipType
}

type staticRelationshipClient struct {
	userv1.UserServiceClient
	relationships []relationshipValue
}

func (c staticRelationshipClient) ListRelationships(
	_ context.Context,
	req *userv1.ListRelationshipsRequest,
	_ ...grpc.CallOption,
) (*userv1.ListRelationshipsResponse, error) {
	resp := new(userv1.ListRelationshipsResponse)
	for _, value := range c.relationships {
		relationship := new(userv1.Relationship)
		relationship.SetUserId(req.GetUserId())
		relationship.SetTargetId(value.targetID)
		relationship.SetType(value.relationshipType)
		resp.SetRelationships(append(resp.GetRelationships(), relationship))
	}
	return resp, nil
}

type staticGuildClient struct {
	guildv1.GuildServiceClient
	guildIDs []int64
}

func (c staticGuildClient) ListUserGuilds(
	context.Context,
	*guildv1.ListUserGuildsRequest,
	...grpc.CallOption,
) (*guildv1.ListUserGuildsResponse, error) {
	resp := new(guildv1.ListUserGuildsResponse)
	for _, guildID := range c.guildIDs {
		guild := new(guildv1.Guild)
		guild.SetId(guildID)
		resp.SetGuilds(append(resp.GetGuilds(), guild))
	}
	return resp, nil
}

type staticMessageClient struct {
	messagev1.MessageServiceClient
	recipientIDs []int64
}

func (c staticMessageClient) ListDmChannels(
	_ context.Context,
	req *messagev1.ListDmChannelsRequest,
	_ ...grpc.CallOption,
) (*messagev1.ListDmChannelsResponse, error) {
	resp := new(messagev1.ListDmChannelsResponse)
	for index, recipientID := range c.recipientIDs {
		channel := new(messagev1.DmChannel)
		channel.SetId(int64(index + 1))
		channel.SetUserLo(min(req.GetUserId(), recipientID))
		channel.SetUserHi(max(req.GetUserId(), recipientID))
		resp.SetChannels(append(resp.GetChannels(), channel))
	}
	return resp, nil
}

func (emptyRelationshipClient) ListRelationships(
	context.Context,
	*userv1.ListRelationshipsRequest,
	...grpc.CallOption,
) (*userv1.ListRelationshipsResponse, error) {
	return new(userv1.ListRelationshipsResponse), nil
}
