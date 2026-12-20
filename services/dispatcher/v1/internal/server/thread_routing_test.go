package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/services/dispatcher/v1/internal/discovery"
)

type staticNodesResolver struct {
	nodes []discovery.Node
}

func (r staticNodesResolver) Resolve(_ context.Context, _ discovery.RouteKind, _ int64) ([]discovery.Node, error) {
	return r.nodes, nil
}

func TestDispatchThreadAndBulkDeleteEventsSetVisibilityChannelID(t *testing.T) {
	session := &captureSessionClient{}
	resolver := staticNodesResolver{
		nodes: []discovery.Node{{ID: "s1", Generation: "g1", RPCAddress: "127.0.0.1:9001"}},
	}
	srv := &Server{
		resolver: resolver,
		clients:  map[string]sessionv1.SessionServiceClient{"127.0.0.1:9001": session},
	}

	threadEvt := []byte(`{"t":"` + realtime.EventThreadCreated + `","d":{"id":"901","guild_id":"8001","channel_id":"901","parent_channel_id":"7001"},"idempotency_key":"10"}`)
	permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: threadEvt})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Len(t, session.guildMessageReqs, 1)
	require.Equal(t, int64(8001), session.guildMessageReqs[0].GetGuildId())
	require.Equal(t, int64(901), session.guildMessageReqs[0].GetChannelId())
	require.Equal(t, int64(7001), session.guildMessageReqs[0].GetVisibilityChannelId())

	bulkEvt := []byte(`{"t":"` + realtime.EventMessageDeletedBulk + `","d":{"guild_id":"8001","channel_id":"901","parent_channel_id":"7001","message_ids":["1","2"]},"idempotency_key":"11"}`)
	permanent, err = srv.dispatchRecord(t.Context(), &kgo.Record{Value: bulkEvt})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Len(t, session.guildMessageReqs, 2)
	require.Equal(t, int64(901), session.guildMessageReqs[1].GetChannelId())
	require.Equal(t, int64(7001), session.guildMessageReqs[1].GetVisibilityChannelId())
}
