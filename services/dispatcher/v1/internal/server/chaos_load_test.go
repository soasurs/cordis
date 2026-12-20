package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/services/dispatcher/v1/internal/discovery"
)

type threadSafeCaptureSessionClient struct {
	sessionv1.SessionServiceClient
	failNext atomic.Bool
	failAll  atomic.Bool
	err      error
	mu       sync.Mutex
	guildCnt int
	userCnt  int
}

func (c *threadSafeCaptureSessionClient) DispatchGuildEvent(
	_ context.Context,
	_ *sessionv1.DispatchGuildEventRequest,
	_ ...grpc.CallOption,
) (*sessionv1.DispatchGuildEventResponse, error) {
	if c.failAll.Load() || c.failNext.Swap(false) {
		return nil, c.err
	}
	c.mu.Lock()
	c.guildCnt++
	c.mu.Unlock()
	return new(sessionv1.DispatchGuildEventResponse), nil
}

func (c *threadSafeCaptureSessionClient) DispatchUserEvent(
	_ context.Context,
	_ *sessionv1.DispatchUserEventRequest,
	_ ...grpc.CallOption,
) (*sessionv1.DispatchUserEventResponse, error) {
	if c.failAll.Load() || c.failNext.Swap(false) {
		return nil, c.err
	}
	c.mu.Lock()
	c.userCnt++
	c.mu.Unlock()
	return new(sessionv1.DispatchUserEventResponse), nil
}

type flakyResolver struct {
	fail atomic.Bool
	err  error
	list []discovery.Node
}

func (r *flakyResolver) Resolve(_ context.Context, _ discovery.RouteKind, _ int64) ([]discovery.Node, error) {
	if r.fail.Load() {
		return nil, r.err
	}
	return r.list, nil
}

func TestDispatcherPartialSessionNodeFailureChaos(t *testing.T) {
	const nodeCount = 6
	nodes := make([]discovery.Node, 0, nodeCount)
	clients := make(map[string]sessionv1.SessionServiceClient, nodeCount)
	captures := make([]*threadSafeCaptureSessionClient, 0, nodeCount)

	for i := range nodeCount {
		addr := fmt.Sprintf("127.0.0.1:%d", 9100+i)
		nodes = append(nodes, discovery.Node{ID: fmt.Sprintf("s%d", i), Generation: "g1", RPCAddress: addr})
		c := &threadSafeCaptureSessionClient{err: errors.New("session node unavailable")}
		if i < 2 {
			c.failAll.Store(true)
		}
		clients[addr] = c
		captures = append(captures, c)
	}

	srv := &Server{
		resolver: &flakyResolver{list: nodes},
		clients:  clients,
	}

	payload := []byte(`{"t":"` + realtime.EventVoiceStateUpdated + `","d":{"guild_id":"500","channel_id":"600","user_id":"42"},"idempotency_key":"1001"}`)
	permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: payload})
	require.Error(t, err)
	require.False(t, permanent, "partial node failure must remain retryable")

	// All 4 healthy sibling nodes must still have received the event.
	for i := 2; i < nodeCount; i++ {
		captures[i].mu.Lock()
		got := captures[i].guildCnt
		captures[i].mu.Unlock()
		require.Equal(t, 1, got, "healthy node %d must receive event even when siblings fail", i)
	}
}

func TestDispatcherResolverOutageAndRecoveryChaos(t *testing.T) {
	client := &threadSafeCaptureSessionClient{}
	resolver := &flakyResolver{
		err:  errors.New("redis cluster down"),
		list: []discovery.Node{{ID: "s1", Generation: "g1", RPCAddress: "127.0.0.1:9200"}},
	}
	resolver.fail.Store(true)

	srv := &Server{
		resolver: resolver,
		clients:  map[string]sessionv1.SessionServiceClient{"127.0.0.1:9200": client},
	}

	payload := []byte(`{"t":"` + realtime.EventGuildUpdated + `","d":{"id":"500","guild_id":"500"},"idempotency_key":"1002"}`)
	permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: payload})
	require.Error(t, err)
	require.False(t, permanent, "resolver outage must be retryable")

	// Recover Redis resolver and retry the exact same event.
	resolver.fail.Store(false)
	permanent, err = srv.dispatchRecord(t.Context(), &kgo.Record{Value: payload})
	require.NoError(t, err)
	require.False(t, permanent)
	client.mu.Lock()
	defer client.mu.Unlock()
	require.Equal(t, 1, client.guildCnt)
}

func TestDispatcherConcurrentStressLoad(t *testing.T) {
	const nodeCount = 4
	const totalEvents = 200
	nodes := make([]discovery.Node, 0, nodeCount)
	clients := make(map[string]sessionv1.SessionServiceClient, nodeCount)
	captures := make([]*threadSafeCaptureSessionClient, 0, nodeCount)

	for i := range nodeCount {
		addr := fmt.Sprintf("127.0.0.1:%d", 9300+i)
		nodes = append(nodes, discovery.Node{ID: fmt.Sprintf("s%d", i), Generation: "g1", RPCAddress: addr})
		c := &threadSafeCaptureSessionClient{}
		clients[addr] = c
		captures = append(captures, c)
	}
	srv := &Server{
		resolver: &flakyResolver{list: nodes},
		clients:  clients,
	}

	var wg sync.WaitGroup
	errs := make(chan error, totalEvents)
	wg.Add(totalEvents)
	for i := range totalEvents {
		go func(idx int) {
			defer wg.Done()
			var raw []byte
			if idx%2 == 0 {
				raw = fmt.Appendf(nil, `{"t":"%s","d":{"guild_id":"500","channel_id":"600","user_id":"10"},"idempotency_key":"%d"}`, realtime.EventVoiceStateUpdated, 2000+idx)
			} else {
				raw = fmt.Appendf(nil, `{"t":"%s","d":{"user_id":"10"},"idempotency_key":"%d"}`, realtime.EventDmChannelCreated, 2000+idx)
			}
			permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: raw})
			if err != nil || permanent {
				errs <- fmt.Errorf("event %d failed: permanent=%v err=%w", idx, permanent, err)
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	for i, c := range captures {
		c.mu.Lock()
		guildCnt := c.guildCnt
		userCnt := c.userCnt
		c.mu.Unlock()
		require.Equal(t, totalEvents/2, guildCnt, "node %d guild delivery mismatch", i)
		require.Equal(t, totalEvents/2, userCnt, "node %d user delivery mismatch", i)
	}
}
