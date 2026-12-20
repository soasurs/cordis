package server

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/services/gateway/v1/config"
	"github.com/soasurs/cordis/services/gateway/v1/internal/svc"
)

type countingCloser struct {
	closed atomic.Int64
	err    error
}

func (c *countingCloser) Close() error {
	c.closed.Add(1)
	return c.err
}

type stubSessionClient struct {
	sessionv1.SessionServiceClient
	id int
}

func TestSessionClientPoolRoundRobinsAndBoundsDials(t *testing.T) {
	var dials atomic.Int64
	closers := make([]*countingCloser, 0, 2)
	pool := newSessionClientPool(2, func(address string) (sessionv1.SessionServiceClient, io.Closer, error) {
		require.Equal(t, "127.0.0.1:3006", address)
		id := int(dials.Add(1))
		closer := &countingCloser{}
		closers = append(closers, closer)
		return stubSessionClient{id: id}, closer, nil
	})

	counts := make(map[int]int)
	for range 10 {
		client, err := pool.Client("127.0.0.1:3006")
		require.NoError(t, err)
		stub := client.(stubSessionClient)
		counts[stub.id]++
	}
	require.Equal(t, int64(2), dials.Load())
	require.Equal(t, map[int]int{1: 5, 2: 5}, counts)

	require.NoError(t, pool.Close())
	for _, closer := range closers {
		require.Equal(t, int64(1), closer.closed.Load())
	}

	_, err := pool.Client("127.0.0.1:3006")
	require.Error(t, err)
}

func TestSessionClientPoolCleansUpOnPartialDialFailure(t *testing.T) {
	var dials atomic.Int64
	firstCloser := &countingCloser{}
	pool := newSessionClientPool(3, func(string) (sessionv1.SessionServiceClient, io.Closer, error) {
		n := dials.Add(1)
		if n == 1 {
			return stubSessionClient{id: 1}, firstCloser, nil
		}
		if n == 2 {
			return nil, nil, errors.New("dial failed")
		}
		return stubSessionClient{id: int(n)}, &countingCloser{}, nil
	})

	_, err := pool.Client("127.0.0.1:3006")
	require.ErrorContains(t, err, "dial failed")
	require.Equal(t, int64(1), firstCloser.closed.Load())

	_, err = pool.Client("127.0.0.1:3006")
	require.NoError(t, err)
	require.Equal(t, int64(5), dials.Load())
	require.NoError(t, pool.Close())
}

type stallFirstSessionServer struct {
	sessionv1.UnimplementedSessionServiceServer
	calls atomic.Int64
}

func (s *stallFirstSessionServer) Connect(stream sessionv1.SessionService_ConnectServer) error {
	call := s.calls.Add(1)
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if call == 1 {
		// Stall until the client cancels only this stream.
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	ready := new(sessionv1.ConnectResponse)
	ready.SetOpcode(opDispatch)
	ready.SetSequence(1)
	ready.SetType(eventReady)
	ready.SetJsonPayload(`{"session_id":"sess-ok"}`)
	ready.SetSessionId("sess-ok")
	ready.SetBindingEpoch(1)
	if err := stream.Send(ready); err != nil {
		return err
	}
	_ = first
	for {
		frame, err := stream.Recv()
		if err != nil {
			return err
		}
		if frame.GetDetach() != nil {
			return nil
		}
	}
}

func TestSharedPooledConnectionSurvivesClientTimeoutAndDisconnect(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	sessionv1.RegisterSessionServiceServer(grpcServer, &stallFirstSessionServer{})
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	t.Cleanup(grpcServer.Stop)

	var dials atomic.Int64
	var pooledCloser *countingCloser
	pool := newSessionClientPool(1, func(address string) (sessionv1.SessionServiceClient, io.Closer, error) {
		dials.Add(1)
		client, closer, err := defaultSessionDial(address)
		if err != nil {
			return nil, nil, err
		}
		pooledCloser = &countingCloser{}
		return client, multiCloser{closer, pooledCloser}, nil
	})
	svcCtx := svc.NewServiceContextWithDependencies(config.Config{
		Name:     "gateway.test",
		ListenOn: "127.0.0.1:8081",
		Gateway: config.GatewayConfig{
			WebSocketPath:          "/ws",
			HeartbeatIntervalMs:    50,
			IdentifyTimeoutSeconds: 1,
			SessionPoolSizePerNode: 1,
		},
	}, svc.Dependencies{
		Resolver: fakeResolver{address: listener.Addr().String()},
	})
	gateway := newServerWithPool(svcCtx, newGRPCCheckpointSender(pool), pool)

	// Client 1 stalls during IDENTIFY and times out; this must not close the shared conn.
	conn1, reader1 := connectWebSocket(t, gateway, "/ws")
	_ = readEnvelope(t, reader1)
	writeClientText(t, conn1, `{"op":2,"d":{"token":"token-1"}}`)
	errFrame := readEnvelope(t, reader1)
	require.Equal(t, opError, errFrame.Op)
	_ = conn1.Close()

	// Client 2 reuses the exact same pooled gRPC connection and completes IDENTIFY + heartbeat.
	conn2, reader2 := connectWebSocket(t, gateway, "/ws")
	defer conn2.Close()
	_ = readEnvelope(t, reader2)
	writeClientText(t, conn2, `{"op":2,"d":{"token":"token-2"}}`)
	ready := readEnvelope(t, reader2)
	require.Equal(t, opDispatch, ready.Op)
	require.Equal(t, eventReady, ready.T)
	require.Equal(t, uint64(1), ready.S)

	time.Sleep(gateway.svcCtx.Cfg.Gateway.HeartbeatMinimumInterval())
	writeClientText(t, conn2, `{"op":1,"d":1}`)
	ack := readEnvelope(t, reader2)
	require.Equal(t, opHeartbeatAck, ack.Op)

	require.Equal(t, int64(1), dials.Load())
	require.Equal(t, int64(0), pooledCloser.closed.Load())

	require.NoError(t, gateway.Close())
	require.Equal(t, int64(1), pooledCloser.closed.Load())
}

type multiCloser []io.Closer

func (m multiCloser) Close() error {
	var errs []error
	for _, c := range m {
		if err := c.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close: %w", err))
		}
	}
	return errors.Join(errs...)
}
