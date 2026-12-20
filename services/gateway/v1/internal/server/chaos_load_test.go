package server

import (
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/socketlimit"
	"github.com/soasurs/cordis/services/gateway/v1/config"
	"github.com/soasurs/cordis/services/gateway/v1/internal/svc"
)

type countingSocketLimiter struct {
	allow    atomic.Bool
	active   atomic.Int64
	acquired atomic.Int64
	released atomic.Int64
	ready    atomic.Int64
}

func newCountingSocketLimiter(allow bool) *countingSocketLimiter {
	l := &countingSocketLimiter{}
	l.allow.Store(allow)
	return l
}

func (l *countingSocketLimiter) Acquire(
	_ string,
	_, _, _ int64,
) (socketlimit.LeaseHandle, bool) {
	if !l.allow.Load() {
		return nil, false
	}
	l.acquired.Add(1)
	l.active.Add(1)
	return &countingLease{limiter: l}, true
}

type countingLease struct {
	limiter  *countingSocketLimiter
	released atomic.Bool
}

func (l *countingLease) MarkReady() {
	l.limiter.ready.Add(1)
}

func (l *countingLease) Release() {
	if l.released.CompareAndSwap(false, true) {
		l.limiter.active.Add(-1)
		l.limiter.released.Add(1)
	}
}

func TestGatewayConcurrentWebSocketBurstLoad(t *testing.T) {
	sessionAddress := startFakeSessionServer(t)
	limiter := newCountingSocketLimiter(true)
	gateway := New(svc.NewServiceContextWithDependencies(config.Config{
		Name:     "gateway.load",
		ListenOn: "127.0.0.1:0",
		Gateway: config.GatewayConfig{
			WebSocketPath:          "/ws",
			HeartbeatIntervalMs:    50,
			IdentifyTimeoutSeconds: 2,
		},
	}, svc.Dependencies{
		Resolver:      fakeResolver{address: sessionAddress},
		SocketLimiter: limiter,
	}))

	const clientCount = 50
	var wg sync.WaitGroup
	errs := make(chan error, clientCount)
	wg.Add(clientCount)
	for range clientCount {
		go func() {
			defer wg.Done()
			conn, reader := connectWebSocket(t, gateway, "/ws")
			defer conn.Close()

			hello := readEnvelope(t, reader)
			if hello.Op != opHello || hello.T != eventHello {
				errs <- assertErr("unexpected hello")
				return
			}
			writeClientText(t, conn, `{"op":2,"d":{"token":"access-token","device_type":"desktop"}}`)
			ready := readEnvelope(t, reader)
			if ready.Op != opDispatch || ready.T != eventReady {
				errs <- assertErr("unexpected ready")
				return
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int64(clientCount), limiter.acquired.Load())
	require.Eventually(t, func() bool {
		return limiter.active.Load() == 0
	}, 2*time.Second, 10*time.Millisecond)
}

func TestGatewaySessionDisconnectChaos(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	sessionv1.RegisterSessionServiceServer(grpcServer, fakeSessionServer{name: "chaos"})
	go func() { _ = grpcServer.Serve(lis) }()

	limiter := newCountingSocketLimiter(true)
	gateway := New(svc.NewServiceContextWithDependencies(config.Config{
		Name:     "gateway.chaos",
		ListenOn: "127.0.0.1:0",
		Gateway: config.GatewayConfig{
			WebSocketPath:          "/ws",
			HeartbeatIntervalMs:    100,
			IdentifyTimeoutSeconds: 2,
		},
	}, svc.Dependencies{
		Resolver:      fakeResolver{address: lis.Addr().String()},
		SocketLimiter: limiter,
	}))

	conn, reader := connectWebSocket(t, gateway, "/ws")
	defer conn.Close()
	hello := readEnvelope(t, reader)
	require.Equal(t, opHello, hello.Op)

	writeClientText(t, conn, `{"op":2,"d":{"token":"access-token","device_type":"desktop"}}`)
	ready := readEnvelope(t, reader)
	require.Equal(t, eventReady, ready.T)

	// Abruptly terminate the upstream Session server.
	grpcServer.Stop()
	_ = lis.Close()

	require.Eventually(t, func() bool {
		return limiter.active.Load() == 0
	}, 3*time.Second, 10*time.Millisecond)
}

func TestGatewaySocketLimiterSaturationChaos(t *testing.T) {
	sessionAddress := startFakeSessionServer(t)
	limiter := newCountingSocketLimiter(false)
	gateway := New(svc.NewServiceContextWithDependencies(config.Config{
		Name:     "gateway.limiter-chaos",
		ListenOn: "127.0.0.1:0",
		Gateway: config.GatewayConfig{
			WebSocketPath:          "/ws",
			HeartbeatIntervalMs:    100,
			IdentifyTimeoutSeconds: 2,
		},
	}, svc.Dependencies{
		Resolver:      fakeResolver{address: sessionAddress},
		SocketLimiter: limiter,
	}))

	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	rec := httptest.NewRecorder()

	gateway.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusTooManyRequests, rec.Code)
	require.Equal(t, int64(0), limiter.active.Load())
}

type chaosErr string

func (e chaosErr) Error() string { return string(e) }

func assertErr(msg string) error { return chaosErr(msg) }
