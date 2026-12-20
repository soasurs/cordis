package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/clientip"
	"github.com/soasurs/cordis/pkg/observability"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/pkg/socketlimit"
	"github.com/soasurs/cordis/services/gateway/v1/internal/svc"
	gatewayratelimit "github.com/soasurs/cordis/services/gateway/v1/ratelimit"
)

const (
	eventHello        = realtime.GatewayEventHello
	eventReady        = realtime.GatewayEventReady
	eventResumed      = realtime.GatewayEventResumed
	eventHeartbeatAck = realtime.GatewayEventHeartbeatAck
	eventError        = realtime.GatewayEventError
)

type sessionStream interface {
	Send(*sessionv1.ConnectRequest) error
	Recv() (*sessionv1.ConnectResponse, error)
	CloseSend() error
}

// Server accepts gateway WebSocket connections, tracks client heartbeats and
// connection checkpoints, and forwards gateway frames to Session nodes.
type Server struct {
	svcCtx          *svc.ServiceContext
	gatewayID       string
	generation      string
	checkpoints     *checkpointManager
	checkpointClose io.Closer
	sessionPoolMu   sync.RWMutex
	sessionPool     *sessionClientPool
	tracer          trace.Tracer

	connectionsMu sync.Mutex
	connections   map[*client]struct{}
	connectionsWG sync.WaitGroup
	draining      bool
	drainDone     chan struct{}
}

type client struct {
	server               *Server
	ws                   *websocket.Conn
	cancel               context.CancelFunc
	connectionID         string
	stream               sessionStream
	streamCancel         context.CancelFunc
	sourceScope          clientip.Scope
	socketLease          socketlimit.LeaseHandle
	eventWindow          time.Time
	eventCount           int
	writeMu              sync.Mutex
	heartbeatMu          sync.Mutex
	lastHeartbeat        time.Time
	highestSequence      uint64
	acknowledgedSequence uint64
	sessionID            string
	bindingEpoch         uint64
	sessionAddress       string
	protocolVersion      int
	encoding             string
	compression          string
}

// New creates a Gateway Server backed by the given service context and a pooled
// gRPC checkpoint sender.
func New(svcCtx *svc.ServiceContext) *Server {
	creds, err := svcCtx.Cfg.GRPCTLS.ClientTransportCredentials()
	if err != nil {
		panic(err)
	}
	pool := newSessionClientPool(svcCtx.Cfg.Gateway.SessionPoolSize(), newSessionDialer(creds))
	return newServerWithPool(svcCtx, newGRPCCheckpointSender(pool), pool)
}

func newServerWithPool(svcCtx *svc.ServiceContext, sender checkpointSender, pool *sessionClientPool) *Server {
	gatewayID, generation := randomID("gw"), randomID("gen")
	server := &Server{
		svcCtx: svcCtx, gatewayID: gatewayID, generation: generation,
		sessionPool: pool,
		tracer:      otel.Tracer(observability.GatewayInstrumentationName),
		connections: make(map[*client]struct{}),
		drainDone:   make(chan struct{}),
	}
	server.checkpoints = newCheckpointManager(
		sender, gatewayID, generation,
		svcCtx.Cfg.Gateway.CheckpointInterval(), svcCtx.Cfg.Gateway.CheckpointLimit(),
	)
	if closer, ok := sender.(io.Closer); ok {
		server.checkpointClose = closer
	}
	return server
}

func (s *Server) sessionClient(address string) (sessionv1.SessionServiceClient, error) {
	s.sessionPoolMu.RLock()
	pool := s.sessionPool
	s.sessionPoolMu.RUnlock()
	if pool != nil {
		return pool.Client(address)
	}
	s.sessionPoolMu.Lock()
	if s.sessionPool == nil {
		poolSize := defaultSessionPoolSize
		if s.svcCtx != nil {
			poolSize = s.svcCtx.Cfg.Gateway.SessionPoolSize()
		}
		s.sessionPool = newSessionClientPool(poolSize, nil)
	}
	pool = s.sessionPool
	s.sessionPoolMu.Unlock()
	return pool.Client(address)
}

// StartBackground runs the server's background checkpoint task until ctx is
// canceled.
func (s *Server) StartBackground(ctx context.Context) {
	go s.checkpoints.run(ctx)
}

// Close releases the checkpoint sender and pooled Session gRPC connections.
func (s *Server) Close() error {
	var errs []error
	if s.checkpointClose != nil {
		errs = append(errs, s.checkpointClose.Close())
	}
	s.sessionPoolMu.Lock()
	pool := s.sessionPool
	s.sessionPool = nil
	s.sessionPoolMu.Unlock()
	if pool != nil {
		errs = append(errs, pool.Close())
	}
	return errors.Join(errs...)
}

// Drain rejects new WebSocket upgrades, asks active clients to reconnect, and
// waits for their handlers to release Session streams.
func (s *Server) Drain(ctx context.Context) error {
	s.connectionsMu.Lock()
	if s.drainDone == nil {
		s.drainDone = make(chan struct{})
	}
	if s.draining {
		done := s.drainDone
		s.connectionsMu.Unlock()
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	s.draining = true
	connections := make([]*client, 0, len(s.connections))
	for connection := range s.connections {
		connections = append(connections, connection)
	}
	done := s.drainDone
	s.connectionsMu.Unlock()

	for _, connection := range connections {
		go func() {
			_ = connection.ws.Close(websocket.StatusServiceRestart, "gateway draining")
		}()
	}
	go func() {
		s.connectionsWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		for _, connection := range connections {
			if connection.cancel != nil {
				connection.cancel()
			}
			_ = connection.ws.CloseNow()
		}
		select {
		case <-done:
		case <-time.After(time.Second):
		}
		return ctx.Err()
	}
}

// Handler returns an HTTP handler serving the configured WebSocket route.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	route := s.svcCtx.Cfg.Gateway.WebSocketRoute()
	if route == "/" {
		route = "/{$}"
	}
	mux.HandleFunc(http.MethodGet+" "+route, s.handleWebSocket)
	return mux
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	if !s.beginConnection() {
		http.Error(w, "gateway is draining", http.StatusServiceUnavailable)
		return
	}
	defer s.connectionsWG.Done()
	clientAddr, err := s.svcCtx.ClientIPResolver.Resolve(r.RemoteAddr, r.Header)
	if err != nil {
		http.Error(w, "invalid client address", http.StatusBadRequest)
		return
	}
	sourceScope := clientip.SourceScope(clientAddr)
	if !s.takeHTTPRateLimit(w, r,
		gatewayratelimit.PolicyForFamily(gatewayratelimit.PolicyUpgradeIP, sourceScope.Family),
		sourceScope.Key(),
	) {
		return
	}
	var lease socketlimit.LeaseHandle
	if s.svcCtx.SocketLimiter != nil {
		scopeLimit := s.svcCtx.Cfg.Gateway.IPv6PendingHandshakeLimit()
		if sourceScope.Family == clientip.FamilyIPv4 {
			scopeLimit = s.svcCtx.Cfg.Gateway.IPv4PendingHandshakeLimit()
		}
		var allowed bool
		lease, allowed = s.svcCtx.SocketLimiter.Acquire(
			sourceScope.Key(),
			s.svcCtx.Cfg.Gateway.ConnectionLimit(),
			s.svcCtx.Cfg.Gateway.PendingHandshakeLimit(),
			scopeLimit,
		)
		if !allowed {
			http.Error(w, "websocket capacity exceeded", http.StatusTooManyRequests)
			return
		}
		defer lease.Release()
	}
	protocolVersion, encoding, compression, compressionMode, err := negotiateGatewayParams(r, s.svcCtx.Cfg.Gateway.CompressionEnabled())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	acceptOptions := &websocket.AcceptOptions{
		CompressionMode: compressionMode,
		OriginPatterns:  s.svcCtx.Cfg.Gateway.OriginPatterns,
	}
	if compressionMode != websocket.CompressionDisabled {
		acceptOptions.CompressionThreshold = s.svcCtx.Cfg.Gateway.CompressionThreshold()
	}
	ws, err := websocket.Accept(w, r, acceptOptions)
	if err != nil {
		return
	}
	ws.SetReadLimit(s.svcCtx.Cfg.Gateway.MessageLimit())

	requestCtx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	ctx, cancel := context.WithCancel(requestCtx)
	defer cancel()
	c := &client{
		server:          s,
		ws:              ws,
		cancel:          cancel,
		connectionID:    randomID("conn"),
		sourceScope:     sourceScope,
		socketLease:     lease,
		protocolVersion: protocolVersion,
		encoding:        encoding,
		compression:     compression,
	}
	if !s.trackConnection(c) {
		_ = ws.Close(websocket.StatusServiceRestart, "gateway draining")
		return
	}
	defer s.untrackConnection(c)
	c.run(ctx)
}

func (s *Server) beginConnection() bool {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if s.draining {
		return false
	}
	s.connectionsWG.Add(1)
	return true
}

func (s *Server) trackConnection(connection *client) bool {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if s.draining {
		return false
	}
	if s.connections == nil {
		s.connections = make(map[*client]struct{})
	}
	s.connections[connection] = struct{}{}
	return true
}

func (s *Server) untrackConnection(connection *client) {
	s.connectionsMu.Lock()
	delete(s.connections, connection)
	s.connectionsMu.Unlock()
}

func (s *Server) takeHTTPRateLimit(w http.ResponseWriter, r *http.Request, policy, key string) bool {
	if s.svcCtx.RateLimiter == nil {
		return true
	}
	decision, err := s.svcCtx.RateLimiter.Take(r.Context(), policy, key, 1)
	if err != nil {
		http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
		return false
	}
	if decision.Allowed {
		return true
	}
	if decision.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(max(int64(decision.RetryAfter/time.Second), 1), 10))
	}
	http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
	return false
}

func negotiateGatewayParams(r *http.Request, compressionEnabled bool) (version int, encoding, compression string, mode websocket.CompressionMode, err error) {
	q := r.URL.Query()
	switch q.Get("v") {
	case "", "1":
		version = 1
	default:
		return 0, "", "", websocket.CompressionDisabled, errors.New("unsupported gateway protocol version")
	}
	switch q.Get("encoding") {
	case "", "json":
		encoding = "json"
	default:
		return 0, "", "", websocket.CompressionDisabled, errors.New("unsupported gateway encoding")
	}
	switch q.Get("compress") {
	case "", "none":
		compression = "none"
		mode = websocket.CompressionDisabled
	case "permessage-deflate":
		if compressionEnabled && strings.Contains(strings.ToLower(r.Header.Get("Sec-WebSocket-Extensions")), "permessage-deflate") {
			compression = "permessage-deflate"
			mode = websocket.CompressionNoContextTakeover
		} else {
			compression = "none"
			mode = websocket.CompressionDisabled
		}
	default:
		return 0, "", "", websocket.CompressionDisabled, errors.New("unsupported gateway compression")
	}
	return version, encoding, compression, mode, nil
}

func randomID(prefix string) string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return prefix + "-" + time.Now().Format("20060102150405.000000000")
	}
	return prefix + "-" + hex.EncodeToString(value[:])
}
