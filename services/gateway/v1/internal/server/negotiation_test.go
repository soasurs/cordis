package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/gateway/v1/config"
	"github.com/soasurs/cordis/services/gateway/v1/internal/svc"
)

func TestNegotiateGatewayParams(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/?v=1&encoding=json&compress=permessage-deflate", nil)
	req.Header.Set("Sec-WebSocket-Extensions", "permessage-deflate; client_max_window_bits")
	v, enc, comp, mode, err := negotiateGatewayParams(req, true)
	require.NoError(t, err)
	require.Equal(t, 1, v)
	require.Equal(t, "json", enc)
	require.Equal(t, "permessage-deflate", comp)
	require.Equal(t, websocket.CompressionNoContextTakeover, mode)

	// Missing Sec-WebSocket-Extensions header downgrades cleanly to none.
	_, _, comp, mode, err = negotiateGatewayParams(httptest.NewRequest(http.MethodGet, "/?compress=permessage-deflate", nil), true)
	require.NoError(t, err)
	require.Equal(t, "none", comp)
	require.Equal(t, websocket.CompressionDisabled, mode)

	disabledReq := httptest.NewRequest(http.MethodGet, "/?compress=permessage-deflate", nil)
	disabledReq.Header.Set("Sec-WebSocket-Extensions", "permessage-deflate")
	_, _, comp, mode, err = negotiateGatewayParams(disabledReq, false)
	require.NoError(t, err)
	require.Equal(t, "none", comp)
	require.Equal(t, websocket.CompressionDisabled, mode)

	for _, rawURL := range []string{"/?v=2", "/?encoding=etf", "/?compress=zstd"} {
		_, _, _, _, err = negotiateGatewayParams(httptest.NewRequest(http.MethodGet, rawURL, nil), true)
		require.Error(t, err, rawURL)
	}
}

func TestWebSocketCompressionNegotiationAndHelloFields(t *testing.T) {
	gateway := New(svc.NewServiceContextWithDependencies(config.Config{
		Name:     "gateway.test",
		ListenOn: "127.0.0.1:8081",
		Gateway: config.GatewayConfig{
			WebSocketPath:             "/ws",
			HeartbeatIntervalMs:       50,
			IdentifyTimeoutSeconds:    1,
			CompressionThresholdBytes: 128,
		},
	}, svc.Dependencies{
		Resolver:      fakeResolver{address: "127.0.0.1:9999"},
		SocketLimiter: &gatewayFakeSocketLimiter{allowed: true},
	}))
	ts := httptest.NewServer(gateway.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/ws?v=99")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws?v=1&encoding=json&compress=permessage-deflate"
	conn, _, err := websocket.Dial(t.Context(), wsURL, &websocket.DialOptions{
		CompressionMode: websocket.CompressionNoContextTakeover,
	})
	require.NoError(t, err)
	defer func() { _ = conn.CloseNow() }()

	_, data, err := conn.Read(t.Context())
	require.NoError(t, err)
	var env envelope
	require.NoError(t, json.Unmarshal(data, &env))
	require.Equal(t, opHello, env.Op)
	var hello helloData
	require.NoError(t, json.Unmarshal(env.D, &hello))
	require.Equal(t, 1, hello.ProtocolVersion)
	require.Equal(t, "json", hello.Encoding)
	require.Equal(t, "permessage-deflate", hello.Compression)
}
