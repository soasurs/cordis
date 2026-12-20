package cors

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/api/v1/config"
)

func TestMiddlewarePreflightAndActualRequests(t *testing.T) {
	cfg := config.CORSConfig{
		Enabled:          true,
		AllowedOrigins:   []string{"https://app.cordis.local"},
		AllowCredentials: true,
		MaxAge:           time.Hour,
	}
	require.NoError(t, cfg.Validate())

	handler := Middleware(cfg, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// Allowed preflight returns 204 with Connect headers.
	pre := httptest.NewRequest(http.MethodOptions, "/api.v1.MessageService/CreateMessage", nil)
	pre.Header.Set("Origin", "https://app.cordis.local")
	pre.Header.Set("Access-Control-Request-Method", "POST")
	preRec := httptest.NewRecorder()
	handler.ServeHTTP(preRec, pre)
	require.Equal(t, http.StatusNoContent, preRec.Code)
	require.Equal(t, "https://app.cordis.local", preRec.Header().Get("Access-Control-Allow-Origin"))
	require.Equal(t, "true", preRec.Header().Get("Access-Control-Allow-Credentials"))
	require.Contains(t, preRec.Header().Get("Access-Control-Allow-Headers"), "Connect-Protocol-Version")
	require.Equal(t, "3600", preRec.Header().Get("Access-Control-Max-Age"))
	require.Contains(t, preRec.Header().Values("Vary"), "Origin")

	// Disallowed preflight returns 403.
	badPre := httptest.NewRequest(http.MethodOptions, "/api.v1.MessageService/CreateMessage", nil)
	badPre.Header.Set("Origin", "https://evil.example")
	badPre.Header.Set("Access-Control-Request-Method", "POST")
	badPreRec := httptest.NewRecorder()
	handler.ServeHTTP(badPreRec, badPre)
	require.Equal(t, http.StatusForbidden, badPreRec.Code)
	require.Empty(t, badPreRec.Header().Get("Access-Control-Allow-Origin"))

	// Allowed actual request includes expose headers.
	okReq := httptest.NewRequest(http.MethodPost, "/api.v1.MessageService/CreateMessage", nil)
	okReq.Header.Set("Origin", "https://app.cordis.local")
	okRec := httptest.NewRecorder()
	handler.ServeHTTP(okRec, okReq)
	require.Equal(t, http.StatusOK, okRec.Code)
	require.Equal(t, "https://app.cordis.local", okRec.Header().Get("Access-Control-Allow-Origin"))
	require.Contains(t, okRec.Header().Get("Access-Control-Expose-Headers"), "Grpc-Status")

	// Disallowed actual request passes through without ACAO header.
	badReq := httptest.NewRequest(http.MethodPost, "/api.v1.MessageService/CreateMessage", nil)
	badReq.Header.Set("Origin", "https://evil.example")
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, badReq)
	require.Equal(t, http.StatusOK, badRec.Code)
	require.Empty(t, badRec.Header().Get("Access-Control-Allow-Origin"))
}

func TestCORSConfigRejectsWildcardWithCredentials(t *testing.T) {
	cfg := config.CORSConfig{
		Enabled:          true,
		AllowedOrigins:   []string{"*"},
		AllowCredentials: true,
	}
	require.Error(t, cfg.Validate())
}
