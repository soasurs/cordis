package push

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func generateECDSAPEM(t *testing.T) (*ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	block := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	return key, string(block)
}

func generateRSAPEM(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	block := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	return key, string(block)
}

func TestAPNSProvider(t *testing.T) {
	key, keyPEM := generateECDSAPEM(t)
	var status atomic.Int32
	var reason atomic.Value
	status.Store(http.StatusOK)
	reason.Store("")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		require.Equal(t, "/3/device/tok-123", r.URL.Path)
		require.Equal(t, "com.cordis.app", r.Header.Get("apns-topic"))
		require.Equal(t, "alert", r.Header.Get("apns-push-type"))

		auth := r.Header.Get("authorization")
		require.True(t, strings.HasPrefix(auth, "bearer "))
		rawJWT := strings.TrimPrefix(auth, "bearer ")
		parsed, err := jwt.Parse(rawJWT, func(tok *jwt.Token) (any, error) {
			require.Equal(t, "KEY123", tok.Header["kid"])
			return &key.PublicKey, nil
		})
		require.NoError(t, err)
		claims := parsed.Claims.(jwt.MapClaims)
		require.Equal(t, "TEAM123", claims["iss"])

		var payload map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&payload))
		require.Contains(t, payload, "aps")
		require.Contains(t, payload, "cordis")

		code := int(status.Load())
		w.WriteHeader(code)
		if rText := reason.Load().(string); rText != "" {
			_ = json.NewEncoder(w).Encode(map[string]string{"reason": rText})
		}
	}))
	defer srv.Close()

	provider, err := NewAPNSProvider(APNSConfig{
		TeamID:        "TEAM123",
		KeyID:         "KEY123",
		BundleID:      "com.cordis.app",
		PrivateKeyPEM: keyPEM,
		BaseURL:       srv.URL,
		HTTPClient:    srv.Client(),
	})
	require.NoError(t, err)

	notif := Notification{Title: "Alice", Body: "Hello", ChannelID: 10, GuildID: 20, MessageID: 30, Badge: 2}
	err = provider.Send(context.Background(), DeviceToken{Platform: PlatformAPNS, Token: "tok-123"}, notif)
	require.NoError(t, err)

	status.Store(http.StatusGone)
	reason.Store("Unregistered")
	err = provider.Send(context.Background(), DeviceToken{Platform: PlatformAPNS, Token: "tok-123"}, notif)
	require.ErrorIs(t, err, ErrInvalidToken)

	status.Store(http.StatusBadRequest)
	reason.Store("BadDeviceToken")
	err = provider.Send(context.Background(), DeviceToken{Platform: PlatformAPNS, Token: "tok-123"}, notif)
	require.ErrorIs(t, err, ErrInvalidToken)

	status.Store(http.StatusInternalServerError)
	reason.Store("InternalServerError")
	err = provider.Send(context.Background(), DeviceToken{Platform: PlatformAPNS, Token: "tok-123"}, notif)
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrInvalidToken))
}

func TestFCMProvider(t *testing.T) {
	rsaKey, rsaPEM := generateRSAPEM(t)
	var tokenExchanges atomic.Int32
	var sendStatus atomic.Int32
	var sendBody atomic.Value
	sendStatus.Store(http.StatusOK)
	sendBody.Store(`{"name":"projects/p/messages/1"}`)

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tokenExchanges.Add(1)
		require.NoError(t, r.ParseForm())
		assertion := r.Form.Get("assertion")
		parsed, err := jwt.Parse(assertion, func(tok *jwt.Token) (any, error) {
			return &rsaKey.PublicKey, nil
		})
		require.NoError(t, err)
		claims := parsed.Claims.(jwt.MapClaims)
		require.Equal(t, "svc@test.iam.gserviceaccount.com", claims["iss"])
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "oauth-tok-1",
			"expires_in":   3600,
		})
	}))
	defer tokenSrv.Close()

	fcmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/v1/projects/cordis-proj/messages:send", r.URL.Path)
		require.Equal(t, "Bearer oauth-tok-1", r.Header.Get("Authorization"))
		w.WriteHeader(int(sendStatus.Load()))
		_, _ = w.Write([]byte(sendBody.Load().(string)))
	}))
	defer fcmSrv.Close()

	provider, err := NewFCMProvider(FCMConfig{
		ProjectID:     "cordis-proj",
		ClientEmail:   "svc@test.iam.gserviceaccount.com",
		PrivateKeyPEM: rsaPEM,
		BaseURL:       fcmSrv.URL,
		TokenURL:      tokenSrv.URL,
		HTTPClient:    fcmSrv.Client(),
	})
	require.NoError(t, err)

	notif := Notification{Title: "Bob", Body: "Ping", ChannelID: 5}
	require.NoError(t, provider.Send(context.Background(), DeviceToken{Platform: PlatformFCM, Token: "fcm-1"}, notif))
	require.NoError(t, provider.Send(context.Background(), DeviceToken{Platform: PlatformFCM, Token: "fcm-2"}, notif))
	// Token exchange must be cached across consecutive sends.
	require.Equal(t, int32(1), tokenExchanges.Load())

	sendStatus.Store(http.StatusNotFound)
	sendBody.Store(`{"error":{"status":"NOT_FOUND","details":[{"errorCode":"UNREGISTERED"}]}}`)
	err = provider.Send(context.Background(), DeviceToken{Platform: PlatformFCM, Token: "fcm-gone"}, notif)
	require.ErrorIs(t, err, ErrInvalidToken)

	sendStatus.Store(http.StatusBadRequest)
	sendBody.Store(`{"error":{"status":"INVALID_ARGUMENT","details":[{"errorCode":"UNREGISTERED"}]}}`)
	err = provider.Send(context.Background(), DeviceToken{Platform: PlatformFCM, Token: "fcm-gone"}, notif)
	require.ErrorIs(t, err, ErrInvalidToken)
}

func TestWebPushProvider(t *testing.T) {
	key, _ := generateECDSAPEM(t)
	rawPriv, err := key.Bytes()
	require.NoError(t, err)
	rawPrivB64 := base64.RawURLEncoding.EncodeToString(rawPriv)

	var status atomic.Int32
	status.Store(http.StatusCreated)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		auth := r.Header.Get("Authorization")
		require.True(t, strings.HasPrefix(auth, "vapid t="))
		parts := strings.Split(strings.TrimPrefix(auth, "vapid "), ", ")
		require.Len(t, parts, 2)
		rawJWT := strings.TrimPrefix(parts[0], "t=")
		pubB64 := strings.TrimPrefix(parts[1], "k=")
		pubBytes, err := base64.RawURLEncoding.DecodeString(pubB64)
		require.NoError(t, err)
		require.Len(t, pubBytes, 65)
		require.Equal(t, byte(0x04), pubBytes[0])

		parsed, err := jwt.Parse(rawJWT, func(tok *jwt.Token) (any, error) {
			return &key.PublicKey, nil
		})
		require.NoError(t, err)
		claims := parsed.Claims.(jwt.MapClaims)
		require.Equal(t, "mailto:ops@cordis.local", claims["sub"])
		require.Equal(t, "3600", r.Header.Get("TTL"))
		w.WriteHeader(int(status.Load()))
	}))
	defer srv.Close()

	// Production default rejects non-HTTPS endpoints.
	strictProvider, err := NewWebPushProvider(WebPushConfig{
		Subject:    "mailto:ops@cordis.local",
		PrivateKey: rawPrivB64,
		TTLSeconds: 3600,
		HTTPClient: srv.Client(),
	})
	require.NoError(t, err)
	err = strictProvider.Send(context.Background(), DeviceToken{
		Platform:        PlatformWebPush,
		WebPushEndpoint: srv.URL + "/push/sub1",
	}, Notification{Title: "Hi"})
	require.ErrorIs(t, err, ErrInvalidToken)

	provider, err := NewWebPushProvider(WebPushConfig{
		Subject:           "mailto:ops@cordis.local",
		PrivateKey:        rawPrivB64,
		TTLSeconds:        3600,
		AllowInsecureHTTP: true,
		HTTPClient:        srv.Client(),
	})
	require.NoError(t, err)
	require.NoError(t, provider.Send(context.Background(), DeviceToken{
		Platform:        PlatformWebPush,
		WebPushEndpoint: srv.URL + "/push/sub1",
	}, Notification{Title: "Hi"}))

	status.Store(http.StatusGone)
	err = provider.Send(context.Background(), DeviceToken{
		Platform:        PlatformWebPush,
		WebPushEndpoint: srv.URL + "/push/sub1",
	}, Notification{Title: "Hi"})
	require.ErrorIs(t, err, ErrInvalidToken)
}

type fakeProvider struct {
	err   error
	calls int
}

func (f *fakeProvider) Send(_ context.Context, _ DeviceToken, _ Notification) error {
	f.calls++
	return f.err
}

func TestRouterDispatch(t *testing.T) {
	apns := &fakeProvider{}
	fcm := &fakeProvider{err: ErrInvalidToken}
	router := NewRouter(map[Platform]Provider{
		PlatformAPNS: apns,
		PlatformFCM:  fcm,
	})
	require.True(t, router.HasProvider(PlatformAPNS))
	require.False(t, router.HasProvider(PlatformWebPush))

	require.NoError(t, router.Send(context.Background(), DeviceToken{Platform: PlatformAPNS}, Notification{}))
	require.Equal(t, 1, apns.calls)

	require.ErrorIs(t, router.Send(context.Background(), DeviceToken{Platform: PlatformFCM}, Notification{}), ErrInvalidToken)
	require.Equal(t, 1, fcm.calls)

	// Unconfigured platform is non-fatal.
	require.NoError(t, router.Send(context.Background(), DeviceToken{Platform: PlatformWebPush}, Notification{}))
	router.RecordPruned(PlatformFCM)

	// Ensure now override compiles cleanly with APNSProvider.
	_ = time.Second
}
