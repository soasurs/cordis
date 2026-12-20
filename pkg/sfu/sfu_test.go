package sfu

import (
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func TestLiveKitIssuer(t *testing.T) {
	_, err := NewLiveKitIssuer(LiveKitConfig{})
	require.Error(t, err)

	issuer, err := NewLiveKitIssuer(LiveKitConfig{
		URL:       "wss://sfu.cordis.local",
		APIKey:    "devkey",
		APISecret: "super-secret-signing-key",
	})
	require.NoError(t, err)
	fixedNow := time.Unix(1700000000, 0)
	issuer.now = func() time.Time { return fixedNow }

	_, err = issuer.IssueToken(Grant{Room: "", Identity: "42"})
	require.Error(t, err)
	_, err = issuer.IssueToken(Grant{Room: "guild-1-channel-2", Identity: ""})
	require.Error(t, err)

	info, err := issuer.IssueToken(Grant{
		Room:           "guild-1-channel-2",
		Identity:       "42",
		Name:           "alice",
		CanPublish:     true,
		CanSubscribe:   true,
		CanPublishData: true,
	})
	require.NoError(t, err)
	require.Equal(t, "wss://sfu.cordis.local", info.URL)
	require.Equal(t, "guild-1-channel-2", info.Room)
	require.Equal(t, fixedNow.Add(time.Hour).UnixMilli(), info.ExpiresAt)

	parsed, err := jwt.Parse(info.Token, func(tok *jwt.Token) (any, error) {
		require.Equal(t, jwt.SigningMethodHS256, tok.Method)
		return []byte("super-secret-signing-key"), nil
	}, jwt.WithTimeFunc(func() time.Time { return fixedNow }))
	require.NoError(t, err)
	claims := parsed.Claims.(jwt.MapClaims)
	require.Equal(t, "devkey", claims["iss"])
	require.Equal(t, "42", claims["sub"])
	require.Equal(t, "alice", claims["name"])
	video, ok := claims["video"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, true, video["roomJoin"])
	require.Equal(t, "guild-1-channel-2", video["room"])
	require.Equal(t, true, video["canPublish"])
	require.Equal(t, true, video["canSubscribe"])
	require.Equal(t, true, video["canPublishData"])
}
