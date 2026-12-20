package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
)

func TestDispatchGuildMessageEventUsesVisibilityChannelIDAndPerThreadWatermark(t *testing.T) {
	server := newTestServer()
	server.svcCtx.GuildClient = &visibilityGuild{response: readyVisibilityResponse(
		readyVisibility(30, 1, 301),
	)}
	identify := new(sessionv1.Identify)
	identify.SetToken("token")
	sess, err := server.identify(t.Context(), "conn-1", "gw-1", "gen-1", identify)
	require.NoError(t, err)
	defer server.removeSession(t.Context(), sess)

	// Thread 901 belongs to visible parent channel 301.
	send := func(channelID, visChannelID, key, seq int64, eventType string) int32 {
		env := new(sessionv1.EventEnvelope)
		env.SetType(eventType)
		env.SetJsonPayload(`{"id":"1"}`)
		env.SetIdempotencyKey(key)
		env.SetStreamSequence(seq)
		req := new(sessionv1.DispatchGuildMessageEventRequest)
		req.SetGuildId(30)
		req.SetChannelId(channelID)
		if visChannelID > 0 {
			req.SetVisibilityChannelId(visChannelID)
		}
		req.SetEvent(env)
		resp, callErr := server.DispatchGuildMessageEvent(t.Context(), req)
		require.NoError(t, callErr)
		return resp.GetDelivered()
	}

	// Thread event delivered when visibility_channel_id=301 is visible.
	require.Equal(t, int32(1), send(901, 301, 1001, 5, realtime.EventThreadCreated))
	require.Equal(t, int32(1), send(901, 301, 1002, 6, realtime.EventMessageCreated))
	// Parent channel 301 has its own independent watermark (seq=1 is still accepted).
	require.Equal(t, int32(1), send(301, 0, 1003, 1, realtime.EventMessageDeletedBulk))
	// Hidden parent channel 999 drops the thread event.
	require.Equal(t, int32(0), send(902, 999, 1004, 1, realtime.EventThreadCreated))
}
