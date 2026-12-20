package server

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
)

func TestReadyIncludesVoiceStates(t *testing.T) {
	guild := new(guildv1.Guild)
	guild.SetId(30)
	guild.SetName("Voice Guild")
	vs := new(guildv1.VoiceState)
	vs.SetGuildId(30)
	vs.SetChannelId(301)
	vs.SetUserId(42)
	vs.SetSelfMute(true)
	readyGuild := new(guildv1.ReadyGuild)
	readyGuild.SetGuild(guild)
	readyGuild.SetVoiceStates([]*guildv1.VoiceState{vs})

	sess := &logicalSession{id: "s-1", userID: 1, authSessionID: 2}
	pref := new(presencev1.UserPresencePreference)
	raw, err := marshalReady(sess, 9999, []*guildv1.ReadyGuild{readyGuild}, new(messagev1.GetUserReadyStateResponse), nil, nil, pref, "node-1")
	require.NoError(t, err)

	var decoded readyPayload
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Len(t, decoded.Guilds, 1)
	require.Len(t, decoded.Guilds[0].VoiceStates, 1)
	require.Equal(t, "301", decoded.Guilds[0].VoiceStates[0].ChannelID)
	require.Equal(t, "42", decoded.Guilds[0].VoiceStates[0].UserID)
	require.True(t, decoded.Guilds[0].VoiceStates[0].SelfMute)
}

func TestDispatchVoiceStateVisibilityAndMasking(t *testing.T) {
	srv := newTestServer()
	srv.svcCtx.GuildClient = &visibilityGuild{response: readyVisibilityResponse(
		readyVisibility(30, 1, 301), // viewer can see public voice 301, NOT private voice 999
	)}
	identify := new(sessionv1.Identify)
	identify.SetToken("token")
	sess, err := srv.identify(t.Context(), "conn-1", "gw-1", "gen-1", identify)
	require.NoError(t, err)
	defer srv.removeSession(t.Context(), sess)

	send := func(key int64, payload string) int32 {
		env := new(sessionv1.EventEnvelope)
		env.SetType(realtime.EventVoiceStateUpdated)
		env.SetJsonPayload(payload)
		env.SetIdempotencyKey(key)
		req := new(sessionv1.DispatchGuildEventRequest)
		req.SetGuildId(30)
		req.SetEvent(env)
		resp, callErr := srv.DispatchGuildEvent(t.Context(), req)
		require.NoError(t, callErr)
		return resp.GetDelivered()
	}

	// Join in visible channel 301 is delivered.
	require.Equal(t, int32(1), send(2001, `{"guild_id":"30","channel_id":"301","user_id":"99"}`))

	// Join in hidden channel 999 is dropped for non-target viewer.
	require.Equal(t, int32(0), send(2002, `{"guild_id":"30","channel_id":"999","user_id":"99"}`))

	// Event targeting the viewer themselves is always delivered.
	require.Equal(t, int32(1), send(2003, `{"guild_id":"30","channel_id":"999","user_id":"1001"}`))

	// Move from visible 301 -> hidden 999 delivers masked payload with empty channel_id.
	require.Equal(t, int32(1), send(2004, `{"guild_id":"30","channel_id":"999","previous_channel_id":"301","user_id":"99"}`))

	var lastMasked map[string]any
	for _, ev := range sess.replay {
		var m map[string]any
		if json.Unmarshal([]byte(ev.frame.GetJsonPayload()), &m) == nil && m["previous_channel_id"] == "301" {
			lastMasked = m
		}
	}
	require.NotNil(t, lastMasked)
	require.Equal(t, "", lastMasked["channel_id"])
}
