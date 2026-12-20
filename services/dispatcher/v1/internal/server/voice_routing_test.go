package server

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/services/dispatcher/v1/internal/discovery"
)

func TestDispatchVoiceStateUpdatedRoutesToGuildNodes(t *testing.T) {
	require.True(t, isCanonicalEventType(realtime.EventVoiceStateUpdated))

	session := &captureSessionClient{}
	resolver := staticNodesResolver{
		nodes: []discovery.Node{{ID: "s1", Generation: "g1", RPCAddress: "127.0.0.1:9001"}},
	}
	srv := &Server{
		resolver: resolver,
		clients:  map[string]sessionv1.SessionServiceClient{"127.0.0.1:9001": session},
	}

	// Missing guild_id is rejected as a permanent error.
	badEvt := []byte(`{"t":"` + realtime.EventVoiceStateUpdated + `","d":{"channel_id":"400","user_id":"10"},"idempotency_key":"20"}`)
	permanent, err := srv.dispatchRecord(t.Context(), &kgo.Record{Value: badEvt})
	require.Error(t, err)
	require.True(t, permanent)
	require.Empty(t, session.guildReqs)

	// Valid voice.state.updated fans out via DispatchGuildEvent.
	voiceEvt := []byte(`{"t":"` + realtime.EventVoiceStateUpdated + `","d":{"guild_id":"8001","channel_id":"400","user_id":"10"},"idempotency_key":"21"}`)
	permanent, err = srv.dispatchRecord(t.Context(), &kgo.Record{Value: voiceEvt})
	require.NoError(t, err)
	require.False(t, permanent)
	require.Len(t, session.guildReqs, 1)
	require.Equal(t, int64(8001), session.guildReqs[0].GetGuildId())
	require.Equal(t, realtime.EventVoiceStateUpdated, session.guildReqs[0].GetEvent().GetType())
}
