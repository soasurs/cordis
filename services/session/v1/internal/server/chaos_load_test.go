package server

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
)

type outageVisibilityGuild struct {
	*visibilityGuild
	failVisibility atomic.Bool
}

func (g *outageVisibilityGuild) GetUserGuildChannelVisibility(
	ctx context.Context,
	req *guildv1.GetUserGuildChannelVisibilityRequest,
	opts ...grpc.CallOption,
) (*guildv1.GetUserGuildChannelVisibilityResponse, error) {
	if g.failVisibility.Load() {
		return nil, status.Error(codes.Unavailable, "guild service down")
	}
	return g.visibilityGuild.GetUserGuildChannelVisibility(ctx, req, opts...)
}

func TestSessionGuildVisibilityOutageFailClosedChaos(t *testing.T) {
	srv := newTestServer()
	guildClient := &outageVisibilityGuild{
		visibilityGuild: &visibilityGuild{response: readyVisibilityResponse(
			readyVisibility(30, 1, 301),
		)},
	}
	srv.svcCtx.GuildClient = guildClient

	identify := new(sessionv1.Identify)
	identify.SetToken("token")
	sess, err := srv.identify(t.Context(), "conn-1", "gw-1", "gen-1", identify)
	require.NoError(t, err)
	defer srv.removeSession(t.Context(), sess)

	// Invalidate visibility and simulate Guild service outage.
	srv.invalidateGuildVisibility(30, 1001, 2)
	guildClient.failVisibility.Store(true)

	// Guild message event must fail closed (0 delivered) and emit session.reconcile.
	msgEnv := new(sessionv1.EventEnvelope)
	msgEnv.SetType(realtime.EventMessageCreated)
	msgEnv.SetJsonPayload(`{"id":"1"}`)
	msgEnv.SetIdempotencyKey(5001)
	msgEnv.SetStreamSequence(1)
	msgReq := new(sessionv1.DispatchGuildMessageEventRequest)
	msgReq.SetGuildId(30)
	msgReq.SetChannelId(301)
	msgReq.SetEvent(msgEnv)
	msgResp, err := srv.DispatchGuildMessageEvent(t.Context(), msgReq)
	require.NoError(t, err)
	require.Equal(t, int32(0), msgResp.GetDelivered())

	// Voice event for another member must also fail closed during outage.
	voiceEnv := new(sessionv1.EventEnvelope)
	voiceEnv.SetType(realtime.EventVoiceStateUpdated)
	voiceEnv.SetJsonPayload(`{"guild_id":"30","channel_id":"301","user_id":"99"}`)
	voiceEnv.SetIdempotencyKey(5002)
	voiceReq := new(sessionv1.DispatchGuildEventRequest)
	voiceReq.SetGuildId(30)
	voiceReq.SetEvent(voiceEnv)
	voiceResp, err := srv.DispatchGuildEvent(t.Context(), voiceReq)
	require.NoError(t, err)
	require.Equal(t, int32(0), voiceResp.GetDelivered())

	reconcileCount := 0
	for _, ev := range sess.replay {
		if ev.frame.GetType() == realtime.GatewayEventReconcile {
			reconcileCount++
		}
		require.NotEqual(t, realtime.EventMessageCreated, ev.frame.GetType())
		require.NotEqual(t, realtime.EventVoiceStateUpdated, ev.frame.GetType())
	}
	require.Equal(t, 1, reconcileCount, "reconcile should be deduplicated per outage window")
}

func TestSessionConcurrentDispatchAttachDetachDrainStorm(t *testing.T) {
	srv := newTestServer()
	srv.svcCtx.GuildClient = &visibilityGuild{response: readyVisibilityResponse(
		readyVisibility(30, 1, 301),
	)}

	const sessionCount = 30
	sessions := make([]*logicalSession, 0, sessionCount)
	for i := range sessionCount {
		identify := new(sessionv1.Identify)
		identify.SetToken("token")
		sess, err := srv.identify(t.Context(), fmt.Sprintf("conn-%d", i), "gw-1", "gen-1", identify)
		require.NoError(t, err)
		sessions = append(sessions, sess)
	}

	var wg sync.WaitGroup
	// Concurrent event dispatch storm.
	wg.Go(func() {
		for i := range 150 {
			env := new(sessionv1.EventEnvelope)
			if i%2 == 0 {
				env.SetType(realtime.EventVoiceStateUpdated)
				env.SetJsonPayload(`{"guild_id":"30","channel_id":"301","user_id":"99"}`)
			} else {
				env.SetType(realtime.EventGuildUpdated)
				env.SetJsonPayload(`{"id":"30","guild_id":"30"}`)
			}
			env.SetIdempotencyKey(int64(7000 + i))
			req := new(sessionv1.DispatchGuildEventRequest)
			req.SetGuildId(30)
			req.SetEvent(env)
			_, _ = srv.DispatchGuildEvent(t.Context(), req)
		}
	})

	// Concurrent attach/detach churn.
	wg.Go(func() {
		for range 30 {
			srv.attachGuildUser(30, 1001, 2)
			srv.detachGuildUser(30, 1001)
		}
	})

	// Concurrent session teardown.
	for i := range sessionCount / 2 {
		sess := sessions[i]
		wg.Go(func() {
			srv.removeSession(t.Context(), sess)
		})
	}

	wg.Wait()

	// Clean up remaining sessions and assert zero leaked visibility refs.
	for i := sessionCount / 2; i < sessionCount; i++ {
		srv.removeSession(t.Context(), sessions[i])
	}
	srv.visibilityMu.RLock()
	_, leaked := srv.visibilityUsers[1001]
	srv.visibilityMu.RUnlock()
	require.False(t, leaked, "all visibility references must be released after session teardown")
}
