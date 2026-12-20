package server

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/session/v1/internal/store"
)

func newRouteTestServer(t *testing.T) (*Server, *fakeStore) {
	t.Helper()
	srv := newTestServer()
	return srv, srv.svcCtx.Store.(*fakeStore)
}

func TestSyncRoutesIncrementalLifecycle(t *testing.T) {
	srv, fake := newRouteTestServer(t)
	ctx := t.Context()

	user1Route := store.Route{Kind: store.RouteUser, ID: 101}
	user2Route := store.Route{Kind: store.RouteUser, ID: 102}
	guildRoute := store.Route{Kind: store.RouteGuild, ID: 201}

	sess1 := &logicalSession{id: "s1", userID: 101, guilds: map[int64]struct{}{201: {}}}
	srv.addSession(sess1, nil)
	srv.syncRoutes(ctx, sessionCandidateRoutes(sess1.userID, mapKeys(sess1.guilds)))

	require.Len(t, fake.refreshCalls, 1)
	require.ElementsMatch(t, []store.Route{user1Route, guildRoute}, fake.refreshCalls[0])
	require.Empty(t, fake.detachCalls)

	// Second user joining the same guild only publishes its own user route.
	sess2 := &logicalSession{id: "s2", userID: 102, guilds: map[int64]struct{}{201: {}}}
	srv.addSession(sess2, nil)
	srv.syncRoutes(ctx, sessionCandidateRoutes(sess2.userID, mapKeys(sess2.guilds)))

	require.Len(t, fake.refreshCalls, 2)
	require.ElementsMatch(t, []store.Route{user2Route}, fake.refreshCalls[1])
	require.Empty(t, fake.detachCalls)

	// Removing first session detaches only user1; guild route stays published.
	srv.removeSession(ctx, sess1)

	require.Len(t, fake.detachCalls, 1)
	require.ElementsMatch(t, []store.Route{user1Route}, fake.detachCalls[0])
	require.Len(t, fake.refreshCalls, 2)

	// Removing last session detaches user2 and the guild route.
	srv.removeSession(ctx, sess2)

	require.Len(t, fake.detachCalls, 2)
	require.ElementsMatch(t, []store.Route{user2Route, guildRoute}, fake.detachCalls[1])
}

func TestGuildAttachDetachSyncsOnlyAffectedGuild(t *testing.T) {
	srv, fake := newRouteTestServer(t)
	ctx := t.Context()

	user1Route := store.Route{Kind: store.RouteUser, ID: 101}
	guild1Route := store.Route{Kind: store.RouteGuild, ID: 201}
	guild2Route := store.Route{Kind: store.RouteGuild, ID: 202}

	sess1 := &logicalSession{id: "s1", userID: 101, guilds: map[int64]struct{}{201: {}}}
	srv.addSession(sess1, nil)
	srv.syncRoutes(ctx, sessionCandidateRoutes(sess1.userID, mapKeys(sess1.guilds)))
	require.Len(t, fake.refreshCalls, 1)

	// No local session for user 999 -> no route call.
	srv.attachGuildUser(202, 999, 1)
	require.Len(t, fake.refreshCalls, 1)

	// Attaching guild 202 to local user 101 only refreshes guild 202.
	srv.attachGuildUser(202, 101, 1)
	require.Len(t, fake.refreshCalls, 2)
	require.Equal(t, []store.Route{guild2Route}, fake.refreshCalls[1])

	// Detaching guild 202 when user 101 was not in another guild detaches only guild 202.
	srv.detachGuildUser(202, 101)
	require.Len(t, fake.detachCalls, 1)
	require.Equal(t, []store.Route{guild2Route}, fake.detachCalls[0])

	// Detaching a non-member is a no-op.
	srv.detachGuildUser(201, 999)
	require.Len(t, fake.detachCalls, 1)

	// Deleting guild 201 detaches only guild 201, keeping user 101.
	srv.detachGuild(201)
	require.Len(t, fake.detachCalls, 2)
	require.Equal(t, []store.Route{guild1Route}, fake.detachCalls[1])

	// Periodic refresh still renews user1 and reconciles any stale published entry.
	srv.routeMu.Lock()
	srv.publishedRoutes[guild2Route] = struct{}{}
	srv.routeMu.Unlock()

	srv.refreshAllRoutes(ctx)
	require.Len(t, fake.detachCalls, 3)
	require.Equal(t, []store.Route{guild2Route}, fake.detachCalls[2])
	require.Len(t, fake.refreshCalls, 3)
	require.Equal(t, []store.Route{user1Route}, fake.refreshCalls[2])
}
