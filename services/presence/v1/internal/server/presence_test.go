package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	sn "github.com/bwmarrin/snowflake"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	"github.com/soasurs/cordis/services/presence/v1/config"
	"github.com/soasurs/cordis/services/presence/v1/internal/store"
	"github.com/soasurs/cordis/services/presence/v1/internal/svc"
)

func TestRegisterUserSession(t *testing.T) {
	server, fake := newTestServer()

	req := new(presencev1.RegisterUserSessionRequest)
	req.SetUserId(1001)
	req.SetSessionId("sess-a")
	req.SetGatewayId("gw-a")
	req.SetGeneration("gen-1")
	req.SetDeviceType("desktop")
	req.SetInitialStatus(presencev1.PresenceStatus_PRESENCE_STATUS_DND)
	req.SetClientState(presencev1.ClientState_CLIENT_STATE_BACKGROUND)

	resp, err := server.RegisterUserSession(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_DND, resp.GetPresence().GetStatus())
	require.Equal(t, store.UserSession{
		UserID:      1001,
		SessionID:   "sess-a",
		GatewayID:   "gw-a",
		Generation:  "gen-1",
		DeviceType:  "desktop",
		ClientState: store.ClientStateBackground,
	}, fake.upsertedSession)
	require.Equal(t, store.PresenceStatusDND, fake.preference.Status)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_DND, resp.GetPreference().GetStatus())
}

func TestRegisterUserSessionPreservesExistingPreference(t *testing.T) {
	server, fake := newTestServer()
	fake.preference = &store.UserPresencePreference{
		UserID: 1001, Status: store.PresenceStatusDND, Version: 100,
	}

	req := new(presencev1.RegisterUserSessionRequest)
	req.SetUserId(1001)
	req.SetSessionId("sess-a")
	req.SetGatewayId("gw-a")
	req.SetGeneration("gen-1")
	req.SetInitialStatus(presencev1.PresenceStatus_PRESENCE_STATUS_ONLINE)
	req.SetClientState(presencev1.ClientState_CLIENT_STATE_FOREGROUND)

	resp, err := server.RegisterUserSession(t.Context(), req)

	require.NoError(t, err)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_DND, resp.GetPreference().GetStatus())
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_DND, resp.GetPresence().GetStatus())
	require.Equal(t, store.PresenceStatusDND, fake.preference.Status)
}

func TestRefreshUserSessions(t *testing.T) {
	server, fake := newTestServer()
	fake.missingSessionIDs = []string{"sess-b"}
	req := new(presencev1.RefreshUserSessionsRequest)
	items := make([]*presencev1.RefreshUserSessionRequest, 0, 2)
	for _, sessionID := range []string{"sess-a", "sess-b"} {
		item := new(presencev1.RefreshUserSessionRequest)
		item.SetUserId(1001)
		item.SetSessionId(sessionID)
		item.SetGatewayId("gw-a")
		item.SetGeneration("gen-1")
		item.SetClientState(presencev1.ClientState_CLIENT_STATE_FOREGROUND)
		items = append(items, item)
	}
	req.SetSessions(items)

	resp, err := server.RefreshUserSessions(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []string{"sess-b"}, resp.GetMissingSessionIds())
	require.Len(t, fake.refreshedSessions, 2)
}

func TestRegisterUserSessionValidation(t *testing.T) {
	server, _ := newTestServer()

	_, err := server.RegisterUserSession(t.Context(), new(presencev1.RegisterUserSessionRequest))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPresenceMutationsRejectInvalidEnums(t *testing.T) {
	server, _ := newTestServer()

	register := new(presencev1.RegisterUserSessionRequest)
	register.SetUserId(1001)
	register.SetSessionId("sess-a")
	register.SetGatewayId("gw-a")
	register.SetGeneration("gen-1")
	register.SetInitialStatus(presencev1.PresenceStatus_PRESENCE_STATUS_OFFLINE)
	register.SetClientState(presencev1.ClientState_CLIENT_STATE_FOREGROUND)
	_, err := server.RegisterUserSession(t.Context(), register)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	refresh := new(presencev1.RefreshUserSessionRequest)
	refresh.SetUserId(1001)
	refresh.SetSessionId("sess-a")
	refresh.SetGatewayId("gw-a")
	refresh.SetGeneration("gen-1")
	refresh.SetClientState(presencev1.ClientState_CLIENT_STATE_UNSPECIFIED)
	_, err = server.RefreshUserSession(t.Context(), refresh)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	batch := new(presencev1.RefreshUserSessionsRequest)
	batch.SetSessions([]*presencev1.RefreshUserSessionRequest{refresh})
	_, err = server.RefreshUserSessions(t.Context(), batch)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	update := new(presencev1.UpdateUserPresenceRequest)
	update.SetUserId(1001)
	update.SetSessionId("sess-a")
	update.SetStatus(presencev1.PresenceStatus(99))
	update.SetClientState(presencev1.ClientState_CLIENT_STATE_FOREGROUND)
	_, err = server.UpdateUserPresence(t.Context(), update)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestUpdateUserPresence(t *testing.T) {
	server, fake := newTestServer()

	req := new(presencev1.UpdateUserPresenceRequest)
	req.SetUserId(1001)
	req.SetSessionId("sess-a")
	req.SetStatus(presencev1.PresenceStatus_PRESENCE_STATUS_IDLE)
	req.SetClientState(presencev1.ClientState_CLIENT_STATE_BACKGROUND)

	resp, err := server.UpdateUserPresence(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_IDLE, resp.GetPresence().GetStatus())
	require.Equal(t, store.UserSession{
		UserID:      1001,
		SessionID:   "sess-a",
		ClientState: store.ClientStateBackground,
	}, fake.updatedSession)
	require.Equal(t, store.PresenceStatusIdle, fake.preference.Status)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_IDLE, resp.GetPreference().GetStatus())
}

func TestUpdateUserPresenceInvisibleHidesAllLiveSessions(t *testing.T) {
	server, fake := newTestServer()
	fake.preference = &store.UserPresencePreference{
		UserID: 1001, Status: store.PresenceStatusOnline, Version: 100,
	}
	fake.snapshot = &store.UserPresence{
		UserID: 1001, Status: store.PresenceStatusOnline, Version: 200,
	}
	fake.presences = []store.UserPresence{{
		UserID: 1001, Status: store.PresenceStatusOnline,
		Sessions: []store.UserSession{
			{UserID: 1001, SessionID: "sess-a"},
			{UserID: 1001, SessionID: "sess-b"},
		},
	}}

	req := new(presencev1.UpdateUserPresenceRequest)
	req.SetUserId(1001)
	req.SetSessionId("sess-a")
	req.SetStatus(presencev1.PresenceStatus_PRESENCE_STATUS_INVISIBLE)

	resp, err := server.UpdateUserPresence(t.Context(), req)

	require.NoError(t, err)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_INVISIBLE, resp.GetPreference().GetStatus())
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_OFFLINE, resp.GetPresence().GetStatus())
	require.Len(t, resp.GetPresence().GetSessions(), 2)
}

func TestRemoveUserSession(t *testing.T) {
	server, fake := newTestServer()

	req := new(presencev1.RemoveUserSessionRequest)
	req.SetUserId(1001)
	req.SetSessionId("sess-a")

	resp, err := server.RemoveUserSession(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Equal(t, int64(1001), fake.removedUserID)
	require.Equal(t, "sess-a", fake.removedSessionID)
}

func TestResolveUsersPresence(t *testing.T) {
	server, fake := newTestServer()
	fake.presences = []store.UserPresence{
		{
			UserID:     1001,
			Status:     store.PresenceStatusOnline,
			LastSeenAt: 123,
			Sessions: []store.UserSession{
				{
					UserID:      1001,
					SessionID:   "sess-a",
					GatewayID:   "gw-a",
					Generation:  "gen-1",
					DeviceType:  "desktop",
					ClientState: store.ClientStateForeground,
					LastSeenAt:  123,
					ExpiresAt:   456,
				},
			},
		},
		{UserID: 1002, Status: store.PresenceStatusOffline},
	}

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001, 1002})

	resp, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, []int64{1001, 1002}, fake.resolvedBatches[0])
	require.Len(t, resp.GetPresences(), 2)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_ONLINE, resp.GetPresences()[0].GetStatus())
	require.Len(t, resp.GetPresences()[0].GetSessions(), 1)
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_OFFLINE, resp.GetPresences()[1].GetStatus())
	require.Positive(t, resp.GetPresences()[0].GetVersion())
	require.Positive(t, resp.GetPresences()[1].GetVersion())
}

func TestResolveUsersPresenceKeepsVersionUntilAggregateChanges(t *testing.T) {
	server, fake := newTestServer()
	fake.presences = []store.UserPresence{{UserID: 1001, Status: store.PresenceStatusOnline, LastSeenAt: 123}}

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001})
	first, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	firstVersion := first.GetPresences()[0].GetVersion()
	require.Positive(t, firstVersion)

	second, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, firstVersion, second.GetPresences()[0].GetVersion())

	fake.presences = []store.UserPresence{{UserID: 1001, Status: store.PresenceStatusOffline}}
	third, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	require.Greater(t, third.GetPresences()[0].GetVersion(), firstVersion)
	require.Equal(t, int64(123), third.GetPresences()[0].GetLastSeenAt())
}

func TestResolveUsersPresencePersistsOfflineTombstone(t *testing.T) {
	server, fake := newTestServer()

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001})
	resp, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)

	require.NotNil(t, fake.snapshot)
	require.Equal(t, store.PresenceStatusOffline, fake.snapshot.Status)
	require.Equal(t, resp.GetPresences()[0].GetVersion(), fake.snapshot.Version)
}

func TestResolveUsersPresenceKeepsVersionMonotonicAcrossNodes(t *testing.T) {
	server, fake := newTestServer()
	fake.snapshot = &store.UserPresence{
		UserID: 1001, Status: store.PresenceStatusOffline, Version: 1 << 62,
	}
	fake.presences = []store.UserPresence{{UserID: 1001, Status: store.PresenceStatusOnline}}

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001})
	resp, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, int64(1<<62)+1, resp.GetPresences()[0].GetVersion())
}

func TestStoreErrorPropagates(t *testing.T) {
	server, fake := newTestServer()
	fake.err = errors.New("redis unavailable")

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001})

	_, err := server.ResolveUsersPresence(t.Context(), req)
	require.ErrorIs(t, err, fake.err)
}

func TestResolveUsersPresenceFastPathSkipsMutationLock(t *testing.T) {
	server, fake := newTestServer()
	fake.snapshots = map[int64]store.UserPresence{
		1001: {UserID: 1001, Status: store.PresenceStatusOnline, LastSeenAt: 100, Version: 11},
		1002: {UserID: 1002, Status: store.PresenceStatusOffline, LastSeenAt: 200, Version: 22},
	}
	fake.presences = []store.UserPresence{
		{
			UserID: 1001, Status: store.PresenceStatusOnline, LastSeenAt: 500,
			Sessions: []store.UserSession{{UserID: 1001, SessionID: "s1"}},
		},
		{UserID: 1002, Status: store.PresenceStatusOffline},
	}

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001, 1002, 1001})
	resp, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	require.Zero(t, fake.mutationLockCalls.Load())
	require.Len(t, resp.GetPresences(), 3)
	require.Equal(t, int64(11), resp.GetPresences()[0].GetVersion())
	require.Equal(t, int64(500), resp.GetPresences()[0].GetLastSeenAt())
	require.Len(t, resp.GetPresences()[0].GetSessions(), 1)
	require.Equal(t, int64(22), resp.GetPresences()[1].GetVersion())
	require.Equal(t, int64(200), resp.GetPresences()[1].GetLastSeenAt())
	require.Equal(t, int64(1001), resp.GetPresences()[2].GetUserId())
	require.Equal(t, int64(11), resp.GetPresences()[2].GetVersion())
}

func TestResolveUsersPresenceReconcilesOnlyMismatchedUsers(t *testing.T) {
	server, fake := newTestServer()
	fake.snapshots = map[int64]store.UserPresence{
		1001: {UserID: 1001, Status: store.PresenceStatusOnline, LastSeenAt: 100, Version: 11},
		1002: {UserID: 1002, Status: store.PresenceStatusOnline, LastSeenAt: 150, Version: 22},
	}
	fake.presences = []store.UserPresence{
		{UserID: 1001, Status: store.PresenceStatusOnline, LastSeenAt: 100},
		{UserID: 1002, Status: store.PresenceStatusOffline},
		{UserID: 1003, Status: store.PresenceStatusIdle, LastSeenAt: 300},
	}

	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds([]int64{1001, 1002, 1003})
	resp, err := server.ResolveUsersPresence(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, int64(2), fake.mutationLockCalls.Load())
	require.Len(t, resp.GetPresences(), 3)
	require.Equal(t, int64(1001), resp.GetPresences()[0].GetUserId())
	require.Equal(t, int64(11), resp.GetPresences()[0].GetVersion())
	require.Equal(t, int64(1002), resp.GetPresences()[1].GetUserId())
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_OFFLINE, resp.GetPresences()[1].GetStatus())
	require.Greater(t, resp.GetPresences()[1].GetVersion(), int64(22))
	require.Equal(t, int64(150), resp.GetPresences()[1].GetLastSeenAt())
	require.Equal(t, int64(1003), resp.GetPresences()[2].GetUserId())
	require.Equal(t, presencev1.PresenceStatus_PRESENCE_STATUS_IDLE, resp.GetPresences()[2].GetStatus())
	require.Positive(t, resp.GetPresences()[2].GetVersion())
}

func newTestServer() (presencev1.PresenceServiceServer, *fakeStore) {
	fake := &fakeStore{}
	svcCtx := svc.NewServiceContextWithDependencies(config.Config{}, svc.Dependencies{Store: fake, Snowflake: newTestSnowflake()})
	return New(svcCtx), fake
}

func newTestSnowflake() *sn.Node {
	node, err := sn.NewNode(1)
	if err != nil {
		panic(err)
	}
	return node
}

type fakeStore struct {
	err               error
	mutationMu        sync.Mutex
	dataMu            sync.Mutex
	mutationLockCalls atomic.Int64

	upsertedSession  store.UserSession
	updatedSession   store.UserSession
	removedUserID    int64
	removedSessionID string
	resolvedUserIDs  []int64
	resolvedBatches  [][]int64
	presences        []store.UserPresence
	// presenceSequence, when non-empty, feeds successive ResolveUsersPresence
	// calls before falling back to presences.
	presenceSequence  [][]store.UserPresence
	missingSessionIDs []string
	refreshedSessions []store.UserSession
	preference        *store.UserPresencePreference
	snapshot          *store.UserPresence
	snapshots         map[int64]store.UserPresence
}

func (s *fakeStore) WithUserMutation(ctx context.Context, _ int64, fn func(context.Context) error) error {
	s.mutationLockCalls.Add(1)
	s.mutationMu.Lock()
	defer s.mutationMu.Unlock()
	return fn(ctx)
}

func (s *fakeStore) UpsertUserSession(_ context.Context, session store.UserSession) (store.UserPresence, error) {
	if s.err != nil {
		return store.UserPresence{}, s.err
	}
	s.upsertedSession = session
	status := store.PresenceStatusOffline
	if s.preference != nil && s.preference.Status != store.PresenceStatusInvisible {
		status = s.preference.Status
	}
	return store.UserPresence{
		UserID: session.UserID,
		Status: status,
		Sessions: []store.UserSession{
			session,
		},
	}, nil
}

func (s *fakeStore) RefreshUserSessions(_ context.Context, sessions []store.UserSession) ([]string, error) {
	if s.err != nil {
		return nil, s.err
	}
	s.refreshedSessions = append([]store.UserSession(nil), sessions...)
	return append([]string(nil), s.missingSessionIDs...), nil
}

func (s *fakeStore) UpdateUserSession(_ context.Context, session store.UserSession) (store.UserPresence, error) {
	if s.err != nil {
		return store.UserPresence{}, s.err
	}
	s.updatedSession = session
	status := store.PresenceStatusOffline
	if s.preference != nil && s.preference.Status != store.PresenceStatusInvisible {
		status = s.preference.Status
	}
	s.presences = []store.UserPresence{{UserID: session.UserID, Status: status}}
	return store.UserPresence{
		UserID: session.UserID,
		Status: status,
		Sessions: []store.UserSession{
			session,
		},
	}, nil
}

func (s *fakeStore) GetUserPresencePreference(
	_ context.Context,
	userID int64,
) (store.UserPresencePreference, bool, error) {
	if s.err != nil {
		return store.UserPresencePreference{}, false, s.err
	}
	if s.preference == nil || s.preference.UserID != userID {
		return store.UserPresencePreference{}, false, nil
	}
	return *s.preference, true, nil
}

func (s *fakeStore) SaveUserPresencePreference(
	_ context.Context,
	preference store.UserPresencePreference,
) error {
	if s.err != nil {
		return s.err
	}
	value := preference
	s.preference = &value
	for i := range s.presences {
		if len(s.presences[i].Sessions) == 0 {
			continue
		}
		if preference.Status == store.PresenceStatusInvisible {
			s.presences[i].Status = store.PresenceStatusOffline
		} else {
			s.presences[i].Status = preference.Status
		}
	}
	return nil
}

func (s *fakeStore) RemoveUserSession(_ context.Context, userID int64, sessionID string) error {
	if s.err != nil {
		return s.err
	}
	s.removedUserID = userID
	s.removedSessionID = sessionID
	return nil
}

func (s *fakeStore) ResolveUsersPresence(_ context.Context, userIDs []int64) ([]store.UserPresence, error) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	s.resolvedUserIDs = append(s.resolvedUserIDs, userIDs...)
	s.resolvedBatches = append(s.resolvedBatches, append([]int64(nil), userIDs...))
	if len(s.presenceSequence) > 0 {
		next := s.presenceSequence[0]
		s.presenceSequence = s.presenceSequence[1:]
		return next, nil
	}
	byUserID := make(map[int64]store.UserPresence, len(s.presences))
	for _, presence := range s.presences {
		byUserID[presence.UserID] = presence
	}
	result := make([]store.UserPresence, 0, len(userIDs))
	for _, userID := range userIDs {
		presence, ok := byUserID[userID]
		if !ok {
			presence = store.UserPresence{UserID: userID, Status: store.PresenceStatusOffline}
		}
		result = append(result, presence)
	}
	return result, nil
}

func (s *fakeStore) GetUserPresenceSnapshot(_ context.Context, userID int64) (store.UserPresence, bool, error) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	if s.err != nil {
		return store.UserPresence{}, false, s.err
	}
	if s.snapshot != nil && s.snapshot.UserID == userID {
		return *s.snapshot, true, nil
	}
	if snapshot, ok := s.snapshots[userID]; ok {
		return snapshot, true, nil
	}
	return store.UserPresence{}, false, nil
}

func (s *fakeStore) GetUserPresenceSnapshots(_ context.Context, userIDs []int64) (map[int64]store.UserPresence, error) {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	result := make(map[int64]store.UserPresence, len(userIDs))
	for _, userID := range userIDs {
		if s.snapshot != nil && s.snapshot.UserID == userID {
			result[userID] = *s.snapshot
			continue
		}
		if snapshot, ok := s.snapshots[userID]; ok {
			result[userID] = snapshot
		}
	}
	return result, nil
}

func (s *fakeStore) SaveUserPresenceSnapshot(_ context.Context, presence store.UserPresence) error {
	s.dataMu.Lock()
	defer s.dataMu.Unlock()
	if s.err != nil {
		return s.err
	}
	snapshot := presence
	snapshot.Sessions = nil
	s.snapshot = &snapshot
	if s.snapshots == nil {
		s.snapshots = make(map[int64]store.UserPresence)
	}
	s.snapshots[presence.UserID] = snapshot
	return nil
}
