package server

import (
	"context"
	"math"
	"sync"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	"github.com/soasurs/cordis/services/presence/v1/internal/store"
)

const resolveReconcileConcurrency = 16

func (s *presenceServer) RegisterUserSession(ctx context.Context, req *presencev1.RegisterUserSessionRequest) (*presencev1.RegisterUserSessionResponse, error) {
	if err := validateUserSessionRequest(req.GetUserId(), req.GetSessionId(), req.GetGatewayId(), req.GetGeneration()); err != nil {
		return nil, err
	}
	clientState, err := protoClientStateToStore(req.GetClientState())
	if err != nil {
		return nil, err
	}
	initialStatus := store.PresenceStatusOnline
	if req.HasInitialStatus() {
		initialStatus, err = protoStatusToStore(req.GetInitialStatus())
		if err != nil {
			return nil, err
		}
	}

	var (
		presence   store.UserPresence
		preference store.UserPresencePreference
	)
	err = s.svcCtx.Store.WithUserMutation(ctx, req.GetUserId(), func(ctx context.Context) error {
		preference, err = s.ensureUserPresencePreference(ctx, req.GetUserId(), initialStatus)
		if err != nil {
			return err
		}
		live, err := s.svcCtx.Store.UpsertUserSession(ctx, store.UserSession{
			UserID:      req.GetUserId(),
			SessionID:   req.GetSessionId(),
			GatewayID:   req.GetGatewayId(),
			Generation:  req.GetGeneration(),
			DeviceType:  req.GetDeviceType(),
			ClientState: clientState,
		})
		if err != nil {
			return err
		}
		presence, err = s.reconcileAndPublish(ctx, req.GetUserId(), req.GetGuildIds(), live)
		return err
	})
	if err != nil {
		return nil, err
	}

	resp := new(presencev1.RegisterUserSessionResponse)
	resp.SetPresence(userPresenceToProto(presence))
	resp.SetPreference(userPresencePreferenceToProto(preference))
	return resp, nil
}

func (s *presenceServer) RefreshUserSession(ctx context.Context, req *presencev1.RefreshUserSessionRequest) (*presencev1.RefreshUserSessionResponse, error) {
	if err := validateUserSessionRequest(req.GetUserId(), req.GetSessionId(), req.GetGatewayId(), req.GetGeneration()); err != nil {
		return nil, err
	}
	clientState, err := protoClientStateToStore(req.GetClientState())
	if err != nil {
		return nil, err
	}

	var presence store.UserPresence
	err = s.svcCtx.Store.WithUserMutation(ctx, req.GetUserId(), func(ctx context.Context) error {
		if _, err := s.ensureUserPresencePreference(ctx, req.GetUserId(), store.PresenceStatusOnline); err != nil {
			return err
		}
		live, err := s.svcCtx.Store.UpsertUserSession(ctx, store.UserSession{
			UserID:      req.GetUserId(),
			SessionID:   req.GetSessionId(),
			GatewayID:   req.GetGatewayId(),
			Generation:  req.GetGeneration(),
			DeviceType:  req.GetDeviceType(),
			ClientState: clientState,
		})
		if err != nil {
			return err
		}
		presence, err = s.reconcileAndPublish(ctx, req.GetUserId(), req.GetGuildIds(), live)
		return err
	})
	if err != nil {
		return nil, err
	}

	resp := new(presencev1.RefreshUserSessionResponse)
	resp.SetPresence(userPresenceToProto(presence))
	return resp, nil
}

func (s *presenceServer) RefreshUserSessions(ctx context.Context, req *presencev1.RefreshUserSessionsRequest) (*presencev1.RefreshUserSessionsResponse, error) {
	if len(req.GetSessions()) == 0 {
		return new(presencev1.RefreshUserSessionsResponse), nil
	}
	if len(req.GetSessions()) > 500 {
		return nil, status.Error(codes.InvalidArgument, "too many sessions")
	}
	sessions := make([]store.UserSession, 0, len(req.GetSessions()))
	seen := make(map[string]struct{}, len(req.GetSessions()))
	for _, item := range req.GetSessions() {
		if err := validateUserSessionRequest(item.GetUserId(), item.GetSessionId(), item.GetGatewayId(), item.GetGeneration()); err != nil {
			return nil, err
		}
		clientState, err := protoClientStateToStore(item.GetClientState())
		if err != nil {
			return nil, err
		}
		if _, ok := seen[item.GetSessionId()]; ok {
			return nil, status.Error(codes.InvalidArgument, "session id must be unique")
		}
		seen[item.GetSessionId()] = struct{}{}
		sessions = append(sessions, store.UserSession{
			UserID: item.GetUserId(), SessionID: item.GetSessionId(), GatewayID: item.GetGatewayId(),
			Generation: item.GetGeneration(), DeviceType: item.GetDeviceType(),
			ClientState: clientState,
		})
	}
	missing, err := s.svcCtx.Store.RefreshUserSessions(ctx, sessions)
	if err != nil {
		return nil, err
	}
	resp := new(presencev1.RefreshUserSessionsResponse)
	resp.SetMissingSessionIds(missing)
	return resp, nil
}

func (s *presenceServer) UpdateUserPresence(ctx context.Context, req *presencev1.UpdateUserPresenceRequest) (*presencev1.UpdateUserPresenceResponse, error) {
	if req.GetUserId() == 0 {
		return nil, errUserIDRequired
	}
	if req.GetSessionId() == "" {
		return nil, errSessionIDRequired
	}
	if !req.HasStatus() && !req.HasClientState() {
		return nil, status.Error(codes.InvalidArgument, "presence update must include status or client_state")
	}
	var (
		statusValue store.PresenceStatus
		clientState store.ClientState
		err         error
	)
	if req.HasStatus() {
		statusValue, err = protoStatusToStore(req.GetStatus())
		if err != nil {
			return nil, err
		}
	}
	if req.HasClientState() {
		clientState, err = protoClientStateToStore(req.GetClientState())
		if err != nil {
			return nil, err
		}
	}

	var (
		presence   store.UserPresence
		preference store.UserPresencePreference
	)
	err = s.svcCtx.Store.WithUserMutation(ctx, req.GetUserId(), func(ctx context.Context) error {
		preference, err = s.ensureUserPresencePreference(ctx, req.GetUserId(), store.PresenceStatusOnline)
		if err != nil {
			return err
		}
		if req.HasStatus() && preference.Status != statusValue {
			preference.Status = statusValue
			preference.Version, err = s.nextVersion(preference.Version)
			if err != nil {
				return err
			}
			if err := s.svcCtx.Store.SaveUserPresencePreference(ctx, preference); err != nil {
				return err
			}
			s.publishPreferenceTransition(ctx, preference)
		}

		var live store.UserPresence
		if req.HasClientState() {
			live, err = s.svcCtx.Store.UpdateUserSession(ctx, store.UserSession{
				UserID: req.GetUserId(), SessionID: req.GetSessionId(), ClientState: clientState,
			})
		} else {
			var values []store.UserPresence
			values, err = s.svcCtx.Store.ResolveUsersPresence(ctx, []int64{req.GetUserId()})
			if err == nil && len(values) != 1 {
				return status.Error(codes.Internal, "presence store returned an invalid response")
			}
			if err == nil {
				live = values[0]
			}
		}
		if err != nil {
			return err
		}
		presence, err = s.reconcileAndPublish(ctx, req.GetUserId(), req.GetGuildIds(), live)
		return err
	})
	if err != nil {
		return nil, err
	}

	resp := new(presencev1.UpdateUserPresenceResponse)
	resp.SetPresence(userPresenceToProto(presence))
	resp.SetPreference(userPresencePreferenceToProto(preference))
	return resp, nil
}

func (s *presenceServer) RemoveUserSession(ctx context.Context, req *presencev1.RemoveUserSessionRequest) (*presencev1.RemoveUserSessionResponse, error) {
	if req.GetUserId() == 0 {
		return nil, errUserIDRequired
	}
	if req.GetSessionId() == "" {
		return nil, errSessionIDRequired
	}

	err := s.svcCtx.Store.WithUserMutation(ctx, req.GetUserId(), func(ctx context.Context) error {
		if err := s.svcCtx.Store.RemoveUserSession(ctx, req.GetUserId(), req.GetSessionId()); err != nil {
			return err
		}
		presences, err := s.svcCtx.Store.ResolveUsersPresence(ctx, []int64{req.GetUserId()})
		if err != nil {
			return err
		}
		if len(presences) != 1 {
			return status.Error(codes.Internal, "presence store returned an invalid response")
		}
		presence, changed, err := s.reconcileUserPresence(ctx, req.GetUserId(), presences[0])
		if err != nil {
			return err
		}
		if changed {
			s.publishTransition(ctx, presence, req.GetGuildIds())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	resp := new(presencev1.RemoveUserSessionResponse)
	resp.SetOk(true)
	return resp, nil
}

func (s *presenceServer) reconcileAndPublish(
	ctx context.Context,
	userID int64,
	guildIDs []int64,
	live store.UserPresence,
) (store.UserPresence, error) {
	presence, changed, err := s.reconcileUserPresence(ctx, userID, live)
	if err != nil {
		return store.UserPresence{}, err
	}
	if changed {
		s.publishTransition(ctx, presence, guildIDs)
	}
	return presence, nil
}

func (s *presenceServer) ensureUserPresencePreference(
	ctx context.Context,
	userID int64,
	initialStatus store.PresenceStatus,
) (store.UserPresencePreference, error) {
	preference, known, err := s.svcCtx.Store.GetUserPresencePreference(ctx, userID)
	if err != nil {
		return store.UserPresencePreference{}, err
	}
	if known {
		return preference, nil
	}
	version, err := s.nextVersion(0)
	if err != nil {
		return store.UserPresencePreference{}, err
	}
	preference = store.UserPresencePreference{
		UserID: userID, Status: initialStatus, Version: version,
	}
	if err := s.svcCtx.Store.SaveUserPresencePreference(ctx, preference); err != nil {
		return store.UserPresencePreference{}, err
	}
	return preference, nil
}

func (s *presenceServer) nextVersion(previous int64) (int64, error) {
	version := s.svcCtx.Snowflake.Generate().Int64()
	if version > previous {
		return version, nil
	}
	if previous == math.MaxInt64 {
		return 0, status.Error(codes.Internal, "presence version is exhausted")
	}
	return previous + 1, nil
}

func (s *presenceServer) ResolveUsersPresence(ctx context.Context, req *presencev1.ResolveUsersPresenceRequest) (*presencev1.ResolveUsersPresenceResponse, error) {
	requestedIDs := req.GetUserIds()
	if len(requestedIDs) > 500 {
		return nil, status.Error(codes.InvalidArgument, "too many users")
	}
	if len(requestedIDs) == 0 {
		return new(presencev1.ResolveUsersPresenceResponse), nil
	}
	uniqueIDs := make([]int64, 0, len(requestedIDs))
	seen := make(map[int64]struct{}, len(requestedIDs))
	for _, userID := range requestedIDs {
		if userID <= 0 {
			return nil, errUserIDRequired
		}
		if _, ok := seen[userID]; ok {
			continue
		}
		seen[userID] = struct{}{}
		uniqueIDs = append(uniqueIDs, userID)
	}

	liveList, err := s.svcCtx.Store.ResolveUsersPresence(ctx, uniqueIDs)
	if err != nil {
		return nil, err
	}
	if len(liveList) != len(uniqueIDs) {
		return nil, status.Error(codes.Internal, "presence store returned an invalid response")
	}
	snapshots, err := s.svcCtx.Store.GetUserPresenceSnapshots(ctx, uniqueIDs)
	if err != nil {
		return nil, err
	}

	resolved := make(map[int64]store.UserPresence, len(uniqueIDs))
	var needsReconcile []int64
	for i, userID := range uniqueIDs {
		live := liveList[i]
		live.UserID = userID
		if prev, known := snapshots[userID]; known && prev.Status == live.Status {
			if live.LastSeenAt < prev.LastSeenAt {
				live.LastSeenAt = prev.LastSeenAt
			}
			live.Version = prev.Version
			resolved[userID] = live
			continue
		}
		needsReconcile = append(needsReconcile, userID)
	}

	if len(needsReconcile) > 0 {
		var resolvedMu sync.Mutex
		group, groupCtx := errgroup.WithContext(ctx)
		group.SetLimit(resolveReconcileConcurrency)
		for _, userID := range needsReconcile {
			group.Go(func() error {
				var presence store.UserPresence
				err := s.svcCtx.Store.WithUserMutation(groupCtx, userID, func(ctx context.Context) error {
					live, err := s.svcCtx.Store.ResolveUsersPresence(ctx, []int64{userID})
					if err != nil {
						return err
					}
					if len(live) != 1 {
						return status.Error(codes.Internal, "presence store returned an invalid response")
					}
					presence, _, err = s.reconcileUserPresence(ctx, userID, live[0])
					return err
				})
				if err != nil {
					return err
				}
				resolvedMu.Lock()
				resolved[userID] = presence
				resolvedMu.Unlock()
				return nil
			})
		}
		if err := group.Wait(); err != nil {
			return nil, err
		}
	}

	presences := make([]store.UserPresence, 0, len(requestedIDs))
	for _, userID := range requestedIDs {
		presences = append(presences, resolved[userID])
	}

	resp := new(presencev1.ResolveUsersPresenceResponse)
	resp.SetPresences(userPresencesToProto(presences))
	return resp, nil
}

func (s *presenceServer) reconcileUserPresence(
	ctx context.Context,
	userID int64,
	live store.UserPresence,
) (store.UserPresence, bool, error) {
	previous, known, err := s.svcCtx.Store.GetUserPresenceSnapshot(ctx, userID)
	if err != nil {
		return store.UserPresence{}, false, err
	}
	live.UserID = userID
	if live.Status == store.PresenceStatusOffline && live.LastSeenAt == 0 && known {
		live.LastSeenAt = previous.LastSeenAt
	}
	changed := !known || previous.Status != live.Status
	if changed {
		live.Version, err = s.nextVersion(previous.Version)
		if err != nil {
			return store.UserPresence{}, false, err
		}
	} else {
		live.Version = previous.Version
	}
	if !known || changed || previous.LastSeenAt != live.LastSeenAt {
		if err := s.svcCtx.Store.SaveUserPresenceSnapshot(ctx, live); err != nil {
			return store.UserPresence{}, false, err
		}
	}
	return live, changed, nil
}

func validateUserSessionRequest(userID int64, sessionID, gatewayID, generation string) error {
	if userID == 0 {
		return errUserIDRequired
	}
	if sessionID == "" {
		return errSessionIDRequired
	}
	if gatewayID == "" {
		return errGatewayIDRequired
	}
	if generation == "" {
		return errGenerationRequired
	}
	return nil
}

func userSessionToProto(session store.UserSession) *presencev1.UserSession {
	msg := new(presencev1.UserSession)
	msg.SetUserId(session.UserID)
	msg.SetSessionId(session.SessionID)
	msg.SetGatewayId(session.GatewayID)
	msg.SetGeneration(session.Generation)
	msg.SetDeviceType(session.DeviceType)
	msg.SetClientState(storeClientStateToProto(session.ClientState))
	msg.SetLastSeenAt(session.LastSeenAt)
	msg.SetExpiresAt(session.ExpiresAt)
	return msg
}

func userPresencePreferenceToProto(
	preference store.UserPresencePreference,
) *presencev1.UserPresencePreference {
	msg := new(presencev1.UserPresencePreference)
	msg.SetUserId(preference.UserID)
	msg.SetStatus(storeStatusToProto(preference.Status))
	msg.SetVersion(preference.Version)
	return msg
}

func userPresenceToProto(presence store.UserPresence) *presencev1.UserPresence {
	msg := new(presencev1.UserPresence)
	msg.SetUserId(presence.UserID)
	msg.SetStatus(storeStatusToProto(presence.Status))
	msg.SetLastSeenAt(presence.LastSeenAt)
	msg.SetVersion(presence.Version)
	sessions := make([]*presencev1.UserSession, 0, len(presence.Sessions))
	for _, session := range presence.Sessions {
		sessions = append(sessions, userSessionToProto(session))
	}
	msg.SetSessions(sessions)
	return msg
}

func userPresencesToProto(presences []store.UserPresence) []*presencev1.UserPresence {
	values := make([]*presencev1.UserPresence, 0, len(presences))
	for _, presence := range presences {
		values = append(values, userPresenceToProto(presence))
	}
	return values
}

func protoStatusToStore(status presencev1.PresenceStatus) (store.PresenceStatus, error) {
	switch status {
	case presencev1.PresenceStatus_PRESENCE_STATUS_ONLINE:
		return store.PresenceStatusOnline, nil
	case presencev1.PresenceStatus_PRESENCE_STATUS_IDLE:
		return store.PresenceStatusIdle, nil
	case presencev1.PresenceStatus_PRESENCE_STATUS_DND:
		return store.PresenceStatusDND, nil
	case presencev1.PresenceStatus_PRESENCE_STATUS_INVISIBLE:
		return store.PresenceStatusInvisible, nil
	default:
		return 0, errStatusInvalid
	}
}

func storeStatusToProto(status store.PresenceStatus) presencev1.PresenceStatus {
	switch status {
	case store.PresenceStatusOffline:
		return presencev1.PresenceStatus_PRESENCE_STATUS_OFFLINE
	case store.PresenceStatusIdle:
		return presencev1.PresenceStatus_PRESENCE_STATUS_IDLE
	case store.PresenceStatusDND:
		return presencev1.PresenceStatus_PRESENCE_STATUS_DND
	case store.PresenceStatusInvisible:
		return presencev1.PresenceStatus_PRESENCE_STATUS_INVISIBLE
	default:
		return presencev1.PresenceStatus_PRESENCE_STATUS_ONLINE
	}
}

func protoClientStateToStore(state presencev1.ClientState) (store.ClientState, error) {
	switch state {
	case presencev1.ClientState_CLIENT_STATE_FOREGROUND:
		return store.ClientStateForeground, nil
	case presencev1.ClientState_CLIENT_STATE_BACKGROUND:
		return store.ClientStateBackground, nil
	default:
		return 0, errClientStateInvalid
	}
}

func storeClientStateToProto(state store.ClientState) presencev1.ClientState {
	switch state {
	case store.ClientStateBackground:
		return presencev1.ClientState_CLIENT_STATE_BACKGROUND
	default:
		return presencev1.ClientState_CLIENT_STATE_FOREGROUND
	}
}
