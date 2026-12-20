package server

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"

	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
	"github.com/soasurs/cordis/services/session/v1/internal/store"
)

type eventRouting struct {
	ID                string `json:"id"`
	GuildID           string `json:"guild_id"`
	ChannelID         string `json:"channel_id"`
	PreviousChannelID string `json:"previous_channel_id"`
	UserID            string `json:"user_id"`
	OwnerID           string `json:"owner_id"`
	AppliesToID       string `json:"applies_to_id"`
	AppliesTo         int32  `json:"applies_to"`
	AccessRevision    int64  `json:"access_revision"`
}

func (s *Server) DispatchGuildEvent(ctx context.Context, req *sessionv1.DispatchGuildEventRequest) (*sessionv1.DispatchGuildEventResponse, error) {
	if req.GetGuildId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "guild id is required")
	}
	eventType, payload, err := validateEvent(req.GetEvent())
	if err != nil {
		return nil, err
	}
	idempotencyKey := req.GetEvent().GetIdempotencyKey()
	if idempotencyKey <= 0 {
		return nil, status.Error(codes.InvalidArgument, "idempotency key is required")
	}
	if eventType == realtime.EventPresencePreferenceUpdated {
		return nil, status.Error(codes.InvalidArgument, "presence preference event must use a user route")
	}

	if !s.dedup.checkAndAdd(routeKindGuild, req.GetGuildId(), idempotencyKey, eventType, dedupTTL) {
		return &sessionv1.DispatchGuildEventResponse{}, nil
	}

	var routing eventRouting
	if err := json.Unmarshal(payload, &routing); err != nil {
		s.dedup.remove(routeKindGuild, req.GetGuildId(), idempotencyKey, eventType)
		return nil, status.Error(codes.InvalidArgument, "event routing payload is invalid")
	}
	if eventType == realtime.EventUserProfileUpdated {
		if parseID(routing.UserID) <= 0 {
			s.dedup.remove(routeKindGuild, req.GetGuildId(), idempotencyKey, eventType)
			return nil, status.Error(codes.InvalidArgument, "profile user id is required")
		}
		delivered := s.dispatchProfileSessions(
			s.guildSessions(req.GetGuildId()),
			idempotencyKey,
			eventType,
			payload,
		)
		return dispatchGuildResponse(delivered), nil
	}
	if eventType == realtime.EventPresenceUpdated {
		delivered := s.dispatchPresenceSessions(
			s.guildSessions(req.GetGuildId()), idempotencyKey, eventType, payload,
		)
		return dispatchGuildResponse(delivered), nil
	}
	if eventType == realtime.EventVoiceStateUpdated {
		delivered := s.dispatchGuildVoiceStateEvent(ctx, req.GetGuildId(), routing, eventType, payload)
		return dispatchGuildResponse(delivered), nil
	}

	switch eventType {
	case realtime.EventGuildCreated:
		s.attachGuildUser(req.GetGuildId(), parseID(routing.OwnerID), routing.AccessRevision)
	case realtime.EventGuildMemberJoined:
		s.attachGuildUser(req.GetGuildId(), parseID(routing.UserID), routing.AccessRevision)
	case realtime.EventGuildMemberRemoved, realtime.EventGuildMemberBanned:
		s.invalidateGuildVisibility(req.GetGuildId(), parseID(routing.UserID), routing.AccessRevision)
	case realtime.EventGuildUpdated, realtime.EventGuildRoleCreated:
		s.invalidateGuildVisibility(req.GetGuildId(), 0, routing.AccessRevision)
	case realtime.EventGuildRoleUpdated, realtime.EventGuildRoleDeleted:
		s.invalidateGuildVisibility(req.GetGuildId(), 0, routing.AccessRevision)
	case realtime.EventGuildMemberRolesUpdated:
		s.invalidateGuildVisibility(req.GetGuildId(), parseID(routing.UserID), routing.AccessRevision)
	case realtime.EventGuildChannelCreated, realtime.EventGuildChannelUpdated,
		realtime.EventGuildChannelOverwriteUpdated, realtime.EventGuildChannelOverwriteDeleted:
		channelID := parseID(routing.ChannelID)
		if channelID == 0 {
			channelID = parseID(routing.ID)
		}
		// Capture viewers before invalidation so revoke paths still notify
		// members who just lost View Channel and need to drop the channel.
		previouslyVisible := s.usersWithChannelVisibility(req.GetGuildId(), channelID)
		s.invalidateChannelEventVisibility(req.GetGuildId(), eventType, routing)
		delivered := s.dispatchGuildChannelAccessEvent(
			ctx, req.GetGuildId(), channelID, eventType, payload, previouslyVisible,
		)
		return dispatchGuildResponse(delivered), nil
	case realtime.EventGuildChannelDeleted:
		s.invalidateGuildVisibility(req.GetGuildId(), 0, routing.AccessRevision)
		delivered := s.dispatchSessions(s.guildSessions(req.GetGuildId()), eventType, payload)
		return dispatchGuildResponse(delivered), nil
	}

	delivered := s.dispatchSessions(s.guildSessions(req.GetGuildId()), eventType, payload)
	switch eventType {
	case realtime.EventGuildMemberRemoved, realtime.EventGuildMemberBanned:
		s.detachGuildUser(req.GetGuildId(), parseID(routing.UserID))
	case realtime.EventGuildDeleted:
		s.detachGuild(req.GetGuildId())
	}
	return dispatchGuildResponse(delivered), nil
}

func (s *Server) invalidateChannelEventVisibility(guildID int64, eventType string, routing eventRouting) {
	if eventType == realtime.EventGuildChannelOverwriteUpdated || eventType == realtime.EventGuildChannelOverwriteDeleted {
		if routing.AppliesTo == int32(guildv1.GuildPermissionOverwriteType_GUILD_PERMISSION_OVERWRITE_TYPE_MEMBER) {
			s.invalidateGuildVisibility(guildID, parseID(routing.AppliesToID), routing.AccessRevision)
			return
		}
	}
	s.invalidateGuildVisibility(guildID, 0, routing.AccessRevision)
}

func (s *Server) invalidateGuildVisibility(guildID, userID, accessRevision int64) {
	seen := make(map[int64]struct{})
	for _, session := range s.guildSessions(guildID) {
		if userID > 0 && session.userID != userID {
			continue
		}
		if _, exists := seen[session.userID]; exists {
			continue
		}
		seen[session.userID] = struct{}{}
		s.invalidateVisibilityGuild(session.userID, guildID, accessRevision)
	}
}

func (s *Server) DispatchGuildMessageEvent(ctx context.Context, req *sessionv1.DispatchGuildMessageEventRequest) (*sessionv1.DispatchGuildMessageEventResponse, error) {
	if req.GetGuildId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "guild id is required")
	}
	if req.GetChannelId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "channel id is required")
	}
	eventType, payload, err := validateEvent(req.GetEvent())
	if err != nil {
		return nil, err
	}

	switch eventType {
	case realtime.EventMessageCreated, realtime.EventMessageUpdated, realtime.EventMessageDeleted,
		realtime.EventMessageDeletedBulk,
		realtime.EventMessageReactionAdded, realtime.EventMessageReactionRemoved,
		realtime.EventMessagePinned, realtime.EventMessageUnpinned,
		realtime.EventThreadCreated, realtime.EventThreadUpdated, realtime.EventThreadDeleted,
		realtime.EventTypingStarted:
	default:
		return nil, status.Error(codes.InvalidArgument, "guild message event type is invalid")
	}

	ephemeral := req.GetEvent().GetEphemeral()
	idempotencyKey := req.GetEvent().GetIdempotencyKey()
	if !ephemeral {
		if idempotencyKey <= 0 {
			return nil, status.Error(codes.InvalidArgument, "idempotency key is required")
		}
		if !s.dedup.checkAndAdd(routeKindGuildMsg, req.GetGuildId(), idempotencyKey, eventType, dedupTTL) {
			resp := new(sessionv1.DispatchGuildMessageEventResponse)
			return resp, nil
		}
		if !s.watermarks.accept(routeKindGuildMsg, req.GetGuildId(), req.GetChannelId(), req.GetEvent().GetStreamSequence()) {
			resp := new(sessionv1.DispatchGuildMessageEventResponse)
			return resp, nil
		}
	}

	visibilityChannelID := req.GetVisibilityChannelId()
	if visibilityChannelID <= 0 {
		visibilityChannelID = req.GetChannelId()
	}
	resp := new(sessionv1.DispatchGuildMessageEventResponse)
	resp.SetDelivered(int32(s.dispatchVisibleGuildChannel(ctx, req.GetGuildId(), visibilityChannelID, eventType, payload, ephemeral)))
	return resp, nil
}

func (s *Server) dispatchVisibleGuildChannel(
	ctx context.Context,
	guildID, channelID int64,
	eventType string,
	payload []byte,
	ephemeral bool,
) int {
	byUser := make(map[int64][]*logicalSession)
	for _, session := range s.guildSessions(guildID) {
		byUser[session.userID] = append(byUser[session.userID], session)
	}
	delivered := 0
	for userID, sessions := range byUser {
		snapshot, err := s.ensureVisibilitySnapshot(ctx, userID, guildID)
		if err != nil {
			logx.WithContext(ctx).Errorw("reload guild visibility for channel event",
				logx.Field("guild_id", guildID),
				logx.Field("channel_id", channelID),
				logx.Field("user_id", userID),
				logx.Field("error", err),
			)
			if !ephemeral {
				s.dispatchVisibilityReconcile(sessions, userID, guildID, channelID)
			}
			continue
		}
		if snapshot.contains(channelID) {
			if ephemeral {
				delivered += s.dispatchTransientSessions(sessions, eventType, payload)
			} else {
				delivered += s.dispatchSessions(sessions, eventType, payload)
			}
		}
	}
	return delivered
}

func (s *Server) dispatchVisibilityReconcile(sessions []*logicalSession, userID, guildID, channelID int64) {
	if !s.markVisibilityReconcile(userID, guildID) {
		return
	}
	payload, _ := json.Marshal(map[string]string{
		"guild_id":   strconv.FormatInt(guildID, 10),
		"channel_id": strconv.FormatInt(channelID, 10),
	})
	s.dispatchSessions(sessions, realtime.GatewayEventReconcile, payload)
}

func (s *Server) DispatchUserEvent(_ context.Context, req *sessionv1.DispatchUserEventRequest) (*sessionv1.DispatchUserEventResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user id is required")
	}
	eventType, payload, err := validateEvent(req.GetEvent())
	if err != nil {
		return nil, err
	}

	ephemeral := req.GetEvent().GetEphemeral()
	idempotencyKey := req.GetEvent().GetIdempotencyKey()
	if !ephemeral {
		if idempotencyKey <= 0 {
			return nil, status.Error(codes.InvalidArgument, "idempotency key is required")
		}
		if eventType == realtime.EventUserProfileUpdated {
			var routing eventRouting
			if err := json.Unmarshal(payload, &routing); err != nil || parseID(routing.UserID) <= 0 {
				return nil, status.Error(codes.InvalidArgument, "profile user id is required")
			}
		}
		if !s.dedup.checkAndAdd(routeKindUser, req.GetUserId(), idempotencyKey, eventType, dedupTTL) {
			resp := new(sessionv1.DispatchUserEventResponse)
			return resp, nil
		}
		if eventType == realtime.EventMessageCreated || eventType == realtime.EventMessageUpdated || eventType == realtime.EventMessageDeleted {
			var routing eventRouting
			if err := json.Unmarshal(payload, &routing); err != nil || parseID(routing.ChannelID) <= 0 {
				return nil, status.Error(codes.InvalidArgument, "message event channel id is required")
			}
			if !s.watermarks.accept(routeKindUser, req.GetUserId(), parseID(routing.ChannelID), req.GetEvent().GetStreamSequence()) {
				resp := new(sessionv1.DispatchUserEventResponse)
				return resp, nil
			}
		}
	}

	resp := new(sessionv1.DispatchUserEventResponse)
	sessions := s.userSessions(req.GetUserId())
	switch {
	case ephemeral:
		resp.SetDelivered(int32(s.dispatchTransientSessions(sessions, eventType, payload)))
	case eventType == realtime.EventUserProfileUpdated:
		resp.SetDelivered(int32(s.dispatchProfileSessions(sessions, idempotencyKey, eventType, payload)))
	case eventType == realtime.EventPresenceUpdated:
		resp.SetDelivered(int32(s.dispatchPresenceSessions(sessions, idempotencyKey, eventType, payload)))
	default:
		resp.SetDelivered(int32(s.dispatchSessions(sessions, eventType, payload)))
	}
	return resp, nil
}

func (s *Server) dispatchPresenceSessions(
	sessions []*logicalSession,
	idempotencyKey int64,
	eventType string,
	payload []byte,
) int {
	byUser := make(map[int64][]*logicalSession)
	for _, session := range sessions {
		byUser[session.userID] = append(byUser[session.userID], session)
	}
	delivered := 0
	for userID, userSessions := range byUser {
		if !s.dedup.checkAndAdd(routeKindPresence, userID, idempotencyKey, eventType, dedupTTL) {
			continue
		}
		delivered += s.dispatchSessions(userSessions, eventType, payload)
	}
	return delivered
}

func (s *Server) dispatchProfileSessions(
	sessions []*logicalSession,
	idempotencyKey int64,
	eventType string,
	payload []byte,
) int {
	byUser := make(map[int64][]*logicalSession)
	for _, session := range sessions {
		byUser[session.userID] = append(byUser[session.userID], session)
	}
	delivered := 0
	for userID, userSessions := range byUser {
		if !s.dedup.checkAndAdd(routeKindProfile, userID, idempotencyKey, eventType, dedupTTL) {
			continue
		}
		delivered += s.dispatchSessions(userSessions, eventType, payload)
	}
	return delivered
}

// dispatchGuildChannelAccessEvent reloads invalidated visibility snapshots and
// delivers channel access events to sessions that either currently see the
// channel or saw it before invalidation. Reloading every affected snapshot keeps
// previous visibility for other channels available to later revoke events.
func (s *Server) dispatchGuildChannelAccessEvent(
	ctx context.Context,
	guildID, channelID int64,
	eventType string,
	payload []byte,
	previouslyVisible map[int64]struct{},
) int {
	byUser := make(map[int64][]*logicalSession)
	for _, session := range s.guildSessions(guildID) {
		byUser[session.userID] = append(byUser[session.userID], session)
	}

	type dispatchJob struct {
		userID   int64
		sessions []*logicalSession
	}
	jobs := make(chan dispatchJob, len(byUser))
	for userID, sessions := range byUser {
		jobs <- dispatchJob{userID: userID, sessions: sessions}
	}
	close(jobs)

	workerCount := min(len(byUser), int(s.svcCtx.Cfg.Node.SnapshotReloadLimit()))
	results := make(chan int, len(byUser))
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for job := range jobs {
				snapshot, err := s.ensureVisibilitySnapshot(ctx, job.userID, guildID)
				if err != nil {
					logx.WithContext(ctx).Errorw("reload guild visibility for channel access event",
						logx.Field("guild_id", guildID),
						logx.Field("channel_id", channelID),
						logx.Field("user_id", job.userID),
						logx.Field("error", err),
					)
					s.dispatchVisibilityReconcile(job.sessions, job.userID, guildID, channelID)
					results <- 0
					continue
				}

				_, wasVisible := previouslyVisible[job.userID]
				if !wasVisible && !snapshot.contains(channelID) {
					results <- 0
					continue
				}
				results <- s.dispatchSessions(job.sessions, eventType, payload)
			}
		}()
	}
	workers.Wait()
	close(results)

	delivered := 0
	for count := range results {
		delivered += count
	}
	return delivered
}

// usersWithChannelVisibility returns guild members whose retained visibility
// snapshot currently includes channelID. Call before invalidating snapshots.
func (s *Server) usersWithChannelVisibility(guildID, channelID int64) map[int64]struct{} {
	if channelID <= 0 {
		return nil
	}
	viewers := make(map[int64]struct{})
	for _, session := range s.guildSessions(guildID) {
		if _, seen := viewers[session.userID]; seen {
			continue
		}
		snapshot, ok := s.visibilitySnapshotFor(session.userID, guildID)
		if ok && snapshot.contains(channelID) {
			viewers[session.userID] = struct{}{}
		}
	}
	return viewers
}

func (s *Server) dispatchGuildVoiceStateEvent(
	ctx context.Context,
	guildID int64,
	routing eventRouting,
	eventType string,
	payload []byte,
) int {
	targetUserID := parseID(routing.UserID)
	channelID := parseID(routing.ChannelID)
	prevChannelID := parseID(routing.PreviousChannelID)
	byUser := make(map[int64][]*logicalSession)
	for _, session := range s.guildSessions(guildID) {
		byUser[session.userID] = append(byUser[session.userID], session)
	}

	var maskedPayload []byte
	maskPayload := func() []byte {
		if maskedPayload != nil {
			return maskedPayload
		}
		var raw map[string]any
		if err := json.Unmarshal(payload, &raw); err != nil {
			return payload
		}
		raw["channel_id"] = ""
		encoded, err := json.Marshal(raw)
		if err != nil {
			return payload
		}
		maskedPayload = encoded
		return maskedPayload
	}

	delivered := 0
	for userID, sessions := range byUser {
		if targetUserID > 0 && userID == targetUserID {
			delivered += s.dispatchSessions(sessions, eventType, payload)
			continue
		}
		snapshot, err := s.ensureVisibilitySnapshot(ctx, userID, guildID)
		if err != nil {
			logx.WithContext(ctx).Errorw("reload guild visibility for voice state event",
				logx.Field("guild_id", guildID),
				logx.Field("channel_id", channelID),
				logx.Field("user_id", userID),
				logx.Field("error", err),
			)
			reconcileChannelID := channelID
			if reconcileChannelID <= 0 {
				reconcileChannelID = prevChannelID
			}
			s.dispatchVisibilityReconcile(sessions, userID, guildID, reconcileChannelID)
			continue
		}
		if channelID > 0 && snapshot.contains(channelID) {
			delivered += s.dispatchSessions(sessions, eventType, payload)
			continue
		}
		if prevChannelID > 0 && snapshot.contains(prevChannelID) {
			delivered += s.dispatchSessions(sessions, eventType, maskPayload())
		}
	}
	return delivered
}

func (s *Server) dispatchSessions(sessions []*logicalSession, eventType string, payload []byte) int {
	delivered := 0
	for _, session := range sessions {
		if s.dispatchSession(session, eventType, payload) {
			delivered++
		}
	}
	return delivered
}

func (s *Server) dispatchTransientSessions(sessions []*logicalSession, eventType string, payload []byte) int {
	delivered := 0
	for _, session := range sessions {
		session.mu.Lock()
		if !session.initializing && session.binding != nil {
			frame := new(sessionv1.ConnectResponse)
			frame.SetOpcode(opDispatch)
			frame.SetSequence(0)
			frame.SetType(eventType)
			frame.SetJsonPayload(string(payload))
			select {
			case session.binding.send <- frame:
				delivered++
			default:
			}
		}
		session.mu.Unlock()
	}
	return delivered
}

func (s *Server) dispatchSession(session *logicalSession, eventType string, payload []byte) bool {
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.initializing {
		if session.pendingDispatchOverflow {
			return false
		}
		countLimit := s.svcCtx.Cfg.Node.PendingDispatchLimit()
		byteLimit := s.svcCtx.Cfg.Node.PendingDispatchByteLimit()
		eventBytes := int64(len(eventType)) + int64(len(payload))
		if len(session.pendingDispatches) >= countLimit ||
			eventBytes > byteLimit-session.pendingDispatchBytes {
			session.pendingDispatchOverflow = true
			session.pendingDispatches = nil
			session.pendingDispatchBytes = 0
			return false
		}
		session.pendingDispatches = append(session.pendingDispatches, pendingDispatch{
			eventType: eventType,
			payload:   append([]byte(nil), payload...),
		})
		session.pendingDispatchBytes += eventBytes
		return true
	}
	s.appendDispatchLocked(session, eventType, payload)
	return true
}

func (s *Server) attachGuildUser(guildID, userID, accessRevision int64) {
	if guildID <= 0 || userID <= 0 {
		return
	}
	sessions := s.userSessions(userID)
	for _, session := range sessions {
		session.mu.Lock()
		if _, exists := session.guilds[guildID]; !exists {
			session.guilds[guildID] = struct{}{}
		}
		session.mu.Unlock()
		s.mu.Lock()
		addIndex(s.guilds, guildID, session)
		s.mu.Unlock()
	}
	if len(sessions) > 0 {
		s.invalidateVisibilityGuild(userID, guildID, accessRevision)
		s.syncRoutes(context.Background(), []store.Route{{Kind: store.RouteGuild, ID: guildID}})
	}
}

func (s *Server) detachGuildUser(guildID, userID int64) {
	removed := false
	for _, session := range s.userSessions(userID) {
		session.mu.Lock()
		if _, exists := session.guilds[guildID]; exists {
			delete(session.guilds, guildID)
			removed = true
		}
		session.mu.Unlock()

		s.mu.Lock()
		removeIndex(s.guilds, guildID, session)
		s.mu.Unlock()
	}
	if removed {
		s.removeVisibilityGuild(userID, guildID)
		s.syncRoutes(context.Background(), []store.Route{{Kind: store.RouteGuild, ID: guildID}})
	}
}

func (s *Server) detachGuild(guildID int64) {
	userIDs := make(map[int64]struct{})
	for _, session := range s.guildSessions(guildID) {
		session.mu.Lock()
		delete(session.guilds, guildID)
		userIDs[session.userID] = struct{}{}
		session.mu.Unlock()
	}
	s.mu.Lock()
	delete(s.guilds, guildID)
	s.mu.Unlock()
	for userID := range userIDs {
		s.removeVisibilityGuild(userID, guildID)
	}
	s.syncRoutes(context.Background(), []store.Route{{Kind: store.RouteGuild, ID: guildID}})
}

func (s *Server) userSessions(userID int64) []*logicalSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sessionsFromSet(s.users[userID])
}

func (s *Server) guildSessions(guildID int64) []*logicalSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sessionsFromSet(s.guilds[guildID])
}

func sessionsFromSet(set map[*logicalSession]struct{}) []*logicalSession {
	sessions := make([]*logicalSession, 0, len(set))
	for session := range set {
		sessions = append(sessions, session)
	}
	return sessions
}

func validateEvent(event *sessionv1.EventEnvelope) (string, []byte, error) {
	if event == nil || strings.TrimSpace(event.GetType()) == "" {
		return "", nil, status.Error(codes.InvalidArgument, "event type is required")
	}
	payload := []byte(event.GetJsonPayload())
	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	if !json.Valid(payload) {
		return "", nil, status.Error(codes.InvalidArgument, "event payload is invalid")
	}
	return event.GetType(), payload, nil
}

func dispatchGuildResponse(delivered int) *sessionv1.DispatchGuildEventResponse {
	resp := new(sessionv1.DispatchGuildEventResponse)
	resp.SetDelivered(int32(delivered))
	return resp
}
