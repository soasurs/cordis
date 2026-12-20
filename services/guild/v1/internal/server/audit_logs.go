package server

import (
	"context"
	"encoding/json"
	"fmt"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

func recordAuditLog(
	ctx context.Context,
	txStore store.Store,
	guildID, actorUserID int64,
	actionType guildv1.GuildAuditLogActionType,
	targetType string,
	targetID int64,
	reason string,
	changes map[string]any,
	createdAt, entryID int64,
) error {
	changesJSON := "{}"
	if len(changes) > 0 {
		encoded, err := json.Marshal(changes)
		if err != nil {
			return fmt.Errorf("marshal audit log changes: %w", err)
		}
		changesJSON = string(encoded)
	}
	return txStore.CreateGuildAuditLog(ctx, &model.GuildAuditLogEntry{
		ID:          entryID,
		GuildID:     guildID,
		ActorUserID: actorUserID,
		ActionType:  int32(actionType),
		TargetType:  targetType,
		TargetID:    targetID,
		Reason:      reason,
		ChangesJSON: changesJSON,
		CreatedAt:   createdAt,
	})
}

func isValidAuditLogActionType(actionType guildv1.GuildAuditLogActionType) bool {
	if actionType == guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_UNSPECIFIED {
		return true
	}
	_, ok := guildv1.GuildAuditLogActionType_name[int32(actionType)]
	return ok
}

// ListGuildAuditLogs pages administrative audit log entries for one Guild
// when the actor holds VIEW_AUDIT_LOG.
func (s *guildServer) ListGuildAuditLogs(
	ctx context.Context,
	req *guildv1.ListGuildAuditLogsRequest,
) (*guildv1.ListGuildAuditLogsResponse, error) {
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	if !isValidAuditLogActionType(req.GetActionType()) {
		return nil, invalidRequest("invalid audit log action type")
	}
	if req.GetFilterActorUserId() < 0 {
		return nil, invalidRequest("filter actor user id must not be negative")
	}
	if req.GetTargetId() < 0 {
		return nil, invalidRequest("target id must not be negative")
	}
	token, err := readCursor(req.HasCursor(), req.GetCursor())
	if err != nil {
		return nil, err
	}
	beforeID, _, err := decodeGuildAuditLogsCursor(
		s.svcCtx.Cursors,
		token,
		req.GetGuildId(),
		req.GetActorUserId(),
		int32(req.GetActionType()),
		req.GetFilterActorUserId(),
		req.GetTargetId(),
	)
	if err != nil {
		return nil, err
	}
	limit, err := normalizeLimit(req.GetLimit())
	if err != nil {
		return nil, err
	}
	authority, err := loadMemberAuthority(ctx, s.svcCtx.Store, req.GetGuildId(), req.GetActorUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if !authority.has(PermissionViewAuditLog) {
		return nil, permissionDenied()
	}
	entries, err := s.svcCtx.Store.ListGuildAuditLogs(ctx, store.ListGuildAuditLogsParams{
		GuildID:     req.GetGuildId(),
		ActionType:  int32(req.GetActionType()),
		ActorUserID: req.GetFilterActorUserId(),
		TargetID:    req.GetTargetId(),
		BeforeID:    beforeID,
		Limit:       limit + 1,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	page, hasMore := cursor.Trim(entries, limit)
	resp := new(guildv1.ListGuildAuditLogsResponse)
	resp.SetEntries(guildAuditLogsToProto(page))
	if err := setNextGuildAuditLogsCursor(
		s.svcCtx.Cursors,
		resp.SetNextCursor,
		hasMore,
		page,
		req.GetGuildId(),
		req.GetActorUserId(),
		int32(req.GetActionType()),
		req.GetFilterActorUserId(),
		req.GetTargetId(),
	); err != nil {
		return nil, err
	}
	return resp, nil
}

func guildAuditLogToProto(entry *model.GuildAuditLogEntry) *guildv1.GuildAuditLogEntry {
	if entry == nil {
		return nil
	}
	value := new(guildv1.GuildAuditLogEntry)
	value.SetId(entry.ID)
	value.SetGuildId(entry.GuildID)
	value.SetActorUserId(entry.ActorUserID)
	value.SetActionType(guildv1.GuildAuditLogActionType(entry.ActionType))
	value.SetTargetType(entry.TargetType)
	value.SetTargetId(entry.TargetID)
	value.SetReason(entry.Reason)
	value.SetChangesJson(entry.ChangesJSON)
	value.SetCreatedAt(entry.CreatedAt)
	return value
}

func guildAuditLogsToProto(entries []*model.GuildAuditLogEntry) []*guildv1.GuildAuditLogEntry {
	values := make([]*guildv1.GuildAuditLogEntry, 0, len(entries))
	for _, entry := range entries {
		values = append(values, guildAuditLogToProto(entry))
	}
	return values
}
