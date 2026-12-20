package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

type auditLogRow struct {
	ID          int64  `db:"id"`
	GuildID     int64  `db:"guild_id"`
	ActorUserID int64  `db:"actor_user_id"`
	ActionType  int32  `db:"action_type"`
	TargetType  string `db:"target_type"`
	TargetID    int64  `db:"target_id"`
	Reason      string `db:"reason"`
	ChangesJSON string `db:"changes_json"`
	CreatedAt   int64  `db:"created_at"`
}

func (s *SQLStore) CreateGuildAuditLog(ctx context.Context, entry *model.GuildAuditLogEntry) error {
	changes := entry.ChangesJSON
	if changes == "" {
		changes = "{}"
	}
	_, err := s.q.Exec(
		ctx,
		createGuildAuditLogStatement,
		entry.ID,
		entry.GuildID,
		entry.ActorUserID,
		entry.ActionType,
		entry.TargetType,
		entry.TargetID,
		entry.Reason,
		changes,
		entry.CreatedAt,
	)
	return err
}

func (s *SQLStore) ListGuildAuditLogs(ctx context.Context, params ListGuildAuditLogsParams) ([]*model.GuildAuditLogEntry, error) {
	rows, err := scanMany(
		ctx,
		s.q,
		listGuildAuditLogsQuery,
		pgx.RowToStructByName[auditLogRow],
		params.GuildID,
		params.ActionType,
		params.ActorUserID,
		params.TargetID,
		params.BeforeID,
		params.Limit,
	)
	if err != nil {
		return nil, err
	}
	entries := make([]*model.GuildAuditLogEntry, 0, len(rows))
	for i := range rows {
		entries = append(entries, auditLogFromRow(&rows[i]))
	}
	return entries, nil
}

func auditLogFromRow(row *auditLogRow) *model.GuildAuditLogEntry {
	return &model.GuildAuditLogEntry{
		ID:          row.ID,
		GuildID:     row.GuildID,
		ActorUserID: row.ActorUserID,
		ActionType:  row.ActionType,
		TargetType:  row.TargetType,
		TargetID:    row.TargetID,
		Reason:      row.Reason,
		ChangesJSON: row.ChangesJSON,
		CreatedAt:   row.CreatedAt,
	}
}
