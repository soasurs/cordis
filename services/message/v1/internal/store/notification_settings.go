package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

type notificationSettingRow struct {
	UserID            int64 `db:"user_id"`
	ScopeType         int16 `db:"scope_type"`
	TargetID          int64 `db:"target_id"`
	NotificationLevel int16 `db:"notification_level"`
	Muted             bool  `db:"muted"`
	MutedUntil        int64 `db:"muted_until"`
	SuppressEveryone  bool  `db:"suppress_everyone"`
	SuppressRoles     bool  `db:"suppress_roles"`
	UpdatedAt         int64 `db:"updated_at"`
}

func (s *SQLStore) GetNotificationSetting(ctx context.Context, userID int64, scopeType int16, targetID int64) (*model.NotificationSetting, error) {
	row, err := scanOne(ctx, s.q, getNotificationSettingQuery, pgx.RowToStructByName[notificationSettingRow], userID, scopeType, targetID)
	if err != nil {
		return nil, err
	}
	return notificationSettingFromRow(&row), nil
}

func (s *SQLStore) ListUserNotificationSettings(ctx context.Context, userID int64) ([]*model.NotificationSetting, error) {
	rows, err := scanMany(ctx, s.q, listUserNotificationSettingsQuery, pgx.RowToStructByName[notificationSettingRow], userID)
	if err != nil {
		return nil, err
	}
	settings := make([]*model.NotificationSetting, 0, len(rows))
	for i := range rows {
		settings = append(settings, notificationSettingFromRow(&rows[i]))
	}
	return settings, nil
}

func (s *SQLStore) UpsertNotificationSetting(ctx context.Context, setting *model.NotificationSetting) (*model.NotificationSetting, error) {
	row, err := scanOne(
		ctx,
		s.q,
		upsertNotificationSettingQuery,
		pgx.RowToStructByName[notificationSettingRow],
		setting.UserID,
		setting.ScopeType,
		setting.TargetID,
		setting.NotificationLevel,
		setting.Muted,
		setting.MutedUntil,
		setting.SuppressEveryone,
		setting.SuppressRoles,
		setting.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return notificationSettingFromRow(&row), nil
}

func notificationSettingFromRow(row *notificationSettingRow) *model.NotificationSetting {
	return &model.NotificationSetting{
		UserID:            row.UserID,
		ScopeType:         row.ScopeType,
		TargetID:          row.TargetID,
		NotificationLevel: row.NotificationLevel,
		Muted:             row.Muted,
		MutedUntil:        row.MutedUntil,
		SuppressEveryone:  row.SuppressEveryone,
		SuppressRoles:     row.SuppressRoles,
		UpdatedAt:         row.UpdatedAt,
	}
}
