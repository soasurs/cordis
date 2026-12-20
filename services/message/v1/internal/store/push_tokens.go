package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

const (
	upsertPushTokenQuery = `
		INSERT INTO user_push_tokens (
			id, user_id, device_id, platform, token,
			web_push_endpoint, web_push_p256dh, web_push_auth, app_id,
			created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		ON CONFLICT (user_id, device_id) DO UPDATE SET
			platform          = EXCLUDED.platform,
			token             = EXCLUDED.token,
			web_push_endpoint = EXCLUDED.web_push_endpoint,
			web_push_p256dh   = EXCLUDED.web_push_p256dh,
			web_push_auth     = EXCLUDED.web_push_auth,
			app_id            = EXCLUDED.app_id,
			updated_at        = EXCLUDED.updated_at
		RETURNING id, user_id, device_id, platform, token,
			web_push_endpoint, web_push_p256dh, web_push_auth, app_id,
			created_at, updated_at
	`
	getPushTokenQuery = `
		SELECT id, user_id, device_id, platform, token,
			web_push_endpoint, web_push_p256dh, web_push_auth, app_id,
			created_at, updated_at
		FROM user_push_tokens
		WHERE user_id = $1 AND device_id = $2
	`
	deletePushTokenStatement = `
		DELETE FROM user_push_tokens
		WHERE user_id = $1 AND device_id = $2
	`
	deletePushTokenByIDStatement = `
		DELETE FROM user_push_tokens
		WHERE id = $1
	`
	listUserPushTokensQuery = `
		SELECT id, user_id, device_id, platform, token,
			web_push_endpoint, web_push_p256dh, web_push_auth, app_id,
			created_at, updated_at
		FROM user_push_tokens
		WHERE user_id = $1
		ORDER BY updated_at DESC, id DESC
	`
	listUsersPushTokensQuery = `
		SELECT id, user_id, device_id, platform, token,
			web_push_endpoint, web_push_p256dh, web_push_auth, app_id,
			created_at, updated_at
		FROM user_push_tokens
		WHERE user_id = ANY($1)
		ORDER BY user_id ASC, updated_at DESC, id DESC
	`
	countUserPushTokensQuery = `
		SELECT count(*)::int
		FROM user_push_tokens
		WHERE user_id = $1
	`
	listUsersNotificationSettingsQuery = `
		SELECT user_id, scope_type, target_id, notification_level,
			muted, muted_until, suppress_everyone, suppress_roles, updated_at
		FROM user_notification_settings
		WHERE user_id = ANY($1)
		  AND (
		      ($2::BIGINT > 0 AND scope_type = 1 AND target_id = $2::BIGINT)
		      OR (scope_type = 2 AND target_id = ANY($3::BIGINT[]))
		  )
	`
)

type pushTokenRow struct {
	ID              int64  `db:"id"`
	UserID          int64  `db:"user_id"`
	DeviceID        string `db:"device_id"`
	Platform        int16  `db:"platform"`
	Token           string `db:"token"`
	WebPushEndpoint string `db:"web_push_endpoint"`
	WebPushP256DH   string `db:"web_push_p256dh"`
	WebPushAuth     string `db:"web_push_auth"`
	AppID           string `db:"app_id"`
	CreatedAt       int64  `db:"created_at"`
	UpdatedAt       int64  `db:"updated_at"`
}

func (s *SQLStore) UpsertPushToken(ctx context.Context, token *model.PushToken) (*model.PushToken, error) {
	row, err := scanOne(
		ctx,
		s.q,
		upsertPushTokenQuery,
		pgx.RowToStructByName[pushTokenRow],
		token.ID,
		token.UserID,
		token.DeviceID,
		token.Platform,
		token.Token,
		token.WebPushEndpoint,
		token.WebPushP256DH,
		token.WebPushAuth,
		token.AppID,
		token.CreatedAt,
		token.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return pushTokenFromRow(&row), nil
}

func (s *SQLStore) GetPushToken(ctx context.Context, userID int64, deviceID string) (*model.PushToken, error) {
	row, err := scanOne(ctx, s.q, getPushTokenQuery, pgx.RowToStructByName[pushTokenRow], userID, deviceID)
	if err != nil {
		return nil, err
	}
	return pushTokenFromRow(&row), nil
}

func (s *SQLStore) DeletePushToken(ctx context.Context, userID int64, deviceID string) (bool, error) {
	tag, err := s.q.Exec(ctx, deletePushTokenStatement, userID, deviceID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) DeletePushTokenByID(ctx context.Context, id int64) (bool, error) {
	tag, err := s.q.Exec(ctx, deletePushTokenByIDStatement, id)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) ListUserPushTokens(ctx context.Context, userID int64) ([]*model.PushToken, error) {
	rows, err := scanMany(ctx, s.q, listUserPushTokensQuery, pgx.RowToStructByName[pushTokenRow], userID)
	if err != nil {
		return nil, err
	}
	result := make([]*model.PushToken, 0, len(rows))
	for i := range rows {
		result = append(result, pushTokenFromRow(&rows[i]))
	}
	return result, nil
}

func (s *SQLStore) ListUsersPushTokens(ctx context.Context, userIDs []int64) ([]*model.PushToken, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}
	rows, err := scanMany(ctx, s.q, listUsersPushTokensQuery, pgx.RowToStructByName[pushTokenRow], userIDs)
	if err != nil {
		return nil, err
	}
	result := make([]*model.PushToken, 0, len(rows))
	for i := range rows {
		result = append(result, pushTokenFromRow(&rows[i]))
	}
	return result, nil
}

func (s *SQLStore) CountUserPushTokens(ctx context.Context, userID int64) (int, error) {
	var count int
	if err := s.q.QueryRow(ctx, countUserPushTokensQuery, userID).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}

func (s *SQLStore) ListUsersNotificationSettings(ctx context.Context, userIDs []int64, guildID, channelID, parentChannelID int64) ([]*model.NotificationSetting, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}
	channelIDs := make([]int64, 0, 2)
	if channelID > 0 {
		channelIDs = append(channelIDs, channelID)
	}
	if parentChannelID > 0 && parentChannelID != channelID {
		channelIDs = append(channelIDs, parentChannelID)
	}
	if guildID <= 0 && len(channelIDs) == 0 {
		return nil, nil
	}
	rows, err := scanMany(ctx, s.q, listUsersNotificationSettingsQuery, pgx.RowToStructByName[notificationSettingRow], userIDs, guildID, channelIDs)
	if err != nil {
		return nil, err
	}
	settings := make([]*model.NotificationSetting, 0, len(rows))
	for i := range rows {
		settings = append(settings, notificationSettingFromRow(&rows[i]))
	}
	return settings, nil
}

func pushTokenFromRow(row *pushTokenRow) *model.PushToken {
	return &model.PushToken{
		ID:              row.ID,
		UserID:          row.UserID,
		DeviceID:        row.DeviceID,
		Platform:        row.Platform,
		Token:           row.Token,
		WebPushEndpoint: row.WebPushEndpoint,
		WebPushP256DH:   row.WebPushP256DH,
		WebPushAuth:     row.WebPushAuth,
		AppID:           row.AppID,
		CreatedAt:       row.CreatedAt,
		UpdatedAt:       row.UpdatedAt,
	}
}
