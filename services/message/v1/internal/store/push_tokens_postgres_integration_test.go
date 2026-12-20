//go:build integration

package store

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

func testPushTokens(t *testing.T, s Store) {
	ctx := t.Context()

	first, err := s.UpsertPushToken(ctx, &model.PushToken{
		ID:        9101,
		UserID:    9001,
		DeviceID:  "ios-1",
		Platform:  1,
		Token:     "apns-tok-v1",
		AppID:     "com.cordis.ios",
		CreatedAt: 1000,
		UpdatedAt: 1000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(9101), first.ID)

	// Upsert on same (user_id, device_id) updates token and preserves id/created_at.
	updated, err := s.UpsertPushToken(ctx, &model.PushToken{
		ID:        9199,
		UserID:    9001,
		DeviceID:  "ios-1",
		Platform:  1,
		Token:     "apns-tok-v2",
		AppID:     "com.cordis.ios",
		CreatedAt: 2000,
		UpdatedAt: 2000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(9101), updated.ID)
	require.Equal(t, int64(1000), updated.CreatedAt)
	require.Equal(t, int64(2000), updated.UpdatedAt)
	require.Equal(t, "apns-tok-v2", updated.Token)

	_, err = s.UpsertPushToken(ctx, &model.PushToken{
		ID:              9102,
		UserID:          9002,
		DeviceID:        "web-1",
		Platform:        3,
		WebPushEndpoint: "https://push.example/sub/1",
		WebPushP256DH:   "p256dh-key",
		WebPushAuth:     "auth-secret",
		CreatedAt:       1500,
		UpdatedAt:       1500,
	})
	require.NoError(t, err)

	count, err := s.CountUserPushTokens(ctx, 9001)
	require.NoError(t, err)
	require.Equal(t, 1, count)

	userTokens, err := s.ListUserPushTokens(ctx, 9001)
	require.NoError(t, err)
	require.Len(t, userTokens, 1)
	require.Equal(t, "apns-tok-v2", userTokens[0].Token)

	batch, err := s.ListUsersPushTokens(ctx, []int64{9001, 9002})
	require.NoError(t, err)
	require.Len(t, batch, 2)

	// Notification settings batch lookup.
	_, err = s.UpsertNotificationSetting(ctx, &model.NotificationSetting{
		UserID: 9001, ScopeType: 1, TargetID: 9500, NotificationLevel: 4, Muted: true, UpdatedAt: 1000,
	})
	require.NoError(t, err)
	_, err = s.UpsertNotificationSetting(ctx, &model.NotificationSetting{
		UserID: 9002, ScopeType: 2, TargetID: 9600, NotificationLevel: 2, UpdatedAt: 1000,
	})
	require.NoError(t, err)
	_, err = s.UpsertNotificationSetting(ctx, &model.NotificationSetting{
		UserID: 9002, ScopeType: 2, TargetID: 9601, NotificationLevel: 4, UpdatedAt: 1000,
	})
	require.NoError(t, err)

	settings, err := s.ListUsersNotificationSettings(ctx, []int64{9001, 9002}, 9500, 9601, 9600)
	require.NoError(t, err)
	require.Len(t, settings, 3)

	// Delete by ID and device ID.
	removed, err := s.DeletePushTokenByID(ctx, 9102)
	require.NoError(t, err)
	require.True(t, removed)
	removed, err = s.DeletePushTokenByID(ctx, 9102)
	require.NoError(t, err)
	require.False(t, removed)

	removed, err = s.DeletePushToken(ctx, 9001, "ios-1")
	require.NoError(t, err)
	require.True(t, removed)
	_, err = s.GetPushToken(ctx, 9001, "ios-1")
	require.ErrorIs(t, err, sql.ErrNoRows)
}
