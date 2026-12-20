package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	"github.com/soasurs/cordis/pkg/push"
	"github.com/soasurs/cordis/pkg/snowflake"
	"github.com/soasurs/cordis/services/message/v1/config"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/svc"
)

type fakePushProvider struct {
	sent []push.DeviceToken
	note []push.Notification
	errs map[string]error
}

func (f *fakePushProvider) Send(_ context.Context, token push.DeviceToken, notif push.Notification) error {
	f.sent = append(f.sent, token)
	f.note = append(f.note, notif)
	if err, ok := f.errs[token.DeviceID]; ok {
		return err
	}
	return nil
}

type fakePresenceClient struct {
	presencev1.PresenceServiceClient
	resp *presencev1.ResolveUsersPresenceResponse
	err  error
}

func (f *fakePresenceClient) ResolveUsersPresence(
	_ context.Context,
	_ *presencev1.ResolveUsersPresenceRequest,
	_ ...grpc.CallOption,
) (*presencev1.ResolveUsersPresenceResponse, error) {
	return f.resp, f.err
}

func TestPushTokenRPCsAndLimit(t *testing.T) {
	st := newFakeStore()
	node, err := snowflake.New()
	require.NoError(t, err)
	srv := New(&svc.ServiceContext{
		Cfg:       config.Config{Push: config.PushConfig{MaxDevicesPerUser: 2}},
		Store:     st,
		Snowflake: node,
	})
	ctx := context.Background()

	// Reject invalid platform / mismatched web push fields.
	bad := new(messagev1.RegisterPushTokenRequest)
	bad.SetUserId(10)
	bad.SetDeviceId("d1")
	bad.SetPlatform(messagev1.PushPlatform_PUSH_PLATFORM_APNS)
	bad.SetToken("tok")
	bad.SetWebPushEndpoint("https://push.example/1")
	_, err = srv.RegisterPushToken(ctx, bad)
	require.Error(t, err)

	// Reject HTTP web push endpoint.
	badWeb := new(messagev1.RegisterPushTokenRequest)
	badWeb.SetUserId(10)
	badWeb.SetDeviceId("web1")
	badWeb.SetPlatform(messagev1.PushPlatform_PUSH_PLATFORM_WEB_PUSH)
	badWeb.SetWebPushEndpoint("http://push.example/1")
	badWeb.SetWebPushP256Dh("p")
	badWeb.SetWebPushAuth("a")
	_, err = srv.RegisterPushToken(ctx, badWeb)
	require.Error(t, err)

	// Register 2 devices.
	reg1 := new(messagev1.RegisterPushTokenRequest)
	reg1.SetUserId(10)
	reg1.SetDeviceId("ios-1")
	reg1.SetPlatform(messagev1.PushPlatform_PUSH_PLATFORM_APNS)
	reg1.SetToken("secret-apns-token")
	reg1.SetAppId("com.cordis.ios")
	resp1, err := srv.RegisterPushToken(ctx, reg1)
	require.NoError(t, err)
	require.Equal(t, "ios-1", resp1.GetDevice().GetDeviceId())

	reg2 := new(messagev1.RegisterPushTokenRequest)
	reg2.SetUserId(10)
	reg2.SetDeviceId("web-1")
	reg2.SetPlatform(messagev1.PushPlatform_PUSH_PLATFORM_WEB_PUSH)
	reg2.SetWebPushEndpoint("https://push.example/sub/1")
	reg2.SetWebPushP256Dh("p256")
	reg2.SetWebPushAuth("auth")
	_, err = srv.RegisterPushToken(ctx, reg2)
	require.NoError(t, err)

	// Updating existing device at limit succeeds.
	reg1.SetToken("secret-apns-token-2")
	resp1b, err := srv.RegisterPushToken(ctx, reg1)
	require.NoError(t, err)
	require.Equal(t, resp1.GetDevice().GetId(), resp1b.GetDevice().GetId())

	// Adding 3rd device hits limit.
	reg3 := new(messagev1.RegisterPushTokenRequest)
	reg3.SetUserId(10)
	reg3.SetDeviceId("android-1")
	reg3.SetPlatform(messagev1.PushPlatform_PUSH_PLATFORM_FCM)
	reg3.SetToken("fcm-tok")
	_, err = srv.RegisterPushToken(ctx, reg3)
	require.Error(t, err)

	// List returns both redacted devices.
	listReq := new(messagev1.ListPushTokensRequest)
	listReq.SetUserId(10)
	listResp, err := srv.ListPushTokens(ctx, listReq)
	require.NoError(t, err)
	require.Len(t, listResp.GetDevices(), 2)

	// Unregister removes device.
	unreg := new(messagev1.UnregisterPushTokenRequest)
	unreg.SetUserId(10)
	unreg.SetDeviceId("ios-1")
	unregResp, err := srv.UnregisterPushToken(ctx, unreg)
	require.NoError(t, err)
	require.True(t, unregResp.GetOk())
}

func TestPushWorkerEligibilityForegroundSuppressionAndPruning(t *testing.T) {
	st := newFakeStore()
	ctx := context.Background()
	now := time.Now().UnixMilli()

	// Seed tokens for users 2 (eligible, stale token), 3 (foreground), 4 (muted guild), 5 (eligible).
	for _, tok := range []*model.PushToken{
		{ID: 1, UserID: 2, DeviceID: "u2-stale", Platform: int16(push.PlatformAPNS), Token: "bad"},
		{ID: 2, UserID: 3, DeviceID: "u3-fg", Platform: int16(push.PlatformAPNS), Token: "fg"},
		{ID: 3, UserID: 4, DeviceID: "u4-muted", Platform: int16(push.PlatformAPNS), Token: "muted"},
		{ID: 4, UserID: 5, DeviceID: "u5-ok", Platform: int16(push.PlatformAPNS), Token: "ok"},
	} {
		_, err := st.UpsertPushToken(ctx, tok)
		require.NoError(t, err)
	}
	_, err := st.UpsertNotificationSetting(ctx, &model.NotificationSetting{
		UserID:            4,
		ScopeType:         int16(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD),
		TargetID:          100,
		NotificationLevel: int16(messagev1.NotificationLevel_NOTIFICATION_LEVEL_INHERIT),
		Muted:             true,
		MutedUntil:        now + 60_000,
	})
	require.NoError(t, err)

	fgSession := new(presencev1.UserSession)
	fgSession.SetClientState(presencev1.ClientState_CLIENT_STATE_FOREGROUND)
	fgPresence := new(presencev1.UserPresence)
	fgPresence.SetUserId(3)
	fgPresence.SetSessions([]*presencev1.UserSession{fgSession})
	presResp := new(presencev1.ResolveUsersPresenceResponse)
	presResp.SetPresences([]*presencev1.UserPresence{fgPresence})

	provider := &fakePushProvider{
		errs: map[string]error{"u2-stale": push.ErrInvalidToken},
	}
	worker := &pushWorker{
		store:    st,
		presence: &fakePresenceClient{resp: presResp},
		router:   push.NewRouter(map[push.Platform]push.Provider{push.PlatformAPNS: provider}),
		now:      func() int64 { return now },
	}

	raw, err := json.Marshal(eventEnvelope[messagePayload]{
		Type: EventTypeMessageCreated,
		Data: messagePayload{
			MessageID:      "900",
			GuildID:        "100",
			ChannelID:      "200",
			Author:         userProfilePayload{UserID: "1", Name: "Alice"},
			Content:        "hello mentioned users",
			Type:           int32(messagev1.MessageType_MESSAGE_TYPE_DEFAULT),
			MentionUserIDs: []string{"1", "2", "3", "4", "5"},
		},
		IdempotencyKey: "123",
	})
	require.NoError(t, err)
	require.NoError(t, worker.handleRecord(ctx, &kgo.Record{Value: raw}))

	// Only user 2 and user 5 received push attempts.
	var deliveredTo []int64
	for _, tok := range provider.sent {
		deliveredTo = append(deliveredTo, tok.UserID)
	}
	require.ElementsMatch(t, []int64{2, 5}, deliveredTo)
	require.Equal(t, "Alice", provider.note[0].Title)
	require.Equal(t, "hello mentioned users", provider.note[0].Body)

	// Invalid token for user 2 was automatically pruned.
	remaining, err := st.ListUserPushTokens(ctx, 2)
	require.NoError(t, err)
	require.Empty(t, remaining)

	// Suppressed notification message skips all pushes.
	provider.sent = nil
	suppressed, err := json.Marshal(eventEnvelope[messagePayload]{
		Type: EventTypeMessageCreated,
		Data: messagePayload{
			MessageID:      "901",
			GuildID:        "100",
			ChannelID:      "200",
			Author:         userProfilePayload{UserID: "1", Name: "Alice"},
			Content:        "silent",
			Type:           int32(messagev1.MessageType_MESSAGE_TYPE_DEFAULT),
			Flags:          int32(messagev1.MessageFlag_MESSAGE_FLAG_SUPPRESS_NOTIFICATIONS),
			MentionUserIDs: []string{"5"},
		},
		IdempotencyKey: "124",
	})
	require.NoError(t, err)
	require.NoError(t, worker.handleRecord(ctx, &kgo.Record{Value: suppressed}))
	require.Empty(t, provider.sent)
}
