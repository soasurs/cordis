package server

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	sessionv1 "github.com/soasurs/cordis/gen/session/v1"
	"github.com/soasurs/cordis/pkg/realtime"
)

func TestDispatchGuildMessageFiltersReactionsPinsAndTypingByVisibility(t *testing.T) {
	server := newTestServer()
	visible := testLogicalSession(1001, 9001)
	visible.binding = newBinding("b-1", 1, 4)
	hidden := testLogicalSession(1002, 9001)
	hidden.binding = newBinding("b-2", 1, 4)
	server.addSession(visible, map[int64]*visibilitySnapshot{9001: {accessRevision: 1, channelIDs: []int64{7001}}})
	server.addSession(hidden, map[int64]*visibilitySnapshot{9001: {accessRevision: 1, channelIDs: []int64{7002}}})

	for _, eventType := range []string{realtime.EventMessageReactionAdded, realtime.EventMessagePinned} {
		req := channelEventRequest(9001, 7001, eventType, `{"channel_id":"7001","message_id":"100"}`)
		resp, err := server.DispatchGuildMessageEvent(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, int32(1), resp.GetDelivered())
	}
	require.Len(t, visible.replay, 2)
	require.Equal(t, uint64(2), visible.sequence)
	require.Empty(t, hidden.replay)

	// Drain the 2 sequenced frames from visible's send queue.
	<-visible.binding.send
	<-visible.binding.send

	// Ephemeral typing event reaches only visible user with sequence 0 and no replay mutation.
	typingReq := channelEventRequest(9001, 7001, realtime.EventTypingStarted, `{"channel_id":"7001","actor_user_id":"1003"}`)
	typingReq.GetEvent().SetEphemeral(true)
	resp, err := server.DispatchGuildMessageEvent(t.Context(), typingReq)
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.GetDelivered())
	require.Len(t, visible.replay, 2)
	require.Equal(t, uint64(2), visible.sequence)
	require.Empty(t, hidden.binding.send)

	frame := <-visible.binding.send
	require.Equal(t, int32(opDispatch), frame.GetOpcode())
	require.Equal(t, uint64(0), frame.GetSequence())
	require.Equal(t, realtime.EventTypingStarted, frame.GetType())

	// Subsequent sequenced event keeps unbroken sequence 3.
	nextReq := channelEventRequest(9001, 7001, realtime.EventMessageCreated, `{"channel_id":"7001","id":"101"}`)
	nextReq.GetEvent().SetIdempotencyKey(2)
	resp, err = server.DispatchGuildMessageEvent(t.Context(), nextReq)
	require.NoError(t, err)
	require.Equal(t, int32(1), resp.GetDelivered())
	require.Equal(t, uint64(3), visible.sequence)
	require.Equal(t, uint64(3), visible.replay[2].sequence)
}

func TestDispatchEphemeralUserEventDropsSilentlyWhenQueueFull(t *testing.T) {
	server := newTestServer()
	session := testLogicalSession(1001, 9001)
	b := newBinding("b-full", 1, 1)
	b.send <- new(sessionv1.ConnectResponse)
	session.binding = b
	server.addSession(session, nil)

	req := userEventRequest(1001, realtime.EventTypingStarted, `{"channel_id":"500","user_id":"1001","actor_user_id":"1002"}`)
	req.GetEvent().SetEphemeral(true)
	resp, err := server.DispatchUserEvent(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, int32(0), resp.GetDelivered())
	require.NotNil(t, session.binding)
	require.Equal(t, uint64(0), session.sequence)
	require.Empty(t, session.replay)
}

func TestIdentifyReadyIncludesNotificationSettingsAndDmActivity(t *testing.T) {
	server := newTestServer()
	msgResp := new(messagev1.GetUserReadyStateResponse)
	dm := new(messagev1.DmChannel)
	dm.SetId(501)
	dm.SetUserLo(1001)
	dm.SetUserHi(1002)
	dm.SetCreatedAt(1000)
	dm.SetLastMessageId(8888)
	dm.SetLastActivityAt(2000)
	msgResp.SetDmChannels([]*messagev1.DmChannel{dm})

	setting := new(messagev1.NotificationSetting)
	setting.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	setting.SetTargetId(9001)
	setting.SetNotificationLevel(messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS)
	setting.SetMuted(true)
	setting.SetMutedUntil(99999)
	setting.SetSuppressEveryone(true)
	setting.SetSuppressRoles(false)
	setting.SetUpdatedAt(3000)
	msgResp.SetNotificationSettings([]*messagev1.NotificationSetting{setting})
	server.svcCtx.MessageClient = &fakeMessage{response: msgResp}

	identify := new(sessionv1.Identify)
	identify.SetToken("token")
	session, err := server.identify(t.Context(), "conn-ready-extras", "gw-1", "gen-1", identify)
	require.NoError(t, err)

	var payload readyPayload
	require.NoError(t, json.Unmarshal([]byte(session.replay[0].frame.GetJsonPayload()), &payload))
	require.Len(t, payload.DmChannels, 1)
	require.Equal(t, "8888", payload.DmChannels[0].LastMessageID)
	require.Equal(t, int64(2000), payload.DmChannels[0].LastActivityAt)
	require.Len(t, payload.NotificationSettings, 1)
	require.Equal(t, int32(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD), payload.NotificationSettings[0].ScopeType)
	require.Equal(t, "9001", payload.NotificationSettings[0].TargetID)
	require.Equal(t, int32(messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS), payload.NotificationSettings[0].NotificationLevel)
	require.True(t, payload.NotificationSettings[0].Muted)
	require.Equal(t, int64(99999), payload.NotificationSettings[0].MutedUntil)
	require.True(t, payload.NotificationSettings[0].SuppressEveryone)
	require.Equal(t, int64(3000), payload.NotificationSettings[0].UpdatedAt)
}
