package server

import (
	"context"
	"testing"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/apierror"
	"github.com/soasurs/cordis/pkg/rpcerror"
)

func TestReactionRPCsAndProfileHydration(t *testing.T) {
	authClient := &fakeAuthenticatorClient{verifyResponse: verifyAccessTokenResponse(1001)}
	batchResp := new(userv1.BatchGetUserProfilesResponse)
	batchResp.SetProfiles([]*userv1.UserProfile{internalUserProfile()})
	userClient := &fakeUserClient{batchGetUserProfilesResponse: batchResp}
	addResp := new(messagev1.AddReactionResponse)
	r := new(messagev1.MessageReaction)
	r.SetEmoji("👍")
	r.SetCount(3)
	r.SetMe(true)
	addResp.SetReaction(r)

	rmResp := new(messagev1.RemoveReactionResponse)
	r2 := new(messagev1.MessageReaction)
	r2.SetEmoji("👍")
	r2.SetCount(2)
	r2.SetMe(false)
	rmResp.SetReaction(r2)

	listResp := new(messagev1.ListReactionUsersResponse)
	listResp.SetUserIds([]int64{1001})
	listResp.SetNextCursor("next-tok")

	msgClient := &fakeMessageClient{
		addReactionResponse:       addResp,
		removeReactionResponse:    rmResp,
		listReactionUsersResponse: listResp,
	}
	client, closeServer := newMessageHTTPClientWithUser(t, authClient, userClient, msgClient, "access-token")
	defer closeServer()

	// AddReaction
	addReq := new(apiv1.AddReactionRequest)
	addReq.SetChannelId(7001)
	addReq.SetMessageId(4001)
	addReq.SetEmoji("👍")
	gotAdd, err := client.AddReaction(context.Background(), addReq)
	require.NoError(t, err)
	require.Equal(t, int64(1001), msgClient.addReactionRequest.GetUserId())
	require.Equal(t, int32(3), gotAdd.GetReaction().GetCount())
	require.True(t, gotAdd.GetReaction().GetMe())

	// RemoveReaction without user_id keeps target_user_id absent
	rmReq := new(apiv1.RemoveReactionRequest)
	rmReq.SetChannelId(7001)
	rmReq.SetMessageId(4001)
	rmReq.SetEmoji("👍")
	gotRm, err := client.RemoveReaction(context.Background(), rmReq)
	require.NoError(t, err)
	require.Equal(t, int64(1001), msgClient.removeReactionRequest.GetActorUserId())
	require.False(t, msgClient.removeReactionRequest.HasTargetUserId())
	require.Equal(t, int32(2), gotRm.GetReaction().GetCount())

	// RemoveReaction with user_id forwards target_user_id presence
	rmReq.SetUserId(2002)
	_, err = client.RemoveReaction(context.Background(), rmReq)
	require.NoError(t, err)
	require.True(t, msgClient.removeReactionRequest.HasTargetUserId())
	require.Equal(t, int64(2002), msgClient.removeReactionRequest.GetTargetUserId())

	// ListReactionUsers hydrates profiles and forwards cursor
	listReq := new(apiv1.ListReactionUsersRequest)
	listReq.SetChannelId(7001)
	listReq.SetMessageId(4001)
	listReq.SetEmoji("👍")
	listReq.SetCursor("cur-1")
	listReq.SetLimit(10)
	gotList, err := client.ListReactionUsers(context.Background(), listReq)
	require.NoError(t, err)
	require.Equal(t, "cur-1", msgClient.listReactionUsersRequest.GetCursor())
	require.Equal(t, "next-tok", gotList.GetNextCursor())
	require.Len(t, gotList.GetUsers(), 1)
	require.Equal(t, int64(1001), gotList.GetUsers()[0].GetUserId())
}

func TestPinAndTypingAndNotificationRPCs(t *testing.T) {
	authClient := &fakeAuthenticatorClient{verifyResponse: verifyAccessTokenResponse(1001)}

	pinResp := new(messagev1.PinMessageResponse)
	pinResp.SetPinned(true)
	pinResp.SetPinnedAt(5555)
	unpinResp := new(messagev1.UnpinMessageResponse)
	unpinResp.SetUnpinned(true)

	msg := internalMessage()
	msg.SetPinned(true)
	rx := new(messagev1.MessageReaction)
	rx.SetEmoji("🔥")
	rx.SetCount(1)
	rx.SetMe(true)
	msg.SetReactions([]*messagev1.MessageReaction{rx})

	pinItem := new(messagev1.PinnedMessage)
	pinItem.SetMessage(msg)
	pinItem.SetPinnedByUserId(1001)
	pinItem.SetPinnedAt(5555)
	listPinsResp := new(messagev1.ListPinnedMessagesResponse)
	listPinsResp.SetItems([]*messagev1.PinnedMessage{pinItem})
	listPinsResp.SetAuthors([]*userv1.UserProfile{internalUserProfile()})

	typingResp := new(messagev1.TriggerTypingResponse)
	typingResp.SetExpiresAt(9999)

	ns := new(messagev1.NotificationSetting)
	ns.SetScopeType(messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	ns.SetTargetId(9001)
	ns.SetNotificationLevel(messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS)
	ns.SetMuted(true)
	ns.SetMutedUntil(8888)
	ns.SetSuppressEveryone(true)
	ns.SetUpdatedAt(7777)
	listNSResp := new(messagev1.ListNotificationSettingsResponse)
	listNSResp.SetSettings([]*messagev1.NotificationSetting{ns})
	updNSResp := new(messagev1.UpdateNotificationSettingResponse)
	updNSResp.SetSetting(ns)

	msgClient := &fakeMessageClient{
		pinMessageResponse:                pinResp,
		unpinMessageResponse:              unpinResp,
		listPinnedMessagesResponse:        listPinsResp,
		triggerTypingResponse:             typingResp,
		listNotificationSettingsResponse:  listNSResp,
		updateNotificationSettingResponse: updNSResp,
	}
	client, closeServer := newMessageHTTPClient(t, authClient, msgClient, "access-token")
	defer closeServer()

	// Pin & Unpin
	pinReq := new(apiv1.PinMessageRequest)
	pinReq.SetChannelId(7001)
	pinReq.SetMessageId(4001)
	gotPin, err := client.PinMessage(context.Background(), pinReq)
	require.NoError(t, err)
	require.True(t, gotPin.GetPinned())
	require.Equal(t, int64(5555), gotPin.GetPinnedAt())

	unpinReq := new(apiv1.UnpinMessageRequest)
	unpinReq.SetChannelId(7001)
	unpinReq.SetMessageId(4001)
	gotUnpin, err := client.UnpinMessage(context.Background(), unpinReq)
	require.NoError(t, err)
	require.True(t, gotUnpin.GetUnpinned())

	// ListPinnedMessages hydrates author, pinned, and reactions
	listPinsReq := new(apiv1.ListPinnedMessagesRequest)
	listPinsReq.SetChannelId(7001)
	gotPins, err := client.ListPinnedMessages(context.Background(), listPinsReq)
	require.NoError(t, err)
	require.Len(t, gotPins.GetItems(), 1)
	require.True(t, gotPins.GetItems()[0].GetMessage().GetPinned())
	require.Len(t, gotPins.GetItems()[0].GetMessage().GetReactions(), 1)
	require.Equal(t, int64(1001), gotPins.GetItems()[0].GetMessage().GetAuthor().GetUserId())

	// TriggerTyping
	typingReq := new(apiv1.TriggerTypingRequest)
	typingReq.SetChannelId(7001)
	gotTyping, err := client.TriggerTyping(context.Background(), typingReq)
	require.NoError(t, err)
	require.Equal(t, int64(9999), gotTyping.GetExpiresAt())

	// ListNotificationSettings
	gotNSList, err := client.ListNotificationSettings(context.Background(), new(apiv1.ListNotificationSettingsRequest))
	require.NoError(t, err)
	require.Len(t, gotNSList.GetSettings(), 1)
	require.Equal(t, int64(9001), gotNSList.GetSettings()[0].GetTargetId())

	// UpdateNotificationSetting preserves field presence
	updReq := new(apiv1.UpdateNotificationSettingRequest)
	updReq.SetScopeType(apiv1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD)
	updReq.SetTargetId(9001)
	updReq.SetSuppressEveryone(true)
	gotUpd, err := client.UpdateNotificationSetting(context.Background(), updReq)
	require.NoError(t, err)
	require.True(t, msgClient.updateNotificationSettingRequest.HasSuppressEveryone())
	require.False(t, msgClient.updateNotificationSettingRequest.HasMuted())
	require.False(t, msgClient.updateNotificationSettingRequest.HasMutedUntil())
	require.False(t, msgClient.updateNotificationSettingRequest.HasNotificationLevel())
	require.False(t, msgClient.updateNotificationSettingRequest.HasSuppressRoles())
	require.True(t, gotUpd.GetSetting().GetSuppressEveryone())

	// dmChannelToAPI forwards last_message_id and last_activity_at
	dm := new(messagev1.DmChannel)
	dm.SetId(501)
	dm.SetUserLo(1001)
	dm.SetUserHi(2002)
	dm.SetCreatedAt(100)
	dm.SetLastMessageId(777)
	dm.SetLastActivityAt(200)
	apiDM := dmChannelToAPI(dm, 1001)
	require.Equal(t, int64(777), apiDM.GetLastMessageId())
	require.Equal(t, int64(200), apiDM.GetLastActivityAt())

	// Error mapping via apierror.FromRPC
	msgClient.addReactionError = rpcerror.New(codes.ResourceExhausted, rpcerror.MessageDomain, rpcerror.MessageResourceLimitExceeded, "limit")
	addReq := new(apiv1.AddReactionRequest)
	addReq.SetChannelId(7001)
	addReq.SetMessageId(4001)
	addReq.SetEmoji("😀")
	_, err = client.AddReaction(context.Background(), addReq)
	require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(err))
	require.Equal(t, apierror.CodeResourceExhausted, publicErrorInfo(t, err).GetCode())
}
