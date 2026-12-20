package server

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/pkg/apierror"
	"github.com/soasurs/cordis/pkg/rpcerror"
)

func TestMessagePushTokenAdapters(t *testing.T) {
	device := new(messagev1.PushDevice)
	device.SetId(501)
	device.SetDeviceId("ios-1")
	device.SetPlatform(messagev1.PushPlatform_PUSH_PLATFORM_APNS)
	device.SetAppId("com.cordis.ios")
	device.SetCreatedAt(1000)
	device.SetUpdatedAt(2000)

	regResp := new(messagev1.RegisterPushTokenResponse)
	regResp.SetDevice(device)
	unregResp := new(messagev1.UnregisterPushTokenResponse)
	unregResp.SetOk(true)
	listResp := new(messagev1.ListPushTokensResponse)
	listResp.SetDevices([]*messagev1.PushDevice{device})

	msgClient := &fakeMessageClient{
		registerPushTokenResp:   regResp,
		unregisterPushTokenResp: unregResp,
		listPushTokensResp:      listResp,
	}
	client, cleanup := newMessageHTTPClient(
		t,
		&fakeAuthenticatorClient{verifyResponse: verifyAccessTokenResponse(1001)},
		msgClient,
		"access-token",
	)
	defer cleanup()

	regReq := new(apiv1.RegisterPushTokenRequest)
	regReq.SetDeviceId("ios-1")
	regReq.SetPlatform(apiv1.PushPlatform_PUSH_PLATFORM_APNS)
	regReq.SetToken("apns-secret-token")
	regReq.SetAppId("com.cordis.ios")
	gotReg, err := client.RegisterPushToken(t.Context(), regReq)
	require.NoError(t, err)
	require.Equal(t, int64(1001), msgClient.registerPushTokenReq.GetUserId())
	require.Equal(t, "apns-secret-token", msgClient.registerPushTokenReq.GetToken())
	require.Equal(t, "ios-1", gotReg.GetDevice().GetDeviceId())

	gotList, err := client.ListPushTokens(t.Context(), new(apiv1.ListPushTokensRequest))
	require.NoError(t, err)
	require.Equal(t, int64(1001), msgClient.listPushTokensReq.GetUserId())
	require.Len(t, gotList.GetDevices(), 1)

	unregReq := new(apiv1.UnregisterPushTokenRequest)
	unregReq.SetDeviceId("ios-1")
	gotUnreg, err := client.UnregisterPushToken(t.Context(), unregReq)
	require.NoError(t, err)
	require.True(t, gotUnreg.GetOk())
	require.Equal(t, int64(1001), msgClient.unregisterPushTokenReq.GetUserId())

	msgClient.registerPushTokenErr = rpcerror.New(codes.ResourceExhausted, rpcerror.MessageDomain, rpcerror.MessageResourceLimitExceeded, "limit reached")
	_, err = client.RegisterPushToken(t.Context(), regReq)
	require.Equal(t, apierror.CodeResourceExhausted, apierror.PublicCode(err))
}
