package server

import (
	"context"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/pkg/apierror"
)

func (s *messageServer) RegisterPushToken(
	ctx context.Context,
	req *apiv1.RegisterPushTokenRequest,
) (*apiv1.RegisterPushTokenResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.RegisterPushTokenRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetDeviceId(req.GetDeviceId())
	svcReq.SetPlatform(messagev1.PushPlatform(req.GetPlatform()))
	if req.HasToken() {
		svcReq.SetToken(req.GetToken())
	}
	if req.HasWebPushEndpoint() {
		svcReq.SetWebPushEndpoint(req.GetWebPushEndpoint())
	}
	if req.HasWebPushP256Dh() {
		svcReq.SetWebPushP256Dh(req.GetWebPushP256Dh())
	}
	if req.HasWebPushAuth() {
		svcReq.SetWebPushAuth(req.GetWebPushAuth())
	}
	if req.HasAppId() {
		svcReq.SetAppId(req.GetAppId())
	}
	svcResp, err := s.svcCtx.MessageClient.RegisterPushToken(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.RegisterPushTokenResponse)
	resp.SetDevice(pushDeviceToAPI(svcResp.GetDevice()))
	return resp, nil
}

func (s *messageServer) UnregisterPushToken(
	ctx context.Context,
	req *apiv1.UnregisterPushTokenRequest,
) (*apiv1.UnregisterPushTokenResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.UnregisterPushTokenRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetDeviceId(req.GetDeviceId())
	svcResp, err := s.svcCtx.MessageClient.UnregisterPushToken(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UnregisterPushTokenResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *messageServer) ListPushTokens(
	ctx context.Context,
	_ *apiv1.ListPushTokensRequest,
) (*apiv1.ListPushTokensResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(messagev1.ListPushTokensRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcResp, err := s.svcCtx.MessageClient.ListPushTokens(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	devices := make([]*apiv1.PushDevice, 0, len(svcResp.GetDevices()))
	for _, device := range svcResp.GetDevices() {
		devices = append(devices, pushDeviceToAPI(device))
	}
	resp := new(apiv1.ListPushTokensResponse)
	resp.SetDevices(devices)
	return resp, nil
}

func pushDeviceToAPI(device *messagev1.PushDevice) *apiv1.PushDevice {
	if device == nil {
		return nil
	}
	value := new(apiv1.PushDevice)
	value.SetId(device.GetId())
	value.SetDeviceId(device.GetDeviceId())
	value.SetPlatform(apiv1.PushPlatform(device.GetPlatform()))
	value.SetAppId(device.GetAppId())
	value.SetCreatedAt(device.GetCreatedAt())
	value.SetUpdatedAt(device.GetUpdatedAt())
	return value
}
