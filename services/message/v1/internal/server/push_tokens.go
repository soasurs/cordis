package server

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"strings"
	"unicode/utf8"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

const (
	maxPushDeviceIDRunes   = 255
	maxPushAppIDRunes      = 255
	maxPushTokenBytes      = 4096
	maxWebPushEndpointSize = 2048
	maxWebPushKeyBytes     = 512
)

func (s *messageServer) RegisterPushToken(
	ctx context.Context,
	req *messagev1.RegisterPushTokenRequest,
) (*messagev1.RegisterPushTokenResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	deviceID := strings.TrimSpace(req.GetDeviceId())
	if deviceID == "" || utf8.RuneCountInString(deviceID) > maxPushDeviceIDRunes {
		return nil, invalidRequest("device id is invalid")
	}
	appID := strings.TrimSpace(req.GetAppId())
	if utf8.RuneCountInString(appID) > maxPushAppIDRunes {
		return nil, invalidRequest("app id is too long")
	}

	platform := req.GetPlatform()
	token := strings.TrimSpace(req.GetToken())
	endpoint := strings.TrimSpace(req.GetWebPushEndpoint())
	p256dh := strings.TrimSpace(req.GetWebPushP256Dh())
	auth := strings.TrimSpace(req.GetWebPushAuth())

	switch platform {
	case messagev1.PushPlatform_PUSH_PLATFORM_APNS, messagev1.PushPlatform_PUSH_PLATFORM_FCM:
		if token == "" || len(token) > maxPushTokenBytes {
			return nil, invalidRequest("push token is invalid")
		}
		if endpoint != "" || p256dh != "" || auth != "" {
			return nil, invalidRequest("web push fields are not allowed for native push platforms")
		}
	case messagev1.PushPlatform_PUSH_PLATFORM_WEB_PUSH:
		if token != "" {
			return nil, invalidRequest("native token is not allowed for web push platform")
		}
		if err := validateWebPushEndpoint(endpoint); err != nil {
			return nil, err
		}
		if p256dh == "" || len(p256dh) > maxWebPushKeyBytes {
			return nil, invalidRequest("web push p256dh key is invalid")
		}
		if auth == "" || len(auth) > maxWebPushKeyBytes {
			return nil, invalidRequest("web push auth secret is invalid")
		}
	default:
		return nil, invalidRequest("push platform is invalid")
	}

	now := timeNowMilli()
	var stored *model.PushToken
	err := s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		_, err := txStore.GetPushToken(ctx, req.GetUserId(), deviceID)
		if errors.Is(err, sql.ErrNoRows) {
			count, countErr := txStore.CountUserPushTokens(ctx, req.GetUserId())
			if countErr != nil {
				return countErr
			}
			if count >= s.svcCtx.Cfg.Push.MaxDevices() {
				return resourceLimitExceeded("push device limit reached")
			}
		} else if err != nil {
			return err
		}
		stored, err = txStore.UpsertPushToken(ctx, &model.PushToken{
			ID:              s.svcCtx.Snowflake.Generate().Int64(),
			UserID:          req.GetUserId(),
			DeviceID:        deviceID,
			Platform:        int16(platform),
			Token:           token,
			WebPushEndpoint: endpoint,
			WebPushP256DH:   p256dh,
			WebPushAuth:     auth,
			AppID:           appID,
			CreatedAt:       now,
			UpdatedAt:       now,
		})
		return err
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(messagev1.RegisterPushTokenResponse)
	resp.SetDevice(pushDeviceToProto(stored))
	return resp, nil
}

func (s *messageServer) UnregisterPushToken(
	ctx context.Context,
	req *messagev1.UnregisterPushTokenRequest,
) (*messagev1.UnregisterPushTokenResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	deviceID := strings.TrimSpace(req.GetDeviceId())
	if deviceID == "" {
		return nil, invalidRequest("device id is required")
	}
	removed, err := s.svcCtx.Store.DeletePushToken(ctx, req.GetUserId(), deviceID)
	if err != nil {
		return nil, mapStoreError(err)
	}
	resp := new(messagev1.UnregisterPushTokenResponse)
	resp.SetOk(removed)
	return resp, nil
}

func (s *messageServer) ListPushTokens(
	ctx context.Context,
	req *messagev1.ListPushTokensRequest,
) (*messagev1.ListPushTokensResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	tokens, err := s.svcCtx.Store.ListUserPushTokens(ctx, req.GetUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	devices := make([]*messagev1.PushDevice, 0, len(tokens))
	for _, token := range tokens {
		devices = append(devices, pushDeviceToProto(token))
	}
	resp := new(messagev1.ListPushTokensResponse)
	resp.SetDevices(devices)
	return resp, nil
}

func pushDeviceToProto(token *model.PushToken) *messagev1.PushDevice {
	device := new(messagev1.PushDevice)
	device.SetId(token.ID)
	device.SetDeviceId(token.DeviceID)
	device.SetPlatform(messagev1.PushPlatform(token.Platform))
	device.SetAppId(token.AppID)
	device.SetCreatedAt(token.CreatedAt)
	device.SetUpdatedAt(token.UpdatedAt)
	return device
}

func validateWebPushEndpoint(raw string) error {
	if raw == "" || len(raw) > maxWebPushEndpointSize {
		return invalidRequest("web push endpoint is invalid")
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" {
		return invalidRequest("web push endpoint must be an https URL")
	}
	return nil
}
