package server

import (
	"context"
	"strconv"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	apiv1connect "github.com/soasurs/cordis/gen/api/v1/apiv1connect"
	authenticatorv1 "github.com/soasurs/cordis/gen/authenticator/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/apierror"
	apiratelimit "github.com/soasurs/cordis/services/api/v1/ratelimit"
	"github.com/soasurs/cordis/services/api/v1/svc"
)

type userServer struct {
	svcCtx *svc.ServiceContext
}

func NewUser(svcCtx *svc.ServiceContext) apiv1connect.UserServiceHandler {
	return &userServer{svcCtx: svcCtx}
}

func (s *userServer) GetCurrentUser(ctx context.Context, _ *apiv1.GetCurrentUserRequest) (*apiv1.GetCurrentUserResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	userReq := new(userv1.GetUserRequest)
	userReq.SetUserId(auth.GetUserId())
	userResp, err := s.svcCtx.UserClient.GetUser(ctx, userReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}

	profileReq := new(userv1.GetUserProfileRequest)
	profileReq.SetUserId(auth.GetUserId())
	profileResp, err := s.svcCtx.UserClient.GetUserProfile(ctx, profileReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}

	resp := new(apiv1.GetCurrentUserResponse)
	resp.SetUser(userToAPI(userResp.GetUser()))
	resp.SetProfile(userProfileToAPI(profileResp.GetProfile()))
	return resp, nil
}

func (s *userServer) GetUserProfile(ctx context.Context, req *apiv1.GetUserProfileRequest) (*apiv1.GetUserProfileResponse, error) {
	if err := apiratelimit.CheckIP(ctx, apiratelimit.PolicyGetUserProfileIP); err != nil {
		return nil, err
	}
	svcReq := new(userv1.GetUserProfileRequest)
	svcReq.SetUserId(req.GetUserId())
	svcResp, err := s.svcCtx.UserClient.GetUserProfile(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.GetUserProfileResponse)
	resp.SetProfile(userProfileToAPI(svcResp.GetProfile()))
	return resp, nil
}

func (s *userServer) CheckEmailAvailability(ctx context.Context, req *apiv1.CheckEmailAvailabilityRequest) (*apiv1.CheckEmailAvailabilityResponse, error) {
	if err := apiratelimit.CheckIP(ctx, apiratelimit.PolicyCheckEmailAvailabilityIP); err != nil {
		return nil, err
	}
	svcReq := new(userv1.CheckEmailAvailabilityRequest)
	svcReq.SetEmail(req.GetEmail())
	svcResp, err := s.svcCtx.UserClient.CheckEmailAvailability(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.CheckEmailAvailabilityResponse)
	resp.SetAvailable(svcResp.GetAvailable())
	return resp, nil
}

func (s *userServer) CheckUsernameAvailability(
	ctx context.Context,
	req *apiv1.CheckUsernameAvailabilityRequest,
) (*apiv1.CheckUsernameAvailabilityResponse, error) {
	if err := apiratelimit.CheckIP(ctx, apiratelimit.PolicyCheckUsernameAvailabilityIP); err != nil {
		return nil, err
	}
	auth, err := optionalAuthenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if auth != nil {
		if err := apiratelimit.CheckKey(
			ctx,
			apiratelimit.PolicyCheckUsernameAvailabilityUser,
			strconv.FormatInt(auth.GetUserId(), 10),
		); err != nil {
			return nil, err
		}
	}
	svcReq := new(userv1.CheckUsernameAvailabilityRequest)
	svcReq.SetUsername(req.GetUsername())
	svcResp, err := s.svcCtx.UserClient.CheckUsernameAvailability(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.CheckUsernameAvailabilityResponse)
	resp.SetAvailable(svcResp.GetAvailable())
	return resp, nil
}

func (s *userServer) GetAvatarUploadConstraints(
	ctx context.Context,
	_ *apiv1.GetAvatarUploadConstraintsRequest,
) (*apiv1.GetAvatarUploadConstraintsResponse, error) {
	if err := apiratelimit.CheckIP(ctx, apiratelimit.PolicyGetAvatarUploadConstraintsIP); err != nil {
		return nil, err
	}
	svcResp, err := s.svcCtx.UserClient.GetAvatarUploadConstraints(ctx, new(userv1.GetAvatarUploadConstraintsRequest))
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	svcConstraints := svcResp.GetConstraints()
	constraints := new(apiv1.AvatarUploadConstraints)
	constraints.SetMaxFileSizeBytes(svcConstraints.GetMaxFileSizeBytes())
	constraints.SetMaxWidth(svcConstraints.GetMaxWidth())
	constraints.SetMaxHeight(svcConstraints.GetMaxHeight())
	constraints.SetMaxPixels(svcConstraints.GetMaxPixels())
	constraints.SetAllowedContentTypes(append([]string(nil), svcConstraints.GetAllowedContentTypes()...))
	resp := new(apiv1.GetAvatarUploadConstraintsResponse)
	resp.SetConstraints(constraints)
	return resp, nil
}

func (s *userServer) RequestEmailChange(ctx context.Context, req *apiv1.RequestEmailChangeRequest) (*apiv1.RequestEmailChangeResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	if err := checkUserPolicy(ctx, apiratelimit.PolicyEmailChangeUser, auth.GetUserId()); err != nil {
		return nil, err
	}

	svcReq := new(authenticatorv1.RequestEmailChangeRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetCurrentSessionId(auth.GetSessionId())
	svcReq.SetCurrentPassword(req.GetCurrentPassword())
	svcReq.SetNewEmail(req.GetNewEmail())
	svcResp, err := s.svcCtx.AuthenticatorClient.RequestEmailChange(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.RequestEmailChangeResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *userServer) UpdateUserProfile(ctx context.Context, req *apiv1.UpdateUserProfileRequest) (*apiv1.UpdateUserProfileResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(userv1.UpdateUserProfileRequest)
	svcReq.SetUserId(auth.GetUserId())
	if req.HasName() {
		svcReq.SetName(req.GetName())
	}
	if req.HasBio() {
		svcReq.SetBio(req.GetBio())
	}
	if req.HasAvatarAssetId() {
		svcReq.SetAvatarAssetId(req.GetAvatarAssetId())
	}
	svcResp, err := s.svcCtx.UserClient.UpdateUserProfile(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UpdateUserProfileResponse)
	resp.SetProfile(userProfileToAPI(svcResp.GetProfile()))
	return resp, nil
}

func (s *userServer) CreateAvatarUpload(
	ctx context.Context,
	req *apiv1.CreateAvatarUploadRequest,
) (*apiv1.CreateAvatarUploadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(userv1.CreateAvatarUploadRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetExpectedSize(req.GetExpectedSize())
	svcReq.SetContentType(req.GetContentType())
	if req.HasIdempotencyKey() {
		svcReq.SetIdempotencyKey(req.GetIdempotencyKey())
	}
	svcResp, err := s.svcCtx.UserClient.CreateAvatarUpload(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.CreateAvatarUploadResponse)
	resp.SetUploadId(svcResp.GetUploadId())
	resp.SetPresignedUrl(svcResp.GetPresignedUrl())
	resp.SetExpiresAt(svcResp.GetExpiresAt())
	resp.SetRequestHeaders(svcResp.GetRequestHeaders())
	resp.SetStatus(uploadStatusToAPI(svcResp.GetStatus()))
	resp.SetIdempotentReplay(svcResp.GetIdempotentReplay())
	return resp, nil
}

func (s *userServer) CompleteAvatarUpload(
	ctx context.Context,
	req *apiv1.CompleteAvatarUploadRequest,
) (*apiv1.CompleteAvatarUploadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(userv1.CompleteAvatarUploadRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetUploadId(req.GetUploadId())
	svcResp, err := s.svcCtx.UserClient.CompleteAvatarUpload(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.CompleteAvatarUploadResponse)
	resp.SetProfile(userProfileToAPI(svcResp.GetProfile()))
	return resp, nil
}

func (s *userServer) AbortAvatarUpload(
	ctx context.Context,
	req *apiv1.AbortAvatarUploadRequest,
) (*apiv1.AbortAvatarUploadResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}
	svcReq := new(userv1.AbortAvatarUploadRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetUploadId(req.GetUploadId())
	if _, err := s.svcCtx.UserClient.AbortAvatarUpload(ctx, svcReq); err != nil {
		return nil, apierror.FromRPC(err)
	}
	return new(apiv1.AbortAvatarUploadResponse), nil
}

func (s *userServer) ChangePassword(ctx context.Context, req *apiv1.ChangePasswordRequest) (*apiv1.ChangePasswordResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	// Credentials are owned by the authenticator, which verifies the old
	// password, replaces it, and revokes the other sessions atomically.
	svcReq := new(authenticatorv1.ChangePasswordRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetCurrentSessionId(auth.GetSessionId())
	svcReq.SetOldPassword(req.GetOldPassword())
	svcReq.SetNewPassword(req.GetNewPassword())
	svcResp, err := s.svcCtx.AuthenticatorClient.ChangePassword(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.ChangePasswordResponse)
	resp.SetOk(svcResp.GetOk())
	return resp, nil
}

func (s *userServer) UpdateUsername(ctx context.Context, req *apiv1.UpdateUsernameRequest) (*apiv1.UpdateUsernameResponse, error) {
	auth, err := authenticate(ctx, s.svcCtx.AuthenticatorClient)
	if err != nil {
		return nil, err
	}

	svcReq := new(userv1.UpdateUsernameRequest)
	svcReq.SetUserId(auth.GetUserId())
	svcReq.SetUsername(req.GetUsername())
	svcResp, err := s.svcCtx.UserClient.UpdateUsername(ctx, svcReq)
	if err != nil {
		return nil, apierror.FromRPC(err)
	}
	resp := new(apiv1.UpdateUsernameResponse)
	resp.SetProfile(userProfileToAPI(svcResp.GetProfile()))
	return resp, nil
}

func userToAPI(user *userv1.User) *apiv1.User {
	if user == nil {
		return nil
	}
	resp := new(apiv1.User)
	resp.SetUserId(user.GetUserId())
	resp.SetEmail(user.GetEmail())
	resp.SetCreatedAt(user.GetCreatedAt())
	resp.SetUpdatedAt(user.GetUpdatedAt())
	resp.SetEmailVerifiedAt(user.GetEmailVerifiedAt())
	return resp
}

func userProfileToAPI(profile *userv1.UserProfile) *apiv1.UserProfile {
	if profile == nil {
		return nil
	}
	resp := new(apiv1.UserProfile)
	resp.SetUserId(profile.GetUserId())
	resp.SetUsername(profile.GetUsername())
	resp.SetName(profile.GetName())
	resp.SetBio(profile.GetBio())
	resp.SetAvatarAssetId(profile.GetAvatarAssetId())
	resp.SetCreatedAt(profile.GetCreatedAt())
	resp.SetUpdatedAt(profile.GetUpdatedAt())
	return resp
}
