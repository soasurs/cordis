package server

import (
	"context"
	"strings"

	"google.golang.org/grpc/codes"

	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/rpcerror"
	"github.com/soasurs/cordis/services/user/v1/internal/eventoutbox"
	"github.com/soasurs/cordis/services/user/v1/internal/model"
	"github.com/soasurs/cordis/services/user/v1/internal/store"
)

const maxUserProfileBatch = 100

func (s *userServer) GetUserProfile(ctx context.Context, req *userv1.GetUserProfileRequest) (*userv1.GetUserProfileResponse, error) {
	profile, err := s.svcCtx.Store.GetUserProfile(ctx, req.GetUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(userv1.GetUserProfileResponse)
	resp.SetProfile(userProfileToProto(profile))
	return resp, nil
}

func (s *userServer) BatchGetUserProfiles(ctx context.Context, req *userv1.BatchGetUserProfilesRequest) (*userv1.BatchGetUserProfilesResponse, error) {
	userIDs := req.GetUserIds()
	if len(userIDs) > maxUserProfileBatch {
		return nil, errProfileBatchTooLarge
	}
	uniqueUserIDs := make([]int64, 0, len(userIDs))
	seen := make(map[int64]struct{}, len(userIDs))
	for _, userID := range userIDs {
		if userID <= 0 {
			return nil, errUserIDRequired
		}
		if _, ok := seen[userID]; ok {
			continue
		}
		seen[userID] = struct{}{}
		uniqueUserIDs = append(uniqueUserIDs, userID)
	}

	resp := new(userv1.BatchGetUserProfilesResponse)
	if len(uniqueUserIDs) == 0 {
		return resp, nil
	}
	profiles, err := s.svcCtx.Store.ListUserProfiles(ctx, uniqueUserIDs)
	if err != nil {
		return nil, mapStoreError(err)
	}
	resp.SetProfiles(userProfilesToProto(profiles))
	return resp, nil
}

func (s *userServer) GetUserProfileByUsername(ctx context.Context, req *userv1.GetUserProfileByUsernameRequest) (*userv1.GetUserProfileByUsernameResponse, error) {
	username := normalizeUsername(req.GetUsername())
	if err := validateUsername(username); err != nil {
		return nil, err
	}

	profile, err := s.svcCtx.Store.GetUserProfileByUsername(ctx, username)
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(userv1.GetUserProfileByUsernameResponse)
	resp.SetProfile(userProfileToProto(profile))
	return resp, nil
}

func (s *userServer) UpdateUserProfile(ctx context.Context, req *userv1.UpdateUserProfileRequest) (*userv1.UpdateUserProfileResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, errUserIDRequired
	}
	if !req.HasName() && !req.HasBio() && !req.HasAvatarAssetId() {
		return nil, errUpdateFieldsRequired
	}

	params := store.UpdateUserProfileParams{UserID: req.GetUserId()}
	if req.HasName() {
		name := strings.TrimSpace(req.GetName())
		if err := validateName(name); err != nil {
			return nil, err
		}
		params.Name = &name
	}
	if req.HasBio() {
		bio := req.GetBio()
		if err := validateBio(bio); err != nil {
			return nil, err
		}
		params.Bio = &bio
	}

	var avatarAssetIDToSync *int64
	if req.HasAvatarAssetId() {
		assetID := req.GetAvatarAssetId()
		if assetID < 0 {
			return nil, errAvatarAssetIDInvalid
		}
		if assetID > 0 {
			mountedID, err := s.mountAvatarAsset(ctx, req.GetUserId(), assetID)
			if err != nil {
				return nil, err
			}
			if err := s.attachAvatarReference(ctx, req.GetUserId(), mountedID); err != nil {
				return nil, err
			}
			assetID = mountedID
		}
		params.AvatarAssetID = &assetID
		avatarAssetIDToSync = &assetID
	}

	var profile *model.UserProfile
	err := s.svcCtx.Store.Transact(ctx, func(tx store.Store) error {
		updated, err := tx.UpdateUserProfile(ctx, params)
		if err != nil {
			return err
		}
		profile = updated
		event, err := newUserProfileUpdatedEvent(updated, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueUserEvents(
			ctx,
			tx,
			[]userEvent{event},
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.Shards(),
			eventoutbox.UserNotifyChannel,
		)
	})
	if err != nil {
		if avatarAssetIDToSync != nil && *avatarAssetIDToSync > 0 {
			s.reconcileAvatarReferenceBestEffort(ctx, req.GetUserId())
		}
		return nil, mapStoreError(err)
	}
	if avatarAssetIDToSync != nil {
		s.syncAvatarReferenceBestEffort(ctx, req.GetUserId(), *avatarAssetIDToSync)
	}

	resp := new(userv1.UpdateUserProfileResponse)
	resp.SetProfile(userProfileToProto(profile))
	return resp, nil
}

func (s *userServer) UpdateUsername(ctx context.Context, req *userv1.UpdateUsernameRequest) (*userv1.UpdateUsernameResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, errUserIDRequired
	}
	username := normalizeUsername(req.GetUsername())
	if err := validateUsername(username); err != nil {
		return nil, err
	}

	var profile *model.UserProfile
	err := s.svcCtx.Store.Transact(ctx, func(tx store.Store) error {
		updated, err := tx.UpdateUsername(ctx, req.GetUserId(), username)
		if err != nil {
			return err
		}
		profile = updated
		event, err := newUserProfileUpdatedEvent(updated, s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueUserEvents(
			ctx,
			tx,
			[]userEvent{event},
			s.svcCtx.Cfg.Kafka.EventTopic(),
			s.svcCtx.Cfg.Outbox.Shards(),
			eventoutbox.UserNotifyChannel,
		)
	})
	if err != nil {
		if isUsernameViolation(err) {
			return nil, rpcerror.New(codes.AlreadyExists, rpcerror.UserDomain, rpcerror.UserUsernameTaken, "username is already taken")
		}
		return nil, mapStoreError(err)
	}

	resp := new(userv1.UpdateUsernameResponse)
	resp.SetProfile(userProfileToProto(profile))
	return resp, nil
}
