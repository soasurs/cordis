package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/soasurs/cordis/gen/media/v1"
	"github.com/soasurs/cordis/services/media/v1/internal/store"
)

func (s *MediaServer) AttachAssetReferences(
	ctx context.Context,
	req *mediav1.AttachAssetReferencesRequest,
) (*mediav1.AttachAssetReferencesResponse, error) {
	ownerType, err := ownerTypeToKind(req.GetOwnerType())
	if err != nil {
		return nil, err
	}
	if req.GetOwnerId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "owner id must be positive")
	}
	assetIDs := req.GetAssetIds()
	for _, id := range assetIDs {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "asset id must be positive")
		}
	}
	if err := s.svcCtx.Store.AttachAssetReferences(ctx, ownerType, req.GetOwnerId(), assetIDs, time.Now().UnixMilli()); err != nil {
		return nil, mapReferenceStoreError(err)
	}
	return new(mediav1.AttachAssetReferencesResponse), nil
}

func (s *MediaServer) SyncAssetReferences(
	ctx context.Context,
	req *mediav1.SyncAssetReferencesRequest,
) (*mediav1.SyncAssetReferencesResponse, error) {
	ownerType, err := ownerTypeToKind(req.GetOwnerType())
	if err != nil {
		return nil, err
	}
	if req.GetOwnerId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "owner id must be positive")
	}
	assetIDs := req.GetAssetIds()
	for _, id := range assetIDs {
		if id <= 0 {
			return nil, status.Error(codes.InvalidArgument, "asset id must be positive")
		}
	}
	if err := s.svcCtx.Store.SyncAssetReferences(ctx, ownerType, req.GetOwnerId(), assetIDs, time.Now().UnixMilli()); err != nil {
		return nil, mapReferenceStoreError(err)
	}
	return new(mediav1.SyncAssetReferencesResponse), nil
}

func ownerTypeToKind(ownerType mediav1.AssetOwnerType) (store.Kind, error) {
	switch ownerType {
	case mediav1.AssetOwnerType_ASSET_OWNER_TYPE_USER_AVATAR:
		return store.KindUserAvatar, nil
	case mediav1.AssetOwnerType_ASSET_OWNER_TYPE_GUILD_ICON:
		return store.KindGuildIcon, nil
	case mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT:
		return store.KindMessageAttachment, nil
	default:
		return "", status.Error(codes.InvalidArgument, "owner type is required")
	}
}

func mapReferenceStoreError(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return errAssetNotFound
	}
	if errors.Is(err, store.ErrInvalidState) {
		return errAssetNotReady
	}
	return fmt.Errorf("update asset references: %w", err)
}
