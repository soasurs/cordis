package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/zeromicro/go-zero/core/logx"

	"github.com/soasurs/cordis/services/media/v1/internal/objectstore"
	"github.com/soasurs/cordis/services/media/v1/internal/store"
)

const (
	minStuckCompletingAge      = 10 * time.Minute
	idempotencyCleanupBatchCap = 1000
)

// CleanupExpired expires created uploads past their deadline, fails stuck
// completing uploads, garbage-collects unattached or unreferenced READY assets
// past their retention windows, and sweeps expired idempotency keys.
func (s *MediaServer) CleanupExpired(ctx context.Context) error {
	now := time.Now().UnixMilli()
	return errors.Join(
		s.cleanupExpiredCreatedUploads(ctx, now),
		s.cleanupStuckCompletingUploads(ctx, now),
		s.CleanupOrphanReadyAssets(ctx, now),
		s.cleanupExpiredIdempotencyKeys(ctx, now),
	)
}

func (s *MediaServer) cleanupExpiredCreatedUploads(ctx context.Context, now int64) error {
	assets, err := s.svcCtx.Store.ListExpiredUploads(ctx, now)
	if err != nil {
		return fmt.Errorf("list expired uploads: %w", err)
	}
	for _, candidate := range assets {
		lockedStore, unlock, err := s.svcCtx.Store.AcquireAssetLock(ctx, candidate.ID)
		if err != nil {
			return fmt.Errorf("lock expired upload %d: %w", candidate.ID, err)
		}
		asset, getErr := lockedStore.GetAsset(ctx, candidate.ID)
		if getErr == nil &&
			asset.Status == store.StatusCreated &&
			asset.ExpiresAt > 0 &&
			asset.ExpiresAt <= time.Now().UnixMilli() {
			asset.Status = store.StatusExpired
			if updateErr := lockedStore.UpdateAsset(ctx, asset); updateErr != nil {
				unlock()
				return fmt.Errorf("expire upload %d: %w", candidate.ID, updateErr)
			}
			s.deleteUploadObject(asset)
		}
		unlock()
		if getErr != nil && !errors.Is(getErr, store.ErrNotFound) {
			return fmt.Errorf("reload expired upload %d: %w", candidate.ID, getErr)
		}
	}
	return nil
}

func (s *MediaServer) cleanupStuckCompletingUploads(ctx context.Context, now int64) error {
	stuckAge := max(minStuckCompletingAge, 2*s.svcCtx.Cfg.Media.ImageProcessingTimeout())
	stuckBefore := now - stuckAge.Milliseconds()
	assets, err := s.svcCtx.Store.ListStuckCompletingUploads(ctx, stuckBefore)
	if err != nil {
		return fmt.Errorf("list stuck completing uploads: %w", err)
	}
	for _, candidate := range assets {
		lockedStore, unlock, err := s.svcCtx.Store.AcquireAssetLock(ctx, candidate.ID)
		if err != nil {
			return fmt.Errorf("lock stuck completing upload %d: %w", candidate.ID, err)
		}
		asset, getErr := lockedStore.GetAsset(ctx, candidate.ID)
		if getErr == nil &&
			asset.Status == store.StatusCompleting &&
			asset.UpdatedAt > 0 &&
			asset.UpdatedAt <= stuckBefore {
			asset.Status = store.StatusFailed
			asset.ErrorMessage = "upload completion timed out"
			if updateErr := lockedStore.UpdateAsset(ctx, asset); updateErr != nil {
				unlock()
				return fmt.Errorf("fail stuck completing upload %d: %w", candidate.ID, updateErr)
			}
			s.deleteUploadObject(asset)
		}
		unlock()
		if getErr != nil && !errors.Is(getErr, store.ErrNotFound) {
			return fmt.Errorf("reload stuck completing upload %d: %w", candidate.ID, getErr)
		}
	}
	return nil
}

// CleanupOrphanReadyAssets soft-deletes READY assets with no durable references
// past their unattached or unreferenced grace window and removes their objects.
func (s *MediaServer) CleanupOrphanReadyAssets(ctx context.Context, now int64) error {
	unattachedBefore := now - s.svcCtx.Cfg.Media.UnattachedReadyAssetTTL().Milliseconds()
	unreferencedBefore := now - s.svcCtx.Cfg.Media.UnreferencedReadyAssetGrace().Milliseconds()
	assets, err := s.svcCtx.Store.ListOrphanReadyAssets(ctx, unattachedBefore, unreferencedBefore)
	if err != nil {
		return fmt.Errorf("list orphan ready assets: %w", err)
	}
	for _, candidate := range assets {
		deletedAsset, deleted, deleteErr := s.svcCtx.Store.SoftDeleteOrphanReadyAsset(
			ctx,
			candidate.ID,
			unattachedBefore,
			unreferencedBefore,
			now,
		)
		if deleteErr != nil {
			return fmt.Errorf("soft delete orphan ready asset %d: %w", candidate.ID, deleteErr)
		}
		if deleted && deletedAsset != nil {
			s.deletePublishedObject(ctx, deletedAsset)
		}
	}
	return nil
}

func (s *MediaServer) cleanupExpiredIdempotencyKeys(ctx context.Context, now int64) error {
	if _, err := s.svcCtx.Store.DeleteExpiredIdempotencyKeys(ctx, now, idempotencyCleanupBatchCap); err != nil {
		return fmt.Errorf("cleanup expired media idempotency keys: %w", err)
	}
	return nil
}

func (s *MediaServer) getUpload(
	ctx context.Context,
	assetStore store.AssetStore,
	uploadID int64,
) (*store.Asset, error) {
	asset, err := assetStore.GetAsset(ctx, uploadID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, errUploadNotFound
		}
		return nil, fmt.Errorf("get asset: %w", err)
	}
	return asset, nil
}

func (s *MediaServer) deleteUploadObject(asset *store.Asset) {
	deleteCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.uploadObjectStore(asset).DeleteObject(deleteCtx, uploadObjectKey(asset))
}

func (s *MediaServer) deletePublishedObject(ctx context.Context, asset *store.Asset) {
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if asset.PublishedKey != "" {
		if err := s.publishedObjectStore(asset).DeleteObject(deleteCtx, asset.PublishedKey); err != nil {
			logx.WithContext(ctx).Errorw("delete published orphan asset object",
				logx.Field("asset_id", asset.ID),
				logx.Field("key", asset.PublishedKey),
				logx.Field("err", err),
			)
		}
	}
	if asset.StagingKey != "" {
		if err := s.svcCtx.StagingObjectStore.DeleteObject(deleteCtx, asset.StagingKey); err != nil {
			logx.WithContext(ctx).Errorw("delete staging orphan asset object",
				logx.Field("asset_id", asset.ID),
				logx.Field("key", asset.StagingKey),
				logx.Field("err", err),
			)
		}
	}
}

func (s *MediaServer) uploadObjectStore(asset *store.Asset) objectstore.ObjectStore {
	if asset.Kind == store.KindMessageAttachment {
		return s.svcCtx.AttachmentObjectStore
	}
	return s.svcCtx.StagingObjectStore
}

func (s *MediaServer) publishedObjectStore(asset *store.Asset) objectstore.ObjectStore {
	if asset.Kind.IsImage() {
		return s.svcCtx.PublicObjectStore
	}
	return s.svcCtx.AttachmentObjectStore
}

func (s *MediaServer) storageBackend() string {
	if backend := strings.TrimSpace(s.svcCtx.Cfg.ObjectStore.Backend); backend != "" {
		return backend
	}
	return "s3"
}
