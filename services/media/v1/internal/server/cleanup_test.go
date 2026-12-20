package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mediav1 "github.com/soasurs/cordis/gen/media/v1"
	"github.com/soasurs/cordis/services/media/v1/internal/store"
)

func TestCleanupExpiredRechecksStateUnderLock(t *testing.T) {
	srv, assets, objects := newTestServer(t)
	now := time.Now().UnixMilli()
	expired := &store.Asset{
		ID:              1,
		CreatedByUserID: 1001,
		SubjectID:       3001,
		Kind:            store.KindMessageAttachment,
		Status:          store.StatusCreated,
		PublishedKey:    "attachments/3001/1/token/file.bin",
		ExpiresAt:       now - 1000,
	}
	ready := &store.Asset{
		ID:              2,
		CreatedByUserID: 1001,
		Status:          store.StatusReady,
		ExpiresAt:       now - 1000,
	}
	assets.createAsset(expired)
	assets.createAsset(ready)
	objects.setObject(expired.PublishedKey, "application/octet-stream", []byte("orphan"))

	require.NoError(t, srv.CleanupExpired(t.Context()))
	require.Equal(t, store.StatusExpired, expired.Status)
	require.False(t, objects.hasObject(expired.PublishedKey))
	require.Equal(t, store.StatusReady, ready.Status)
}

func TestCleanupOrphanReadyStuckCompletingAndIdempotency(t *testing.T) {
	srv, assets, objects := newTestServer(t)
	now := time.Now().UnixMilli()
	unattachedTTL := srv.svcCtx.Cfg.Media.UnattachedReadyAssetTTL().Milliseconds()
	unreferencedGrace := srv.svcCtx.Cfg.Media.UnreferencedReadyAssetGrace().Milliseconds()

	unattachedOld := &store.Asset{
		ID:           10,
		Kind:         store.KindMessageAttachment,
		Status:       store.StatusReady,
		PublishedKey: "attachments/1/10/t/old.bin",
		ReadyAt:      now - unattachedTTL - 1000,
	}
	unattachedFresh := &store.Asset{
		ID:           11,
		Kind:         store.KindMessageAttachment,
		Status:       store.StatusReady,
		PublishedKey: "attachments/1/11/t/fresh.bin",
		ReadyAt:      now - 1000,
	}
	unreferencedOld := &store.Asset{
		ID:             12,
		Kind:           store.KindUserAvatar,
		Status:         store.StatusReady,
		PublishedKey:   "avatars/1001/12",
		ReadyAt:        now - 1000,
		UnreferencedAt: now - unreferencedGrace - 1000,
	}
	unreferencedFresh := &store.Asset{
		ID:             13,
		Kind:           store.KindUserAvatar,
		Status:         store.StatusReady,
		PublishedKey:   "avatars/1001/13",
		ReadyAt:        now - 1000,
		UnreferencedAt: now - 1000,
	}
	referencedOld := &store.Asset{
		ID:           14,
		Kind:         store.KindMessageAttachment,
		Status:       store.StatusReady,
		PublishedKey: "attachments/1/14/t/live.bin",
		ReadyAt:      now - unattachedTTL - 5000,
	}
	legacyZeroReadyAt := &store.Asset{
		ID:           15,
		Kind:         store.KindGuildIcon,
		Status:       store.StatusReady,
		PublishedKey: "icons/2001/15",
	}
	stuckCompleting := &store.Asset{
		ID:         16,
		Kind:       store.KindUserAvatar,
		Status:     store.StatusCompleting,
		StagingKey: "staging/16",
		UpdatedAt:  now - (11 * time.Minute).Milliseconds(),
	}
	for _, a := range []*store.Asset{unattachedOld, unattachedFresh, unreferencedOld, unreferencedFresh, referencedOld, legacyZeroReadyAt, stuckCompleting} {
		assets.createAsset(a)
		if a.PublishedKey != "" {
			objects.setObject(a.PublishedKey, "application/octet-stream", []byte("data"))
		}
		if a.StagingKey != "" {
			objects.setObject(a.StagingKey, "image/png", []byte("data"))
		}
	}
	require.NoError(t, assets.AttachAssetReferences(t.Context(), store.KindMessageAttachment, 5001, []int64{14}, now))
	assets.idempotency["expired"] = fakeMediaIdempotencyRecord{assetID: 10, expiresAt: now - 1000}
	assets.idempotency["active"] = fakeMediaIdempotencyRecord{assetID: 11, expiresAt: now + 60_000}

	require.NoError(t, srv.CleanupExpired(t.Context()))

	require.NotZero(t, unattachedOld.DeletedAt)
	require.False(t, objects.hasObject(unattachedOld.PublishedKey))

	require.Zero(t, unattachedFresh.DeletedAt)
	require.True(t, objects.hasObject(unattachedFresh.PublishedKey))

	require.NotZero(t, unreferencedOld.DeletedAt)
	require.False(t, objects.hasObject(unreferencedOld.PublishedKey))

	require.Zero(t, unreferencedFresh.DeletedAt)
	require.True(t, objects.hasObject(unreferencedFresh.PublishedKey))

	require.Zero(t, referencedOld.DeletedAt)
	require.True(t, objects.hasObject(referencedOld.PublishedKey))

	require.Zero(t, legacyZeroReadyAt.DeletedAt)
	require.True(t, objects.hasObject(legacyZeroReadyAt.PublishedKey))

	require.Equal(t, store.StatusFailed, stuckCompleting.Status)
	require.False(t, objects.hasObject(stuckCompleting.StagingKey))

	require.NotContains(t, assets.idempotency, "expired")
	require.Contains(t, assets.idempotency, "active")
}

func TestAssetReferencesSharedOwnershipAndValidation(t *testing.T) {
	srv, assets, _ := newTestServer(t)
	now := time.Now().UnixMilli()
	assets.createAsset(&store.Asset{
		ID:     20,
		Kind:   store.KindMessageAttachment,
		Status: store.StatusReady,
	})
	assets.createAsset(&store.Asset{
		ID:     21,
		Kind:   store.KindUserAvatar,
		Status: store.StatusReady,
	})

	attach := func(ownerType mediav1.AssetOwnerType, ownerID int64, ids ...int64) error {
		req := new(mediav1.AttachAssetReferencesRequest)
		req.SetOwnerType(ownerType)
		req.SetOwnerId(ownerID)
		req.SetAssetIds(ids)
		_, err := srv.AttachAssetReferences(t.Context(), req)
		return err
	}
	syncRefs := func(ownerType mediav1.AssetOwnerType, ownerID int64, ids ...int64) error {
		req := new(mediav1.SyncAssetReferencesRequest)
		req.SetOwnerType(ownerType)
		req.SetOwnerId(ownerID)
		req.SetAssetIds(ids)
		_, err := srv.SyncAssetReferences(t.Context(), req)
		return err
	}

	require.Equal(t, codes.InvalidArgument, status.Code(attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_UNSPECIFIED, 1, 20)))
	require.Equal(t, codes.InvalidArgument, status.Code(attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 0, 20)))
	require.Equal(t, codes.InvalidArgument, status.Code(attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 1, 0)))
	require.Equal(t, codes.FailedPrecondition, status.Code(attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 1, 21)))
	require.Equal(t, codes.NotFound, status.Code(attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 1, 999)))

	// Shared between two messages: removing from first keeps asset referenced.
	require.NoError(t, attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 100, 20))
	require.NoError(t, attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 101, 20))
	require.NoError(t, syncRefs(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 100))
	require.Zero(t, assets.assets[20].UnreferencedAt)

	// Removing from second marks asset unreferenced.
	require.NoError(t, syncRefs(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 101))
	require.GreaterOrEqual(t, assets.assets[20].UnreferencedAt, now)

	// Re-attaching clears unreferenced_at.
	require.NoError(t, attach(mediav1.AssetOwnerType_ASSET_OWNER_TYPE_MESSAGE_ATTACHMENT, 102, 20))
	require.Zero(t, assets.assets[20].UnreferencedAt)
}
