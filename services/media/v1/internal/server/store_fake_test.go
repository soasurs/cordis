package server

import (
	"context"
	"slices"
	"strconv"
	"sync"

	"github.com/soasurs/cordis/services/media/v1/internal/store"
)

type fakeOwnerKey struct {
	ownerType store.Kind
	ownerID   int64
}

type fakeStore struct {
	mu          sync.Mutex
	assets      map[int64]*store.Asset
	refs        map[fakeOwnerKey]map[int64]struct{}
	locks       map[int64]*sync.Mutex
	idempotency map[string]fakeMediaIdempotencyRecord
}

type fakeMediaIdempotencyRecord struct {
	assetID     int64
	requestHash []byte
	expiresAt   int64
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		assets:      make(map[int64]*store.Asset),
		refs:        make(map[fakeOwnerKey]map[int64]struct{}),
		locks:       make(map[int64]*sync.Mutex),
		idempotency: make(map[string]fakeMediaIdempotencyRecord),
	}
}

func (f *fakeStore) Transact(_ context.Context, fn func(txStore store.Store) error) error {
	return fn(f)
}

func (f *fakeStore) ClaimMediaIdempotency(
	_ context.Context,
	params store.ClaimMediaIdempotencyParams,
) (*store.MediaIdempotencyClaim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strconv.FormatInt(params.ActorUserID, 10) + "\x1f" + params.Operation + "\x1f" + params.IdempotencyKey
	if existing, ok := f.idempotency[key]; ok {
		if existing.expiresAt <= params.CreatedAt {
			delete(f.idempotency, key)
		} else {
			return &store.MediaIdempotencyClaim{
				AssetID:     existing.assetID,
				RequestHash: append([]byte(nil), existing.requestHash...),
			}, nil
		}
	}
	f.idempotency[key] = fakeMediaIdempotencyRecord{
		assetID:     params.AssetID,
		requestHash: append([]byte(nil), params.RequestHash...),
		expiresAt:   params.ExpiresAt,
	}
	return &store.MediaIdempotencyClaim{
		AssetID:     params.AssetID,
		RequestHash: append([]byte(nil), params.RequestHash...),
		Claimed:     true,
	}, nil
}

func (f *fakeStore) CreateAssetWithQuota(
	_ context.Context,
	asset *store.Asset,
	activeUploadLimit int64,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	var count int64
	for _, current := range f.assets {
		if current.CreatedByUserID == asset.CreatedByUserID &&
			current.Status == store.StatusCreated {
			count++
		}
	}
	if count >= activeUploadLimit {
		return store.ErrActiveUploadLimit
	}
	f.assets[asset.ID] = asset
	return nil
}

func (f *fakeStore) createAsset(asset *store.Asset) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.assets[asset.ID] = asset
}

func (f *fakeStore) GetAsset(_ context.Context, id int64) (*store.Asset, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	asset, ok := f.assets[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	return asset, nil
}

func (f *fakeStore) ListAssets(_ context.Context, ids []int64) ([]*store.Asset, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	assets := make([]*store.Asset, 0, len(ids))
	for _, id := range ids {
		if asset := f.assets[id]; asset != nil {
			assets = append(assets, asset)
		}
	}
	return assets, nil
}

func (f *fakeStore) UpdateAsset(_ context.Context, asset *store.Asset) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.assets[asset.ID]; !ok {
		return store.ErrNotFound
	}
	f.assets[asset.ID] = asset
	return nil
}

func (f *fakeStore) ListExpiredUploads(_ context.Context, before int64) ([]*store.Asset, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var expired []*store.Asset
	for _, asset := range f.assets {
		if asset.ExpiresAt > 0 &&
			asset.ExpiresAt <= before &&
			asset.Status == store.StatusCreated &&
			asset.DeletedAt == 0 {
			expired = append(expired, asset)
		}
	}
	return expired, nil
}

func (f *fakeStore) ListStuckCompletingUploads(_ context.Context, updatedBefore int64) ([]*store.Asset, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var stuck []*store.Asset
	for _, asset := range f.assets {
		if asset.Status == store.StatusCompleting &&
			asset.DeletedAt == 0 &&
			asset.UpdatedAt > 0 &&
			asset.UpdatedAt <= updatedBefore {
			stuck = append(stuck, asset)
		}
	}
	return stuck, nil
}

func (f *fakeStore) hasRefsLocked(assetID int64) bool {
	for _, ids := range f.refs {
		if _, ok := ids[assetID]; ok {
			return true
		}
	}
	return false
}

func (f *fakeStore) isOrphanReadyLocked(asset *store.Asset, unattachedBefore, unreferencedBefore int64) bool {
	if asset.Status != store.StatusReady || asset.DeletedAt != 0 || f.hasRefsLocked(asset.ID) {
		return false
	}
	return (asset.UnreferencedAt > 0 && asset.UnreferencedAt <= unreferencedBefore) ||
		(asset.UnreferencedAt == 0 && asset.ReadyAt > 0 && asset.ReadyAt <= unattachedBefore)
}

func (f *fakeStore) ListOrphanReadyAssets(_ context.Context, unattachedBefore, unreferencedBefore int64) ([]*store.Asset, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var orphans []*store.Asset
	for _, asset := range f.assets {
		if f.isOrphanReadyLocked(asset, unattachedBefore, unreferencedBefore) {
			orphans = append(orphans, asset)
		}
	}
	return orphans, nil
}

func (f *fakeStore) SoftDeleteOrphanReadyAsset(
	_ context.Context,
	assetID, unattachedBefore, unreferencedBefore, now int64,
) (*store.Asset, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	asset, ok := f.assets[assetID]
	if !ok || !f.isOrphanReadyLocked(asset, unattachedBefore, unreferencedBefore) {
		return nil, false, nil
	}
	asset.DeletedAt = now
	asset.UpdatedAt = now
	copied := *asset
	return &copied, true, nil
}

func (f *fakeStore) AttachAssetReferences(
	_ context.Context,
	ownerType store.Kind,
	ownerID int64,
	assetIDs []int64,
	now int64,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range assetIDs {
		asset, ok := f.assets[id]
		if !ok || asset.DeletedAt != 0 {
			return store.ErrNotFound
		}
		if asset.Status != store.StatusReady || asset.Kind != ownerType {
			return store.ErrInvalidState
		}
	}
	key := fakeOwnerKey{ownerType: ownerType, ownerID: ownerID}
	if f.refs[key] == nil {
		f.refs[key] = make(map[int64]struct{})
	}
	for _, id := range assetIDs {
		f.refs[key][id] = struct{}{}
		f.assets[id].UnreferencedAt = 0
		f.assets[id].UpdatedAt = now
	}
	return nil
}

func (f *fakeStore) SyncAssetReferences(
	_ context.Context,
	ownerType store.Kind,
	ownerID int64,
	assetIDs []int64,
	now int64,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fakeOwnerKey{ownerType: ownerType, ownerID: ownerID}
	current := f.refs[key]
	desired := make(map[int64]struct{}, len(assetIDs))
	for _, id := range assetIDs {
		desired[id] = struct{}{}
	}
	var added []int64
	for id := range desired {
		if _, ok := current[id]; !ok {
			added = append(added, id)
		}
	}
	slices.Sort(added)
	for _, id := range added {
		asset, ok := f.assets[id]
		if !ok || asset.DeletedAt != 0 {
			return store.ErrNotFound
		}
		if asset.Status != store.StatusReady || asset.Kind != ownerType {
			return store.ErrInvalidState
		}
	}
	var removed []int64
	for id := range current {
		if _, ok := desired[id]; !ok {
			removed = append(removed, id)
		}
	}
	if len(desired) == 0 {
		delete(f.refs, key)
	} else {
		f.refs[key] = desired
	}
	for _, id := range added {
		f.assets[id].UnreferencedAt = 0
		f.assets[id].UpdatedAt = now
	}
	for _, id := range removed {
		if !f.hasRefsLocked(id) {
			if asset := f.assets[id]; asset != nil && asset.DeletedAt == 0 && asset.UnreferencedAt == 0 {
				asset.UnreferencedAt = now
				asset.UpdatedAt = now
			}
		}
	}
	return nil
}

func (f *fakeStore) DeleteExpiredIdempotencyKeys(_ context.Context, now int64, limit int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var deleted int64
	for key, rec := range f.idempotency {
		if deleted >= int64(limit) {
			break
		}
		if rec.expiresAt <= now {
			delete(f.idempotency, key)
			deleted++
		}
	}
	return deleted, nil
}

func (f *fakeStore) AcquireAssetLock(
	_ context.Context,
	id int64,
) (store.AssetStore, func(), error) {
	f.mu.Lock()
	lock := f.locks[id]
	if lock == nil {
		lock = new(sync.Mutex)
		f.locks[id] = lock
	}
	f.mu.Unlock()
	lock.Lock()
	return f, lock.Unlock, nil
}
