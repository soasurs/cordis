package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

type lockedAssetRefRow struct {
	ID        int64  `db:"id"`
	Kind      Kind   `db:"kind"`
	Status    Status `db:"status"`
	DeletedAt int64  `db:"deleted_at"`
}

func (s *SQLStore) ListStuckCompletingUploads(ctx context.Context, updatedBefore int64) ([]*Asset, error) {
	rows, err := scanMany(ctx, s.q, listStuckCompletingUploadsQuery, pgx.RowToStructByName[Asset], updatedBefore)
	if err != nil {
		return nil, fmt.Errorf("list stuck completing uploads: %w", err)
	}
	assets := make([]*Asset, 0, len(rows))
	for i := range rows {
		assets = append(assets, &rows[i])
	}
	return assets, nil
}

func (s *SQLStore) ListOrphanReadyAssets(ctx context.Context, unattachedBefore, unreferencedBefore int64) ([]*Asset, error) {
	rows, err := scanMany(ctx, s.q, listOrphanReadyAssetsQuery, pgx.RowToStructByName[Asset], unattachedBefore, unreferencedBefore)
	if err != nil {
		return nil, fmt.Errorf("list orphan ready assets: %w", err)
	}
	assets := make([]*Asset, 0, len(rows))
	for i := range rows {
		assets = append(assets, &rows[i])
	}
	return assets, nil
}

func (s *SQLStore) SoftDeleteOrphanReadyAsset(
	ctx context.Context,
	assetID, unattachedBefore, unreferencedBefore, now int64,
) (*Asset, bool, error) {
	var deleted *Asset
	err := s.Transact(ctx, func(tx Store) error {
		txSQL := tx.(*SQLStore)
		asset, err := scanOne(ctx, txSQL.q, getAssetForUpdateQuery, pgx.RowToStructByName[Asset], assetID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("lock orphan ready asset %d: %w", assetID, err)
		}
		if asset.Status != StatusReady || asset.DeletedAt != 0 {
			return nil
		}
		hasRefs, err := scanOne(ctx, txSQL.q, hasAssetReferencesQuery, pgx.RowTo[bool], assetID)
		if err != nil {
			return fmt.Errorf("check asset references %d: %w", assetID, err)
		}
		if hasRefs {
			return nil
		}
		eligibleUnreferenced := asset.UnreferencedAt > 0 && asset.UnreferencedAt <= unreferencedBefore
		eligibleUnattached := asset.UnreferencedAt == 0 && asset.ReadyAt > 0 && asset.ReadyAt <= unattachedBefore
		if !eligibleUnreferenced && !eligibleUnattached {
			return nil
		}
		tag, err := txSQL.q.Exec(ctx, softDeleteAssetStatement, assetID, now)
		if err != nil {
			return fmt.Errorf("soft delete orphan ready asset %d: %w", assetID, err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		asset.DeletedAt = now
		asset.UpdatedAt = now
		deleted = &asset
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return deleted, deleted != nil, nil
}

func (s *SQLStore) AttachAssetReferences(
	ctx context.Context,
	ownerType Kind,
	ownerID int64,
	assetIDs []int64,
	now int64,
) error {
	uniqueIDs := normalizeAssetIDs(assetIDs)
	if len(uniqueIDs) == 0 {
		return nil
	}
	return s.Transact(ctx, func(tx Store) error {
		txSQL := tx.(*SQLStore)
		lockKey := fmt.Sprintf("cordis:media:refs:%s:%d", ownerType, ownerID)
		if _, err := txSQL.q.Exec(ctx, lockUploadQuotaScopeStatement, lockKey); err != nil {
			return fmt.Errorf("lock asset references owner: %w", err)
		}
		if err := lockAndValidateAssets(ctx, txSQL.q, ownerType, uniqueIDs, uniqueIDs); err != nil {
			return err
		}
		for _, assetID := range uniqueIDs {
			if _, err := txSQL.q.Exec(ctx, insertAssetReferenceStatement, assetID, ownerType, ownerID, now); err != nil {
				return fmt.Errorf("insert asset reference: %w", err)
			}
		}
		if _, err := txSQL.q.Exec(ctx, clearAssetsUnreferencedStatement, uniqueIDs, now); err != nil {
			return fmt.Errorf("clear unreferenced_at: %w", err)
		}
		return nil
	})
}

func (s *SQLStore) SyncAssetReferences(
	ctx context.Context,
	ownerType Kind,
	ownerID int64,
	assetIDs []int64,
	now int64,
) error {
	desiredIDs := normalizeAssetIDs(assetIDs)
	return s.Transact(ctx, func(tx Store) error {
		txSQL := tx.(*SQLStore)
		lockKey := fmt.Sprintf("cordis:media:refs:%s:%d", ownerType, ownerID)
		if _, err := txSQL.q.Exec(ctx, lockUploadQuotaScopeStatement, lockKey); err != nil {
			return fmt.Errorf("lock asset references owner: %w", err)
		}
		currentIDs, err := scanMany(ctx, txSQL.q, listOwnerAssetReferencesQuery, pgx.RowTo[int64], ownerType, ownerID)
		if err != nil {
			return fmt.Errorf("list current asset references: %w", err)
		}
		added, removed := diffSortedIDs(currentIDs, desiredIDs)
		lockIDs := mergeSortedIDs(added, removed)
		if len(lockIDs) == 0 {
			return nil
		}
		if err := lockAndValidateAssets(ctx, txSQL.q, ownerType, lockIDs, added); err != nil {
			return err
		}
		for _, assetID := range added {
			if _, err := txSQL.q.Exec(ctx, insertAssetReferenceStatement, assetID, ownerType, ownerID, now); err != nil {
				return fmt.Errorf("insert asset reference: %w", err)
			}
		}
		if len(added) > 0 {
			if _, err := txSQL.q.Exec(ctx, clearAssetsUnreferencedStatement, added, now); err != nil {
				return fmt.Errorf("clear unreferenced_at: %w", err)
			}
		}
		if len(removed) > 0 {
			if _, err := txSQL.q.Exec(ctx, deleteOwnerAssetReferencesStatement, ownerType, ownerID, removed); err != nil {
				return fmt.Errorf("delete removed asset references: %w", err)
			}
			if _, err := txSQL.q.Exec(ctx, markAssetsUnreferencedStatement, removed, now); err != nil {
				return fmt.Errorf("mark assets unreferenced: %w", err)
			}
		}
		return nil
	})
}

func (s *SQLStore) DeleteExpiredIdempotencyKeys(ctx context.Context, now int64, limit int) (int64, error) {
	if limit <= 0 {
		return 0, nil
	}
	tag, err := s.q.Exec(ctx, deleteExpiredMediaIdempotencyBatchStatement, now, limit)
	if err != nil {
		return 0, fmt.Errorf("delete expired media idempotency keys: %w", err)
	}
	return tag.RowsAffected(), nil
}

func lockAndValidateAssets(
	ctx context.Context,
	q queryer,
	ownerType Kind,
	lockIDs []int64,
	validateIDs []int64,
) error {
	rows, err := scanMany(ctx, q, lockAssetsForReferencesQuery, pgx.RowToStructByName[lockedAssetRefRow], lockIDs)
	if err != nil {
		return fmt.Errorf("lock assets for references: %w", err)
	}
	byID := make(map[int64]lockedAssetRefRow, len(rows))
	for _, row := range rows {
		byID[row.ID] = row
	}
	for _, id := range validateIDs {
		row, ok := byID[id]
		if !ok || row.DeletedAt != 0 {
			return ErrNotFound
		}
		if row.Status != StatusReady || row.Kind != ownerType {
			return ErrInvalidState
		}
	}
	return nil
}

func normalizeAssetIDs(ids []int64) []int64 {
	if len(ids) == 0 {
		return nil
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

func diffSortedIDs(current, desired []int64) (added, removed []int64) {
	i, j := 0, 0
	for i < len(current) && j < len(desired) {
		switch {
		case current[i] < desired[j]:
			removed = append(removed, current[i])
			i++
		case current[i] > desired[j]:
			added = append(added, desired[j])
			j++
		default:
			i++
			j++
		}
	}
	removed = append(removed, current[i:]...)
	added = append(added, desired[j:]...)
	return added, removed
}

func mergeSortedIDs(a, b []int64) []int64 {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	merged := make([]int64, 0, len(a)+len(b))
	merged = append(merged, a...)
	merged = append(merged, b...)
	slices.Sort(merged)
	return slices.Compact(merged)
}
