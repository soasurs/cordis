package store

const assetColumns = `
	id, created_by_user_id, subject_id, kind, status, storage_backend,
	staging_key, published_key, filename, storage_token, expected_size,
	actual_size, content_type, expires_at, width, height, blurhash, error_message,
	ready_at, unreferenced_at, created_at, updated_at, deleted_at
`

const createAssetStatement = `
	INSERT INTO assets (
		id, created_by_user_id, subject_id, kind, status, storage_backend,
		staging_key, published_key, filename, storage_token, expected_size,
		content_type, expires_at, created_at, updated_at
	) VALUES (
		$1, $2, $3, $4, $5, $6,
		$7, $8, $9, $10, $11,
		$12, $13, $14, $15
	)
`

const lockUploadQuotaScopeStatement = `
	SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
`

const countActiveUploadsQuery = `
	SELECT COUNT(*)
	FROM assets
	WHERE created_by_user_id = $1
	  AND status = 'CREATED'
	  AND deleted_at = 0
`

const getAssetQuery = `
	SELECT ` + assetColumns + `
	FROM assets
	WHERE id = $1
	  AND deleted_at = 0
	LIMIT 1
`

const listAssetsQuery = `
	SELECT ` + assetColumns + `
	FROM assets
	WHERE id = ANY($1)
	  AND deleted_at = 0
`

const updateAssetStatement = `
	UPDATE assets
	SET status = $1,
		storage_backend = $2,
		published_key = $3,
		actual_size = $4,
		content_type = $5,
		width = $6,
		height = $7,
		blurhash = $8,
		error_message = $9,
		ready_at = $10,
		unreferenced_at = $11,
		updated_at = $12
	WHERE id = $13
	  AND deleted_at = 0
`

const listStuckCompletingUploadsQuery = `
	SELECT ` + assetColumns + `
	FROM assets
	WHERE status = 'COMPLETING'
	  AND updated_at > 0
	  AND updated_at <= $1
	  AND deleted_at = 0
	ORDER BY id ASC
	LIMIT 100
`

const listOrphanReadyAssetsQuery = `
	SELECT ` + assetColumns + `
	FROM assets a
	WHERE a.status = 'READY'
	  AND a.deleted_at = 0
	  AND NOT EXISTS (
	      SELECT 1 FROM asset_references r WHERE r.asset_id = a.id
	  )
	  AND (
	      (a.unreferenced_at > 0 AND a.unreferenced_at <= $2)
	      OR (a.unreferenced_at = 0 AND a.ready_at > 0 AND a.ready_at <= $1)
	  )
	ORDER BY a.id ASC
	LIMIT 100
`

const lockAssetsForReferencesQuery = `
	SELECT id, kind, status, deleted_at
	FROM assets
	WHERE id = ANY($1)
	ORDER BY id ASC
	FOR UPDATE
`

const listOwnerAssetReferencesQuery = `
	SELECT asset_id
	FROM asset_references
	WHERE owner_type = $1
	  AND owner_id = $2
	ORDER BY asset_id ASC
`

const insertAssetReferenceStatement = `
	INSERT INTO asset_references (asset_id, owner_type, owner_id, created_at)
	VALUES ($1, $2, $3, $4)
	ON CONFLICT (asset_id, owner_type, owner_id) DO NOTHING
`

const deleteOwnerAssetReferencesStatement = `
	DELETE FROM asset_references
	WHERE owner_type = $1
	  AND owner_id = $2
	  AND asset_id = ANY($3)
`

const clearAssetsUnreferencedStatement = `
	UPDATE assets
	SET unreferenced_at = 0,
		updated_at = $2
	WHERE id = ANY($1)
	  AND deleted_at = 0
	  AND unreferenced_at <> 0
`

const markAssetsUnreferencedStatement = `
	UPDATE assets a
	SET unreferenced_at = $2,
		updated_at = $2
	WHERE a.id = ANY($1)
	  AND a.deleted_at = 0
	  AND a.unreferenced_at = 0
	  AND NOT EXISTS (
	      SELECT 1 FROM asset_references r WHERE r.asset_id = a.id
	  )
`

const getAssetForUpdateQuery = `
	SELECT ` + assetColumns + `
	FROM assets
	WHERE id = $1
	FOR UPDATE
`

const hasAssetReferencesQuery = `
	SELECT EXISTS (
		SELECT 1 FROM asset_references WHERE asset_id = $1
	)
`

const softDeleteAssetStatement = `
	UPDATE assets
	SET deleted_at = $2,
		updated_at = $2
	WHERE id = $1
	  AND deleted_at = 0
`

const deleteExpiredMediaIdempotencyBatchStatement = `
	DELETE FROM media_idempotency_keys
	WHERE ctid IN (
		SELECT ctid
		FROM media_idempotency_keys
		WHERE expires_at <= $1
		LIMIT $2
	)
`

const listExpiredUploadsQuery = `
	SELECT ` + assetColumns + `
	FROM assets
	WHERE status = 'CREATED'
	  AND expires_at > 0
	  AND expires_at < $1
	  AND deleted_at = 0
	LIMIT 100
`

const lockAssetStatement = `
	SELECT pg_advisory_lock(hashtextextended($1, 0))
`

const unlockAssetStatement = `
	SELECT pg_advisory_unlock(hashtextextended($1, 0))
`

const (
	ClaimMediaIdempotencyQuery = `
	INSERT INTO
		media_idempotency_keys (
			actor_user_id, operation, idempotency_key, request_hash,
			asset_id, created_at, expires_at
		)
	VALUES
		($1, $2, $3, $4,
		 $5, $6, $7)
	ON CONFLICT (actor_user_id, operation, idempotency_key) DO NOTHING
	RETURNING
		asset_id, request_hash
	`

	GetMediaIdempotencyQuery = `
	SELECT
		asset_id, request_hash, expires_at
	FROM
		media_idempotency_keys
	WHERE
		actor_user_id = $1
	AND
		operation = $2
	AND
		idempotency_key = $3
	`

	DeleteExpiredMediaIdempotencyStatement = `
	DELETE FROM
		media_idempotency_keys
	WHERE
		actor_user_id = $1
	AND
		operation = $2
	AND
		idempotency_key = $3
	AND
		expires_at <= $4
	`
)
