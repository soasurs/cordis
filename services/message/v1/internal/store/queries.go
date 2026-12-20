package store

const messageColumns = `
	id, channel_id, author_id, content, type, flags, referenced_message_id,
	referenced_channel_id, attachments, edited_at, created_at, updated_at, revision,
	deleted_at, mention_everyone
`

const (
	ClaimMessageIdempotencyQuery = `
	INSERT INTO
		message_idempotency_keys (
			actor_user_id, operation, idempotency_key, request_hash,
			message_id, created_at, expires_at
		)
	VALUES
		(@actor_user_id, @operation, @idempotency_key, @request_hash,
		 @message_id, @created_at, @expires_at)
	ON CONFLICT (actor_user_id, operation, idempotency_key) DO NOTHING
	RETURNING
		message_id, request_hash
	`

	GetMessageIdempotencyQuery = `
	SELECT
		message_id, request_hash, expires_at
	FROM
		message_idempotency_keys
	WHERE
		actor_user_id = $1
	AND
		operation = $2
	AND
		idempotency_key = $3
	`

	DeleteExpiredMessageIdempotencyStatement = `
	DELETE FROM
		message_idempotency_keys
	WHERE
		actor_user_id = $1
	AND
		operation = $2
	AND
		idempotency_key = $3
	AND
		expires_at <= $4
	`

	CreateMessageQuery = `
	INSERT INTO
		messages (
			id, channel_id, author_id, content, type, flags, referenced_message_id,
			referenced_channel_id, attachments, edited_at, created_at, updated_at, revision,
			deleted_at, mention_everyone
		)
	VALUES
		(
			@id, @channel_id, @author_id, @content, @type, @flags,
			@referenced_message_id, @referenced_channel_id, CAST(@attachments AS JSONB),
			@edited_at, @created_at, @updated_at, @revision, @deleted_at, @mention_everyone
		)
	RETURNING
		id, channel_id, author_id, content, type, flags, referenced_message_id,
		referenced_channel_id, attachments, edited_at, created_at, updated_at, revision,
		deleted_at, mention_everyone
	`

	GetMessageQuery = `
	SELECT
		` + messageColumns + `
	FROM
		messages
	WHERE
		id = $1
	AND
		deleted_at = $2
	LIMIT
		1
	`

	ListNewestMessagesQuery = `
	SELECT
		` + messageColumns + `
	FROM
		messages
	WHERE
		channel_id = $1
	AND
		deleted_at = $2
	ORDER BY
		id DESC
	LIMIT
		$3
	`

	ListMessagesBeforeQuery = `
	SELECT
		` + messageColumns + `
	FROM
		messages
	WHERE
		channel_id = $1
	AND
		deleted_at = $2
	AND
		id < $3
	ORDER BY
		id DESC
	LIMIT
		$4
	`

	ListMessagesAfterQuery = `
	SELECT
		` + messageColumns + `
	FROM
		messages
	WHERE
		channel_id = $1
	AND
		deleted_at = $2
	AND
		id > $3
	ORDER BY
		id ASC
	LIMIT
		$4
	`

	ListMessagesAroundOlderQuery = `
	SELECT
		` + messageColumns + `
	FROM
		messages
	WHERE
		channel_id = $1
	AND
		deleted_at = $2
	AND
		id <= $3
	ORDER BY
		id DESC
	LIMIT
		$4
	`

	ListMessagesAroundNewerQuery = `
	SELECT
		` + messageColumns + `
	FROM
		messages
	WHERE
		channel_id = $1
	AND
		deleted_at = $2
	AND
		id > $3
	ORDER BY
		id ASC
	LIMIT
		$4
	`

	DeleteMessageStatement = `
	UPDATE
		messages
	SET
		deleted_at = $1,
		updated_at = $1,
		revision = revision + 1
	WHERE
		id = $2
	AND
		author_id = $3
	AND
		deleted_at = $4
	RETURNING
		` + messageColumns + `
	`

	// DeleteMessageModStatement skips the author_id check for moderators.
	DeleteMessageModStatement = `
	UPDATE
		messages
	SET
		deleted_at = $1,
		updated_at = $1,
		revision = revision + 1
	WHERE
		id = $2
	AND
		deleted_at = $3
	RETURNING
		` + messageColumns + `
	`

	CheckMessageExistsQuery = `
	SELECT
		EXISTS (
			SELECT
				1
			FROM
				messages
			WHERE
				id = $1
			AND
				deleted_at = $2
		)
	`

	DeleteMessageMentionsStatement = `
	DELETE FROM
		message_mentions
	WHERE
		message_id = $1
	`

	InsertMessageMentionsStatement = `
	INSERT INTO
		message_mentions (message_id, user_id, source)
	SELECT
		$1, mention.user_id, $3
	FROM
		unnest($2::BIGINT[]) AS mention(user_id)
	ON CONFLICT DO NOTHING
	`

	// InsertExpandedMessageMentionsStatement writes worker-expanded rows for
	// role and @everyone mentions. Direct user mentions use source 1.
	InsertExpandedMessageMentionsStatement = `
	INSERT INTO
		message_mentions (message_id, user_id, source)
	SELECT
		$1, mention.user_id, 2
	FROM
		unnest($2::BIGINT[]) AS mention(user_id)
	ON CONFLICT DO NOTHING
	`

	LockMessageRevisionStatement = `
	SELECT
		revision
	FROM
		messages
	WHERE
		id = $1
	AND
		deleted_at = 0
	FOR UPDATE
	`

	DeleteExpandedMessageMentionsStatement = `
	DELETE FROM
		message_mentions
	WHERE
		message_id = $1
	AND
		source = 2
	`

	DeleteMessageRoleMentionsStatement = `
	DELETE FROM
		message_role_mentions
	WHERE
		message_id = $1
	`

	UpdateMessageMentionEveryoneStatement = `
	UPDATE
		messages
	SET
		mention_everyone = $2
	WHERE
		id = $1
	`

	InsertMessageRoleMentionsStatement = `
	INSERT INTO
		message_role_mentions (message_id, role_id)
	SELECT
		$1, mention.role_id
	FROM
		unnest($2::BIGINT[]) AS mention(role_id)
	ON CONFLICT DO NOTHING
	`

	ListMessagesMentionsQuery = `
	SELECT
		message_id, user_id
	FROM
		message_mentions
	WHERE
		message_id = ANY($1)
	ORDER BY
		message_id ASC, user_id ASC
	`

	ListMessagesRoleMentionsQuery = `
	SELECT
		message_id, role_id AS user_id
	FROM
		message_role_mentions
	WHERE
		message_id = ANY($1)
	ORDER BY
		message_id ASC, role_id ASC
	`

	ListMessagesMentionEveryoneQuery = `
	SELECT
		id, mention_everyone
	FROM
		messages
	WHERE
		id = ANY($1)
	`
)

const createDmChannelStatement = `
	INSERT INTO dm_channels (id, user_lo, user_hi, created_at, last_message_id, last_activity_at)
	VALUES ($1, $2, $3, $4, $5, $6)
	ON CONFLICT (user_lo, user_hi) DO NOTHING
`

const getDmChannelQuery = `
	SELECT id, user_lo, user_hi, created_at, last_message_id, last_activity_at
	FROM dm_channels
	WHERE id = $1
	LIMIT 1
`

const getDmChannelByPairQuery = `
	SELECT id, user_lo, user_hi, created_at, last_message_id, last_activity_at
	FROM dm_channels
	WHERE user_lo = $1 AND user_hi = $2
	LIMIT 1
`

const listDmChannelsQuery = `
	SELECT id, user_lo, user_hi, created_at, last_message_id, last_activity_at
	FROM dm_channels
	WHERE (user_lo = $1 OR user_hi = $1)
	  AND (
	      $2::BIGINT = 0
	      OR last_activity_at < $3::BIGINT
	      OR (last_activity_at = $3::BIGINT AND id < $2::BIGINT)
	  )
	ORDER BY last_activity_at DESC, id DESC
	LIMIT $4
`

const listAllDmChannelsQuery = `
	SELECT id, user_lo, user_hi, created_at, last_message_id, last_activity_at
	FROM dm_channels
	WHERE user_lo = $1 OR user_hi = $1
	ORDER BY last_activity_at DESC, id DESC
`

const touchDmChannelActivityStatement = `
	UPDATE dm_channels
	SET last_message_id = GREATEST(last_message_id, $2),
	    last_activity_at = GREATEST(last_activity_at, $3)
	WHERE id = $1
`

const refreshDmChannelActivityStatement = `
	WITH latest AS (
		SELECT id, created_at
		FROM messages
		WHERE channel_id = $1 AND deleted_at = 0
		ORDER BY id DESC
		LIMIT 1
	)
	UPDATE dm_channels d
	SET last_message_id = COALESCE((SELECT id FROM latest), 0),
	    last_activity_at = COALESCE((SELECT created_at FROM latest), d.created_at)
	WHERE d.id = $1
`

const getMessageForUpdateQuery = `
	SELECT
		` + messageColumns + `
	FROM messages
	WHERE id = $1
	  AND deleted_at = 0
	FOR UPDATE
`

const addMessageReactionStatement = `
	INSERT INTO message_reactions (message_id, channel_id, emoji, user_id, created_at)
	VALUES ($1, $2, $3, $4, $5)
	ON CONFLICT (message_id, emoji, user_id) DO NOTHING
`

const removeMessageReactionStatement = `
	DELETE FROM message_reactions
	WHERE message_id = $1 AND emoji = $2 AND user_id = $3
`

const countMessageReactionEmojisQuery = `
	SELECT COUNT(DISTINCT emoji)::INT
	FROM message_reactions
	WHERE message_id = $1
`

const hasMessageReactionEmojiQuery = `
	SELECT EXISTS (
		SELECT 1 FROM message_reactions WHERE message_id = $1 AND emoji = $2
	)
`

const countMessageReactionUsersQuery = `
	SELECT COUNT(*)::INT
	FROM message_reactions
	WHERE message_id = $1 AND emoji = $2
`

const hasUserMessageReactionQuery = `
	SELECT EXISTS (
		SELECT 1 FROM message_reactions WHERE message_id = $1 AND emoji = $2 AND user_id = $3
	)
`

const listMessagesReactionsQuery = `
	SELECT
		message_id,
		emoji,
		COUNT(*)::INT AS count,
		BOOL_OR(user_id = $2) AS me,
		MIN(created_at) AS first_created_at
	FROM message_reactions
	WHERE message_id = ANY($1)
	GROUP BY message_id, emoji
	ORDER BY message_id ASC, first_created_at ASC, emoji ASC
`

const listReactionUsersQuery = `
	SELECT user_id, created_at
	FROM message_reactions
	WHERE message_id = $1
	  AND emoji = $2
	  AND (
	      $3::BIGINT = 0
	      OR created_at > $3::BIGINT
	      OR (created_at = $3::BIGINT AND user_id > $4::BIGINT)
	  )
	ORDER BY created_at ASC, user_id ASC
	LIMIT $5
`

const lockChannelPinsStatement = `
	SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
`

const getPinnedMessageQuery = `
	SELECT pinned_at
	FROM channel_pinned_messages
	WHERE channel_id = $1 AND message_id = $2
	LIMIT 1
`

const countPinnedMessagesQuery = `
	SELECT COUNT(*)::INT
	FROM channel_pinned_messages p
	JOIN messages m ON m.id = p.message_id
	WHERE p.channel_id = $1 AND m.deleted_at = 0
`

const pinMessageStatement = `
	INSERT INTO channel_pinned_messages (channel_id, message_id, pinned_by_user_id, pinned_at)
	VALUES ($1, $2, $3, $4)
	ON CONFLICT (channel_id, message_id) DO NOTHING
`

const unpinMessageStatement = `
	DELETE FROM channel_pinned_messages
	WHERE channel_id = $1 AND message_id = $2
`

const listPinnedMessageIDsQuery = `
	SELECT message_id
	FROM channel_pinned_messages
	WHERE message_id = ANY($1)
`

const listPinnedMessagesQuery = `
	SELECT
		m.id, m.channel_id, m.author_id, m.content, m.type, m.flags, m.referenced_message_id,
		m.referenced_channel_id, m.attachments, m.edited_at, m.created_at, m.updated_at, m.revision,
		m.deleted_at, m.mention_everyone,
		p.pinned_by_user_id, p.pinned_at
	FROM channel_pinned_messages p
	JOIN messages m ON m.id = p.message_id
	WHERE p.channel_id = $1 AND m.deleted_at = 0
	ORDER BY p.pinned_at DESC, p.message_id DESC
`

const getNotificationSettingQuery = `
	SELECT user_id, scope_type, target_id, notification_level, muted, muted_until, suppress_everyone, suppress_roles, updated_at
	FROM user_notification_settings
	WHERE user_id = $1 AND scope_type = $2 AND target_id = $3
	LIMIT 1
	FOR UPDATE
`

const listUserNotificationSettingsQuery = `
	SELECT user_id, scope_type, target_id, notification_level, muted, muted_until, suppress_everyone, suppress_roles, updated_at
	FROM user_notification_settings
	WHERE user_id = $1
	ORDER BY scope_type ASC, target_id ASC
`

const upsertNotificationSettingQuery = `
	INSERT INTO user_notification_settings (
		user_id, scope_type, target_id, notification_level, muted, muted_until, suppress_everyone, suppress_roles, updated_at
	)
	VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	ON CONFLICT (user_id, scope_type, target_id) DO UPDATE SET
		notification_level = EXCLUDED.notification_level,
		muted = EXCLUDED.muted,
		muted_until = EXCLUDED.muted_until,
		suppress_everyone = EXCLUDED.suppress_everyone,
		suppress_roles = EXCLUDED.suppress_roles,
		updated_at = EXCLUDED.updated_at
	RETURNING user_id, scope_type, target_id, notification_level, muted, muted_until, suppress_everyone, suppress_roles, updated_at
`

const ackMessageQuery = `
	WITH target AS (
		SELECT channel_id, id
		FROM messages
		WHERE id = $3 AND channel_id = $2
	), advanced AS (
		INSERT INTO channel_read_states (user_id, channel_id, last_read_message_id, updated_at)
		SELECT $1, target.channel_id, target.id, $4
		FROM target
		ON CONFLICT (user_id, channel_id) DO UPDATE SET
			last_read_message_id = EXCLUDED.last_read_message_id,
			updated_at = EXCLUDED.updated_at
		WHERE channel_read_states.last_read_message_id < EXCLUDED.last_read_message_id
		RETURNING 1
	)
	SELECT
		EXISTS (SELECT 1 FROM target) AS target_exists,
		EXISTS (SELECT 1 FROM advanced) AS advanced
`

const listReadyChannelReadStatesQuery = `
	WITH requested AS (
		SELECT channel_id, ordinal
		FROM unnest($2::bigint[]) WITH ORDINALITY AS requested(channel_id, ordinal)
	),
	watermarks AS (
		SELECT
			requested.channel_id,
			requested.ordinal,
			COALESCE(states.last_read_message_id, 0) AS last_read_message_id,
			COALESCE(states.updated_at, 0) AS updated_at
		FROM requested
		LEFT JOIN channel_read_states AS states
			ON states.user_id = $1
			AND states.channel_id = requested.channel_id
	),
	latest_messages AS (
		SELECT watermarks.channel_id, latest.id AS last_message_id
		FROM watermarks
		LEFT JOIN LATERAL (
			SELECT messages.id
			FROM messages
			WHERE messages.channel_id = watermarks.channel_id
				AND messages.deleted_at = 0
			ORDER BY messages.id DESC
			LIMIT 1
		) AS latest ON TRUE
	),
	mention_counts AS (
		SELECT messages.channel_id, count(*)::int AS mention_count
		FROM message_mentions AS mentions
		JOIN messages ON messages.id = mentions.message_id
		JOIN watermarks
			ON watermarks.channel_id = messages.channel_id
			AND messages.id > watermarks.last_read_message_id
		WHERE mentions.user_id = $1
			AND messages.deleted_at = 0
		GROUP BY messages.channel_id
	)
	SELECT
		$1 AS user_id,
		watermarks.channel_id,
		COALESCE(latest_messages.last_message_id, 0) AS last_message_id,
		watermarks.last_read_message_id,
		COALESCE(mention_counts.mention_count, 0) AS mention_count,
		watermarks.updated_at
	FROM watermarks
	LEFT JOIN latest_messages ON latest_messages.channel_id = watermarks.channel_id
	LEFT JOIN mention_counts ON mention_counts.channel_id = watermarks.channel_id
	ORDER BY watermarks.ordinal
`

const getLastMessageIDQuery = `
	SELECT id
	FROM messages
	WHERE channel_id = $1
		AND deleted_at = 0
	ORDER BY id DESC
	LIMIT 1
`
