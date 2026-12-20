package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

const threadColumns = `
	id, guild_id, parent_channel_id, starter_message_id, creator_user_id,
	name, archived, locked, auto_archive_duration_minutes, message_count,
	last_message_id, last_activity_at, created_at, updated_at, deleted_at
`

const createThreadQuery = `
	INSERT INTO channel_threads (
		id, guild_id, parent_channel_id, starter_message_id, creator_user_id,
		name, archived, locked, auto_archive_duration_minutes, message_count,
		last_message_id, last_activity_at, created_at, updated_at, deleted_at
	) VALUES (
		$1, $2, $3, $4, $5,
		$6, $7, $8, $9, $10,
		$11, $12, $13, $14, 0
	)
	RETURNING ` + threadColumns + `
`

const getThreadQuery = `
	SELECT ` + threadColumns + `
	FROM channel_threads
	WHERE id = $1 AND deleted_at = 0
	LIMIT 1
`

const getThreadForUpdateQuery = `
	SELECT ` + threadColumns + `
	FROM channel_threads
	WHERE id = $1 AND deleted_at = 0
	FOR UPDATE
`

const listThreadsQuery = `
	SELECT ` + threadColumns + `
	FROM channel_threads
	WHERE parent_channel_id = $1
	  AND archived = $2
	  AND deleted_at = 0
	  AND (
	      $3::BIGINT = 0
	      OR last_activity_at < $3::BIGINT
	      OR (last_activity_at = $3::BIGINT AND id < $4::BIGINT)
	  )
	ORDER BY last_activity_at DESC, id DESC
	LIMIT $5
`

const listThreadIDsByParentChannelsQuery = `
	SELECT id
	FROM channel_threads
	WHERE parent_channel_id = ANY($1::BIGINT[])
	  AND deleted_at = 0
	ORDER BY id ASC
`

const deleteThreadQuery = `
	UPDATE channel_threads
	SET deleted_at = $2,
	    updated_at = $2
	WHERE id = $1 AND deleted_at = 0
	RETURNING ` + threadColumns + `
`

const joinThreadStatement = `
	INSERT INTO thread_members (thread_id, user_id, joined_at)
	VALUES ($1, $2, $3)
	ON CONFLICT (thread_id, user_id) DO NOTHING
`

const leaveThreadStatement = `
	DELETE FROM thread_members
	WHERE thread_id = $1 AND user_id = $2
`

const isThreadMemberQuery = `
	SELECT EXISTS (
		SELECT 1 FROM thread_members WHERE thread_id = $1 AND user_id = $2
	)
`

const countThreadMembersQuery = `
	SELECT COUNT(*)::INT
	FROM thread_members
	WHERE thread_id = $1
`

const listThreadMemberStatsQuery = `
	SELECT thread_id,
	       COUNT(*)::INT AS member_count,
	       COALESCE(BOOL_OR(user_id = $2), FALSE) AS joined
	FROM thread_members
	WHERE thread_id = ANY($1::BIGINT[])
	GROUP BY thread_id
`

const touchThreadActivityStatement = `
	UPDATE channel_threads
	SET message_count = message_count + 1,
	    last_message_id = GREATEST(last_message_id, $2),
	    last_activity_at = GREATEST(last_activity_at, $3),
	    updated_at = GREATEST(updated_at, $3)
	WHERE id = $1 AND deleted_at = 0
`

const refreshThreadActivityStatement = `
	WITH stats AS (
		SELECT
			COUNT(*) FILTER (WHERE type <> $2)::INT AS message_count,
			COALESCE(MAX(id), 0)::BIGINT AS last_message_id,
			MAX(created_at) AS last_created_at
		FROM messages
		WHERE channel_id = $1 AND deleted_at = 0
	)
	UPDATE channel_threads t
	SET message_count = stats.message_count,
	    last_message_id = stats.last_message_id,
	    last_activity_at = COALESCE(stats.last_created_at, t.created_at)
	FROM stats
	WHERE t.id = $1 AND t.deleted_at = 0
`

const setMessageHasThreadFlagQuery = `
	UPDATE messages
	SET flags = CASE WHEN $2 THEN flags | $3 ELSE flags & ~$3 END,
	    updated_at = $4,
	    revision = revision + 1
	WHERE id = $1 AND deleted_at = 0
	RETURNING ` + messageColumns + `
`

type threadRow struct {
	ID                         int64  `db:"id"`
	GuildID                    int64  `db:"guild_id"`
	ParentChannelID            int64  `db:"parent_channel_id"`
	StarterMessageID           int64  `db:"starter_message_id"`
	CreatorUserID              int64  `db:"creator_user_id"`
	Name                       string `db:"name"`
	Archived                   bool   `db:"archived"`
	Locked                     bool   `db:"locked"`
	AutoArchiveDurationMinutes int32  `db:"auto_archive_duration_minutes"`
	MessageCount               int32  `db:"message_count"`
	LastMessageID              int64  `db:"last_message_id"`
	LastActivityAt             int64  `db:"last_activity_at"`
	CreatedAt                  int64  `db:"created_at"`
	UpdatedAt                  int64  `db:"updated_at"`
	DeletedAt                  int64  `db:"deleted_at"`
}

func (r *threadRow) toModel() *model.Thread {
	return &model.Thread{
		ID:                         r.ID,
		GuildID:                    r.GuildID,
		ParentChannelID:            r.ParentChannelID,
		StarterMessageID:           r.StarterMessageID,
		CreatorUserID:              r.CreatorUserID,
		Name:                       r.Name,
		Archived:                   r.Archived,
		Locked:                     r.Locked,
		AutoArchiveDurationMinutes: r.AutoArchiveDurationMinutes,
		MessageCount:               r.MessageCount,
		LastMessageID:              r.LastMessageID,
		LastActivityAt:             r.LastActivityAt,
		CreatedAt:                  r.CreatedAt,
		UpdatedAt:                  r.UpdatedAt,
		DeletedAt:                  r.DeletedAt,
	}
}

func (s *SQLStore) CreateThread(ctx context.Context, thread *model.Thread) (*model.Thread, error) {
	row, err := scanOne(
		ctx, s.q, createThreadQuery, pgx.RowToStructByName[threadRow],
		thread.ID,
		thread.GuildID,
		thread.ParentChannelID,
		thread.StarterMessageID,
		thread.CreatorUserID,
		thread.Name,
		thread.Archived,
		thread.Locked,
		thread.AutoArchiveDurationMinutes,
		thread.MessageCount,
		thread.LastMessageID,
		thread.LastActivityAt,
		thread.CreatedAt,
		thread.UpdatedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return nil, ErrThreadAlreadyExists
		}
		return nil, err
	}
	return row.toModel(), nil
}

func (s *SQLStore) GetThread(ctx context.Context, threadID int64) (*model.Thread, error) {
	row, err := scanOne(ctx, s.q, getThreadQuery, pgx.RowToStructByName[threadRow], threadID)
	if err != nil {
		return nil, err
	}
	return row.toModel(), nil
}

func (s *SQLStore) GetThreadForUpdate(ctx context.Context, threadID int64) (*model.Thread, error) {
	row, err := scanOne(ctx, s.q, getThreadForUpdateQuery, pgx.RowToStructByName[threadRow], threadID)
	if err != nil {
		return nil, err
	}
	return row.toModel(), nil
}

func (s *SQLStore) ListThreads(ctx context.Context, params ListThreadsParams) ([]*model.Thread, error) {
	rows, err := scanMany(
		ctx, s.q, listThreadsQuery, pgx.RowToStructByName[threadRow],
		params.ParentChannelID,
		params.Archived,
		params.BeforeLastActivityAt,
		params.BeforeID,
		params.Limit,
	)
	if err != nil {
		return nil, err
	}
	threads := make([]*model.Thread, 0, len(rows))
	for i := range rows {
		threads = append(threads, rows[i].toModel())
	}
	return threads, nil
}

func (s *SQLStore) ListThreadIDsByParentChannels(ctx context.Context, parentChannelIDs []int64) ([]int64, error) {
	ids := uniquePositiveIDs(parentChannelIDs)
	if len(ids) == 0 {
		return nil, nil
	}
	return scanMany(ctx, s.q, listThreadIDsByParentChannelsQuery, pgx.RowTo[int64], ids)
}

func (s *SQLStore) UpdateThread(ctx context.Context, params UpdateThreadParams) (*model.Thread, error) {
	args := new(queryArgs)
	sets := []string{"updated_at = " + args.bind(params.UpdatedAt)}
	if params.Name != nil {
		sets = append(sets, "name = "+args.bind(*params.Name))
	}
	if params.Archived != nil {
		sets = append(sets, "archived = "+args.bind(*params.Archived))
	}
	if params.Locked != nil {
		sets = append(sets, "locked = "+args.bind(*params.Locked))
	}
	if params.AutoArchiveDurationMinutes != nil {
		sets = append(sets, "auto_archive_duration_minutes = "+args.bind(*params.AutoArchiveDurationMinutes))
	}
	threadIDArg := args.bind(params.ThreadID)
	query := fmt.Sprintf(`
		UPDATE channel_threads
		SET %s
		WHERE id = %s AND deleted_at = 0
		RETURNING %s
	`, strings.Join(sets, ", "), threadIDArg, threadColumns)
	row, err := scanOne(ctx, s.q, query, pgx.RowToStructByName[threadRow], args.values...)
	if err != nil {
		return nil, err
	}
	return row.toModel(), nil
}

func (s *SQLStore) DeleteThread(ctx context.Context, threadID, deletedAt int64) (*model.Thread, error) {
	row, err := scanOne(ctx, s.q, deleteThreadQuery, pgx.RowToStructByName[threadRow], threadID, deletedAt)
	if err != nil {
		return nil, err
	}
	return row.toModel(), nil
}

func (s *SQLStore) JoinThread(ctx context.Context, threadID, userID, joinedAt int64) (bool, error) {
	tag, err := s.q.Exec(ctx, joinThreadStatement, threadID, userID, joinedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) LeaveThread(ctx context.Context, threadID, userID int64) (bool, error) {
	tag, err := s.q.Exec(ctx, leaveThreadStatement, threadID, userID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) IsThreadMember(ctx context.Context, threadID, userID int64) (bool, error) {
	return scanOne(ctx, s.q, isThreadMemberQuery, pgx.RowTo[bool], threadID, userID)
}

type threadMemberStatsRow struct {
	ThreadID    int64 `db:"thread_id"`
	MemberCount int32 `db:"member_count"`
	Joined      bool  `db:"joined"`
}

func (s *SQLStore) CountThreadMembers(ctx context.Context, threadID int64) (int32, error) {
	return scanOne(ctx, s.q, countThreadMembersQuery, pgx.RowTo[int32], threadID)
}

func (s *SQLStore) ListThreadMemberStats(ctx context.Context, threadIDs []int64, userID int64) (map[int64]ThreadMemberStats, error) {
	ids := uniquePositiveIDs(threadIDs)
	stats := make(map[int64]ThreadMemberStats, len(ids))
	if len(ids) == 0 {
		return stats, nil
	}
	rows, err := scanMany(ctx, s.q, listThreadMemberStatsQuery, pgx.RowToStructByName[threadMemberStatsRow], ids, userID)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		stats[row.ThreadID] = ThreadMemberStats{
			MemberCount: row.MemberCount,
			Joined:      row.Joined,
		}
	}
	return stats, nil
}

func (s *SQLStore) TouchThreadActivity(ctx context.Context, threadID, messageID, activityAt int64) error {
	_, err := s.q.Exec(ctx, touchThreadActivityStatement, threadID, messageID, activityAt)
	return err
}

func (s *SQLStore) RefreshThreadActivity(ctx context.Context, threadID int64) error {
	_, err := s.q.Exec(ctx, refreshThreadActivityStatement, threadID, int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER))
	return err
}

func (s *SQLStore) SetMessageHasThreadFlag(ctx context.Context, messageID int64, hasThread bool, updatedAt int64) (*model.Message, error) {
	row, err := scanOne(
		ctx, s.q, setMessageHasThreadFlagQuery, pgx.RowToStructByName[messageRow],
		messageID,
		hasThread,
		int32(messagev1.MessageFlag_MESSAGE_FLAG_HAS_THREAD),
		updatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, sql.ErrNoRows
		}
		return nil, err
	}
	return row.toModel()
}
