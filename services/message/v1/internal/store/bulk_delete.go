package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

const lockAuthorSlowmodeStatement = `
	SELECT pg_advisory_xact_lock(hashtextextended($1, 0))
`

const getLastAuthorMessageCreatedAtQuery = `
	SELECT COALESCE(MAX(created_at), 0)::BIGINT
	FROM messages
	WHERE channel_id = $1 AND author_id = $2
`

const bulkDeleteMessagesQuery = `
	UPDATE messages
	SET deleted_at = $3,
	    updated_at = $3,
	    revision = revision + 1
	WHERE channel_id = $1
	  AND id = ANY($2::BIGINT[])
	  AND deleted_at = 0
	  AND type <> $4
	RETURNING ` + messageColumns + `
`

const deleteBulkMessageMentionsStatement = `
	DELETE FROM message_mentions
	WHERE message_id = ANY($1::BIGINT[])
`

const deleteBulkMessageRoleMentionsStatement = `
	DELETE FROM message_role_mentions
	WHERE message_id = ANY($1::BIGINT[])
`

const unpinMessagesQuery = `
	DELETE FROM channel_pinned_messages
	WHERE channel_id = $1
	  AND message_id = ANY($2::BIGINT[])
	RETURNING message_id
`

func (s *SQLStore) LockAuthorSlowmode(ctx context.Context, channelID, authorID int64) error {
	_, err := s.q.Exec(ctx, lockAuthorSlowmodeStatement, fmt.Sprintf("slowmode:%d:%d", channelID, authorID))
	return err
}

func (s *SQLStore) GetLastAuthorMessageCreatedAt(ctx context.Context, channelID, authorID int64) (int64, error) {
	return scanOne(ctx, s.q, getLastAuthorMessageCreatedAtQuery, pgx.RowTo[int64], channelID, authorID)
}

func (s *SQLStore) BulkDeleteMessages(ctx context.Context, channelID int64, messageIDs []int64, deletedAt int64) ([]*model.Message, error) {
	ids := uniquePositiveIDs(messageIDs)
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := scanMany(ctx, s.q, bulkDeleteMessagesQuery, pgx.RowToStructByName[messageRow], channelID, ids, deletedAt, int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER))
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	deletedIDs := make([]int64, 0, len(rows))
	for i := range rows {
		deletedIDs = append(deletedIDs, rows[i].ID)
	}
	if _, err := s.q.Exec(ctx, deleteBulkMessageMentionsStatement, deletedIDs); err != nil {
		return nil, err
	}
	if _, err := s.q.Exec(ctx, deleteBulkMessageRoleMentionsStatement, deletedIDs); err != nil {
		return nil, err
	}
	return messageRowsToModels(rows)
}

func (s *SQLStore) UnpinMessages(ctx context.Context, channelID int64, messageIDs []int64) ([]int64, error) {
	ids := uniquePositiveIDs(messageIDs)
	if len(ids) == 0 {
		return nil, nil
	}
	return scanMany(ctx, s.q, unpinMessagesQuery, pgx.RowTo[int64], channelID, ids)
}
