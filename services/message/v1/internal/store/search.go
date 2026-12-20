package store

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

const searchMessagesQuery = `
	SELECT ` + messageColumns + `
	FROM messages
	WHERE channel_id = ANY($1::BIGINT[])
	  AND deleted_at = 0
	  AND ($2::BIGINT = 0 OR author_id = $2::BIGINT)
	  AND (NOT $3::BOOLEAN OR jsonb_array_length(attachments) > 0)
	  AND ($4::BIGINT = 0 OR id < $4::BIGINT)
	  AND (
	      to_tsvector('simple', content) @@ plainto_tsquery('simple', $5)
	      OR lower(content) LIKE $6 ESCAPE '\'
	  )
	ORDER BY id DESC
	LIMIT $7
`

func escapeLikeSubstring(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "%", `\%`)
	return strings.ReplaceAll(value, "_", `\_`)
}

func (s *SQLStore) SearchMessages(ctx context.Context, params SearchMessagesParams) ([]*model.Message, error) {
	channelIDs := uniquePositiveIDs(params.ChannelIDs)
	if len(channelIDs) == 0 {
		return nil, nil
	}
	query := strings.TrimSpace(params.Query)
	if query == "" {
		return nil, nil
	}
	likePattern := "%" + escapeLikeSubstring(strings.ToLower(query)) + "%"
	rows, err := scanMany(
		ctx,
		s.q,
		searchMessagesQuery,
		pgx.RowToStructByName[messageRow],
		channelIDs,
		params.AuthorID,
		params.HasAttachments,
		params.BeforeID,
		query,
		likePattern,
		params.Limit,
	)
	if err != nil {
		return nil, err
	}
	return messageRowsToModels(rows)
}
