package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

type pinnedMessageRow struct {
	ID                  int64         `db:"id"`
	ChannelID           int64         `db:"channel_id"`
	AuthorID            int64         `db:"author_id"`
	Content             string        `db:"content"`
	Type                int32         `db:"type"`
	Flags               int32         `db:"flags"`
	ReferencedMessageID sql.NullInt64 `db:"referenced_message_id"`
	ReferencedChannelID sql.NullInt64 `db:"referenced_channel_id"`
	Attachments         string        `db:"attachments"`
	EditedAt            sql.NullInt64 `db:"edited_at"`
	CreatedAt           int64         `db:"created_at"`
	UpdatedAt           int64         `db:"updated_at"`
	Revision            int64         `db:"revision"`
	DeletedAt           int64         `db:"deleted_at"`
	MentionEveryone     bool          `db:"mention_everyone"`
	MentionChannelIDs   []int64       `db:"mention_channel_ids"`
	PinnedByUserID      int64         `db:"pinned_by_user_id"`
	PinnedAt            int64         `db:"pinned_at"`
}

func (s *SQLStore) LockChannelPins(ctx context.Context, channelID int64) error {
	_, err := s.q.Exec(ctx, lockChannelPinsStatement, fmt.Sprintf("cordis:message:pins:%d", channelID))
	return err
}

func (s *SQLStore) GetPinnedMessage(ctx context.Context, channelID, messageID int64) (int64, bool, error) {
	pinnedAt, err := scanOne(ctx, s.q, getPinnedMessageQuery, pgx.RowTo[int64], channelID, messageID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return pinnedAt, true, nil
}

func (s *SQLStore) CountPinnedMessages(ctx context.Context, channelID int64) (int, error) {
	return scanOne(ctx, s.q, countPinnedMessagesQuery, pgx.RowTo[int], channelID)
}

func (s *SQLStore) PinMessage(ctx context.Context, channelID, messageID, pinnedByUserID, pinnedAt int64) (bool, error) {
	tag, err := s.q.Exec(ctx, pinMessageStatement, channelID, messageID, pinnedByUserID, pinnedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) UnpinMessage(ctx context.Context, channelID, messageID int64) (bool, error) {
	tag, err := s.q.Exec(ctx, unpinMessageStatement, channelID, messageID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) ListPinnedMessageIDs(ctx context.Context, messageIDs []int64) (map[int64]bool, error) {
	result := make(map[int64]bool, len(messageIDs))
	if len(messageIDs) == 0 {
		return result, nil
	}
	ids, err := scanMany(ctx, s.q, listPinnedMessageIDsQuery, pgx.RowTo[int64], messageIDs)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		result[id] = true
	}
	return result, nil
}

func (s *SQLStore) ListPinnedMessages(ctx context.Context, channelID int64) ([]*model.PinnedMessage, error) {
	rows, err := scanMany(ctx, s.q, listPinnedMessagesQuery, pgx.RowToStructByName[pinnedMessageRow], channelID)
	if err != nil {
		return nil, err
	}
	items := make([]*model.PinnedMessage, 0, len(rows))
	for _, row := range rows {
		base := messageRow{
			ID:                  row.ID,
			ChannelID:           row.ChannelID,
			AuthorID:            row.AuthorID,
			Content:             row.Content,
			Type:                row.Type,
			Flags:               row.Flags,
			ReferencedMessageID: row.ReferencedMessageID,
			ReferencedChannelID: row.ReferencedChannelID,
			Attachments:         row.Attachments,
			EditedAt:            row.EditedAt,
			CreatedAt:           row.CreatedAt,
			UpdatedAt:           row.UpdatedAt,
			Revision:            row.Revision,
			DeletedAt:           row.DeletedAt,
			MentionEveryone:     row.MentionEveryone,
			MentionChannelIDs:   row.MentionChannelIDs,
		}
		msg, err := base.toModel()
		if err != nil {
			return nil, err
		}
		msg.Pinned = true
		items = append(items, &model.PinnedMessage{
			Message:        msg,
			PinnedByUserID: row.PinnedByUserID,
			PinnedAt:       row.PinnedAt,
		})
	}
	return items, nil
}
