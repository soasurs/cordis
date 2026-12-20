package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

type messageReactionRow struct {
	MessageID      int64  `db:"message_id"`
	Emoji          string `db:"emoji"`
	Count          int32  `db:"count"`
	Me             bool   `db:"me"`
	FirstCreatedAt int64  `db:"first_created_at"`
}

type reactionUserRow struct {
	UserID    int64 `db:"user_id"`
	CreatedAt int64 `db:"created_at"`
}

func (s *SQLStore) GetMessageForUpdate(ctx context.Context, messageID int64) (*model.Message, error) {
	row, err := scanOne(ctx, s.q, getMessageForUpdateQuery, pgx.RowToStructByName[messageRow], messageID)
	if err != nil {
		return nil, err
	}
	return row.toModel()
}

func (s *SQLStore) AddMessageReaction(ctx context.Context, messageID, channelID int64, emoji string, userID, createdAt int64) (bool, error) {
	tag, err := s.q.Exec(ctx, addMessageReactionStatement, messageID, channelID, emoji, userID, createdAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) RemoveMessageReaction(ctx context.Context, messageID int64, emoji string, userID int64) (bool, error) {
	tag, err := s.q.Exec(ctx, removeMessageReactionStatement, messageID, emoji, userID)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *SQLStore) CountMessageReactionEmojis(ctx context.Context, messageID int64) (int, error) {
	return scanOne(ctx, s.q, countMessageReactionEmojisQuery, pgx.RowTo[int], messageID)
}

func (s *SQLStore) HasMessageReactionEmoji(ctx context.Context, messageID int64, emoji string) (bool, error) {
	return scanOne(ctx, s.q, hasMessageReactionEmojiQuery, pgx.RowTo[bool], messageID, emoji)
}

func (s *SQLStore) CountMessageReactionUsers(ctx context.Context, messageID int64, emoji string) (int32, error) {
	return scanOne(ctx, s.q, countMessageReactionUsersQuery, pgx.RowTo[int32], messageID, emoji)
}

func (s *SQLStore) HasUserMessageReaction(ctx context.Context, messageID int64, emoji string, userID int64) (bool, error) {
	return scanOne(ctx, s.q, hasUserMessageReactionQuery, pgx.RowTo[bool], messageID, emoji, userID)
}

func (s *SQLStore) ListMessagesReactions(ctx context.Context, messageIDs []int64, viewerUserID int64) (map[int64][]model.MessageReaction, error) {
	result := make(map[int64][]model.MessageReaction, len(messageIDs))
	if len(messageIDs) == 0 {
		return result, nil
	}
	rows, err := scanMany(ctx, s.q, listMessagesReactionsQuery, pgx.RowToStructByName[messageReactionRow], messageIDs, viewerUserID)
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		result[row.MessageID] = append(result[row.MessageID], model.MessageReaction{
			Emoji: row.Emoji,
			Count: row.Count,
			Me:    row.Me,
		})
	}
	return result, nil
}

func (s *SQLStore) ListReactionUsers(ctx context.Context, params ListReactionUsersParams) ([]model.ReactionUser, error) {
	rows, err := scanMany(
		ctx,
		s.q,
		listReactionUsersQuery,
		pgx.RowToStructByName[reactionUserRow],
		params.MessageID,
		params.Emoji,
		params.AfterCreatedAt,
		params.AfterUserID,
		params.Limit,
	)
	if err != nil {
		return nil, err
	}
	users := make([]model.ReactionUser, 0, len(rows))
	for _, row := range rows {
		users = append(users, model.ReactionUser{
			UserID:    row.UserID,
			CreatedAt: row.CreatedAt,
		})
	}
	return users, nil
}
