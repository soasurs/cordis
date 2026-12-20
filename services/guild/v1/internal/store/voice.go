package store

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

type voiceStateRow struct {
	GuildID    int64  `db:"guild_id"`
	ChannelID  int64  `db:"channel_id"`
	UserID     int64  `db:"user_id"`
	SessionID  string `db:"session_id"`
	SelfMute   bool   `db:"self_mute"`
	SelfDeaf   bool   `db:"self_deaf"`
	SelfVideo  bool   `db:"self_video"`
	SelfStream bool   `db:"self_stream"`
	ServerMute bool   `db:"server_mute"`
	ServerDeaf bool   `db:"server_deaf"`
	JoinedAt   int64  `db:"joined_at"`
	UpdatedAt  int64  `db:"updated_at"`
}

func (s *SQLStore) UpsertGuildVoiceState(ctx context.Context, state *model.VoiceState) (*model.VoiceState, error) {
	row, err := scanOne(
		ctx,
		s.q,
		upsertGuildVoiceStateQuery,
		pgx.RowToStructByName[voiceStateRow],
		state.GuildID,
		state.ChannelID,
		state.UserID,
		state.SessionID,
		state.SelfMute,
		state.SelfDeaf,
		state.SelfVideo,
		state.SelfStream,
		state.JoinedAt,
		state.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return voiceStateFromRow(&row), nil
}

func (s *SQLStore) GetGuildVoiceState(ctx context.Context, guildID, userID int64) (*model.VoiceState, error) {
	row, err := scanOne(ctx, s.q, getGuildVoiceStateQuery, pgx.RowToStructByName[voiceStateRow], guildID, userID)
	if err != nil {
		return nil, err
	}
	return voiceStateFromRow(&row), nil
}

func (s *SQLStore) UpdateGuildVoiceState(ctx context.Context, params UpdateGuildVoiceStateParams) (*model.VoiceState, error) {
	selfMuteSet, selfMuteVal := optionalBool(params.SelfMute)
	selfDeafSet, selfDeafVal := optionalBool(params.SelfDeaf)
	selfVideoSet, selfVideoVal := optionalBool(params.SelfVideo)
	selfStreamSet, selfStreamVal := optionalBool(params.SelfStream)
	serverMuteSet, serverMuteVal := optionalBool(params.ServerMute)
	serverDeafSet, serverDeafVal := optionalBool(params.ServerDeaf)

	row, err := scanOne(
		ctx,
		s.q,
		updateGuildVoiceStateQuery,
		pgx.RowToStructByName[voiceStateRow],
		params.GuildID,
		params.UserID,
		selfMuteSet, selfMuteVal,
		selfDeafSet, selfDeafVal,
		selfVideoSet, selfVideoVal,
		selfStreamSet, selfStreamVal,
		serverMuteSet, serverMuteVal,
		serverDeafSet, serverDeafVal,
		params.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return voiceStateFromRow(&row), nil
}

func (s *SQLStore) DeleteGuildVoiceState(ctx context.Context, guildID, userID int64) (*model.VoiceState, error) {
	row, err := scanOne(ctx, s.q, deleteGuildVoiceStateQuery, pgx.RowToStructByName[voiceStateRow], guildID, userID)
	if err != nil {
		return nil, err
	}
	return voiceStateFromRow(&row), nil
}

func (s *SQLStore) DeleteGuildChannelVoiceStates(ctx context.Context, channelID int64) ([]*model.VoiceState, error) {
	rows, err := scanMany(ctx, s.q, deleteGuildChannelVoiceStatesQuery, pgx.RowToStructByName[voiceStateRow], channelID)
	if err != nil {
		return nil, err
	}
	return voiceStatesFromRows(rows), nil
}

func (s *SQLStore) DeleteGuildVoiceStates(ctx context.Context, guildID int64) error {
	_, err := s.q.Exec(ctx, deleteGuildVoiceStatesStatement, guildID)
	return err
}

func (s *SQLStore) ListGuildVoiceStates(ctx context.Context, guildID int64) ([]*model.VoiceState, error) {
	rows, err := scanMany(ctx, s.q, listGuildVoiceStatesQuery, pgx.RowToStructByName[voiceStateRow], guildID)
	if err != nil {
		return nil, err
	}
	return voiceStatesFromRows(rows), nil
}

func (s *SQLStore) ListGuildVoiceStatesByChannels(ctx context.Context, channelIDs []int64) ([]*model.VoiceState, error) {
	if len(channelIDs) == 0 {
		return nil, nil
	}
	rows, err := scanMany(ctx, s.q, listGuildVoiceStatesByChannelsQuery, pgx.RowToStructByName[voiceStateRow], channelIDs)
	if err != nil {
		return nil, err
	}
	return voiceStatesFromRows(rows), nil
}

func optionalBool(value *bool) (bool, bool) {
	if value == nil {
		return false, false
	}
	return true, *value
}

func voiceStateFromRow(row *voiceStateRow) *model.VoiceState {
	return &model.VoiceState{
		GuildID:    row.GuildID,
		ChannelID:  row.ChannelID,
		UserID:     row.UserID,
		SessionID:  row.SessionID,
		SelfMute:   row.SelfMute,
		SelfDeaf:   row.SelfDeaf,
		SelfVideo:  row.SelfVideo,
		SelfStream: row.SelfStream,
		ServerMute: row.ServerMute,
		ServerDeaf: row.ServerDeaf,
		JoinedAt:   row.JoinedAt,
		UpdatedAt:  row.UpdatedAt,
	}
}

func voiceStatesFromRows(rows []voiceStateRow) []*model.VoiceState {
	states := make([]*model.VoiceState, 0, len(rows))
	for i := range rows {
		states = append(states, voiceStateFromRow(&rows[i]))
	}
	return states
}
