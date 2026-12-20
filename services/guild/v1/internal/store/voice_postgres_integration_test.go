//go:build integration

package store

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

func testGuildVoiceStates(t *testing.T, s Store) {
	ctx := t.Context()

	state, err := s.UpsertGuildVoiceState(ctx, &model.VoiceState{
		GuildID:   7701,
		ChannelID: 7801,
		UserID:    7901,
		SessionID: "sess-1",
		SelfMute:  true,
		JoinedAt:  1000,
		UpdatedAt: 1000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(7801), state.ChannelID)
	require.True(t, state.SelfMute)
	require.False(t, state.ServerMute)

	// Moderator server-mutes user.
	serverMute := true
	updated, err := s.UpdateGuildVoiceState(ctx, UpdateGuildVoiceStateParams{
		GuildID:    7701,
		UserID:     7901,
		ServerMute: &serverMute,
		UpdatedAt:  1500,
	})
	require.NoError(t, err)
	require.True(t, updated.ServerMute)
	require.True(t, updated.SelfMute)

	// Switching channel must preserve server_mute and joined_at.
	moved, err := s.UpsertGuildVoiceState(ctx, &model.VoiceState{
		GuildID:   7701,
		ChannelID: 7802,
		UserID:    7901,
		SessionID: "sess-1",
		SelfMute:  false,
		JoinedAt:  2000,
		UpdatedAt: 2000,
	})
	require.NoError(t, err)
	require.Equal(t, int64(7802), moved.ChannelID)
	require.True(t, moved.ServerMute)
	require.False(t, moved.SelfMute)
	require.Equal(t, int64(1000), moved.JoinedAt)

	_, err = s.UpsertGuildVoiceState(ctx, &model.VoiceState{
		GuildID:   7701,
		ChannelID: 7802,
		UserID:    7902,
		SessionID: "sess-2",
		JoinedAt:  2100,
		UpdatedAt: 2100,
	})
	require.NoError(t, err)

	list, err := s.ListGuildVoiceStates(ctx, 7701)
	require.NoError(t, err)
	require.Len(t, list, 2)

	byChannel, err := s.ListGuildVoiceStatesByChannels(ctx, []int64{7802})
	require.NoError(t, err)
	require.Len(t, byChannel, 2)

	removed, err := s.DeleteGuildChannelVoiceStates(ctx, 7802)
	require.NoError(t, err)
	require.Len(t, removed, 2)

	_, err = s.GetGuildVoiceState(ctx, 7701, 7901)
	require.ErrorIs(t, err, sql.ErrNoRows)

	_, err = s.UpsertGuildVoiceState(ctx, &model.VoiceState{
		GuildID: 7701, ChannelID: 7801, UserID: 7901, JoinedAt: 3000, UpdatedAt: 3000,
	})
	require.NoError(t, err)
	require.NoError(t, s.DeleteGuildVoiceStates(ctx, 7701))
	list, err = s.ListGuildVoiceStates(ctx, 7701)
	require.NoError(t, err)
	require.Empty(t, list)
}
