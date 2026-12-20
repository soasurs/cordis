package server

import (
	"context"
	"database/sql"
	"sort"

	"github.com/soasurs/cordis/services/guild/v1/internal/model"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

func (s *fakeStore) UpsertGuildVoiceState(_ context.Context, state *model.VoiceState) (*model.VoiceState, error) {
	if s.voiceStates[state.GuildID] == nil {
		s.voiceStates[state.GuildID] = make(map[int64]*model.VoiceState)
	}
	if existing, ok := s.voiceStates[state.GuildID][state.UserID]; ok {
		copied := *existing
		copied.ChannelID = state.ChannelID
		copied.SessionID = state.SessionID
		copied.SelfMute = state.SelfMute
		copied.SelfDeaf = state.SelfDeaf
		copied.SelfVideo = state.SelfVideo
		copied.SelfStream = state.SelfStream
		copied.UpdatedAt = state.UpdatedAt
		s.voiceStates[state.GuildID][state.UserID] = &copied
		ret := copied
		return &ret, nil
	}
	copied := *state
	s.voiceStates[state.GuildID][state.UserID] = &copied
	ret := copied
	return &ret, nil
}

func (s *fakeStore) GetGuildVoiceState(_ context.Context, guildID, userID int64) (*model.VoiceState, error) {
	existing, ok := s.voiceStates[guildID][userID]
	if !ok {
		return nil, sql.ErrNoRows
	}
	copied := *existing
	return &copied, nil
}

func (s *fakeStore) UpdateGuildVoiceState(_ context.Context, params store.UpdateGuildVoiceStateParams) (*model.VoiceState, error) {
	existing, ok := s.voiceStates[params.GuildID][params.UserID]
	if !ok {
		return nil, sql.ErrNoRows
	}
	copied := *existing
	if params.SelfMute != nil {
		copied.SelfMute = *params.SelfMute
	}
	if params.SelfDeaf != nil {
		copied.SelfDeaf = *params.SelfDeaf
	}
	if params.SelfVideo != nil {
		copied.SelfVideo = *params.SelfVideo
	}
	if params.SelfStream != nil {
		copied.SelfStream = *params.SelfStream
	}
	if params.ServerMute != nil {
		copied.ServerMute = *params.ServerMute
	}
	if params.ServerDeaf != nil {
		copied.ServerDeaf = *params.ServerDeaf
	}
	copied.UpdatedAt = params.UpdatedAt
	s.voiceStates[params.GuildID][params.UserID] = &copied
	ret := copied
	return &ret, nil
}

func (s *fakeStore) DeleteGuildVoiceState(_ context.Context, guildID, userID int64) (*model.VoiceState, error) {
	existing, ok := s.voiceStates[guildID][userID]
	if !ok {
		return nil, sql.ErrNoRows
	}
	copied := *existing
	delete(s.voiceStates[guildID], userID)
	return &copied, nil
}

func (s *fakeStore) DeleteGuildChannelVoiceStates(_ context.Context, channelID int64) ([]*model.VoiceState, error) {
	var removed []*model.VoiceState
	for guildID, members := range s.voiceStates {
		for userID, state := range members {
			if state.ChannelID == channelID {
				copied := *state
				removed = append(removed, &copied)
				delete(s.voiceStates[guildID], userID)
			}
		}
	}
	return removed, nil
}

func (s *fakeStore) DeleteGuildVoiceStates(_ context.Context, guildID int64) error {
	delete(s.voiceStates, guildID)
	return nil
}

func (s *fakeStore) ListGuildVoiceStates(_ context.Context, guildID int64) ([]*model.VoiceState, error) {
	var out []*model.VoiceState
	for _, state := range s.voiceStates[guildID] {
		copied := *state
		out = append(out, &copied)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ChannelID != out[j].ChannelID {
			return out[i].ChannelID < out[j].ChannelID
		}
		return out[i].UserID < out[j].UserID
	})
	return out, nil
}

func (s *fakeStore) ListGuildVoiceStatesByChannels(_ context.Context, channelIDs []int64) ([]*model.VoiceState, error) {
	allowed := make(map[int64]struct{}, len(channelIDs))
	for _, id := range channelIDs {
		allowed[id] = struct{}{}
	}
	var out []*model.VoiceState
	for _, members := range s.voiceStates {
		for _, state := range members {
			if _, ok := allowed[state.ChannelID]; ok {
				copied := *state
				out = append(out, &copied)
			}
		}
	}
	return out, nil
}
