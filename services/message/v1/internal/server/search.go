package server

import (
	"context"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/cursor"
)

const (
	defaultSearchMessagesLimit = 25
	maxSearchMessagesLimit     = 50
	maxSearchQueryRunes        = 200
)

func (s *messageServer) SearchMessages(
	ctx context.Context,
	req *messagev1.SearchMessagesRequest,
) (*messagev1.SearchMessagesResponse, error) {
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	if req.GetGuildId() < 0 {
		return nil, invalidRequest("guild id must not be negative")
	}
	if req.GetChannelId() < 0 {
		return nil, invalidRequest("channel id must not be negative")
	}
	if req.GetAuthorId() < 0 {
		return nil, invalidRequest("author id must not be negative")
	}
	if req.GetGuildId() == 0 && req.GetChannelId() == 0 {
		return nil, invalidRequest("guild_id or channel_id is required")
	}
	query := strings.TrimSpace(req.GetQuery())
	if query == "" {
		return nil, invalidRequest("search query is required")
	}
	if utf8.RuneCountInString(query) > maxSearchQueryRunes {
		return nil, invalidRequest("search query is too long")
	}
	limit, err := normalizeLimit(req.GetLimit(), defaultSearchMessagesLimit, maxSearchMessagesLimit)
	if err != nil {
		return nil, err
	}
	token, err := readCursor(req.HasCursor(), req.GetCursor())
	if err != nil {
		return nil, err
	}
	var beforeID int64
	if token != "" {
		payload, ok, decErr := cursor.Decode[messageSearchPayload](s.svcCtx.Cursors, cursor.KindMessageSearch, token)
		if decErr != nil {
			return nil, invalidRequest("cursor is invalid")
		}
		if ok && (payload.UserID != req.GetUserId() ||
			payload.GuildID != req.GetGuildId() ||
			payload.ChannelID != req.GetChannelId() ||
			payload.Query != query ||
			payload.AuthorID != req.GetAuthorId() ||
			payload.HasAttachments != req.GetHasAttachments() ||
			payload.BeforeID <= 0) {
			return nil, invalidRequest("cursor is invalid")
		}
		beforeID = payload.BeforeID
	}

	var channelIDs []int64
	if req.GetChannelId() > 0 {
		audience, authErr := s.requireChannelPermission(ctx, req.GetChannelId(), req.GetUserId(), permissionViewChannel)
		if authErr != nil {
			return nil, authErr
		}
		if req.GetGuildId() > 0 && audience.guildID != req.GetGuildId() {
			return nil, invalidRequest("channel does not belong to guild")
		}
		channelIDs = []int64{req.GetChannelId()}
	} else {
		guildReq := new(guildv1.ListGuildChannelsRequest)
		guildReq.SetGuildId(req.GetGuildId())
		guildReq.SetActorUserId(req.GetUserId())
		guildResp, guildErr := s.svcCtx.GuildClient.ListGuildChannels(ctx, guildReq)
		if guildErr != nil {
			return nil, guildErr
		}
		visibleTextIDs := make([]int64, 0, len(guildResp.GetChannels()))
		for _, ch := range guildResp.GetChannels() {
			if ch.GetType() == guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT && ch.GetId() > 0 {
				visibleTextIDs = append(visibleTextIDs, ch.GetId())
			}
		}
		if len(visibleTextIDs) == 0 {
			return new(messagev1.SearchMessagesResponse), nil
		}
		channelIDs = append(channelIDs, visibleTextIDs...)
		threadIDs, thErr := s.svcCtx.Store.ListThreadIDsByParentChannels(ctx, visibleTextIDs)
		if thErr != nil {
			return nil, mapStoreError(thErr)
		}
		channelIDs = append(channelIDs, threadIDs...)
	}

	messages, err := s.svcCtx.Store.SearchMessages(ctx, searchMessagesParams(
		channelIDs, query, req.GetAuthorId(), req.GetHasAttachments(), beforeID, limit+1,
	))
	if err != nil {
		return nil, mapStoreError(err)
	}
	page, hasMore := cursor.Trim(messages, limit)
	if len(page) == 0 {
		return new(messagev1.SearchMessagesResponse), nil
	}
	if err := s.hydrateAttachmentURLs(ctx, page...); err != nil {
		return nil, err
	}
	messageIDs := make([]int64, 0, len(page))
	authorIDs := make([]int64, 0, len(page))
	seenAuthors := make(map[int64]struct{}, len(page))
	for _, msg := range page {
		messageIDs = append(messageIDs, msg.ID)
		if _, seen := seenAuthors[msg.AuthorID]; !seen && msg.AuthorID > 0 {
			seenAuthors[msg.AuthorID] = struct{}{}
			authorIDs = append(authorIDs, msg.AuthorID)
		}
	}
	mentionsByMessage, err := s.svcCtx.Store.ListMessagesMentions(ctx, messageIDs)
	if err != nil {
		return nil, mapStoreError(err)
	}
	for _, msg := range page {
		if mentions, ok := mentionsByMessage[msg.ID]; ok {
			msg.Mentions = *mentions
		}
	}
	if err := s.hydrateMessageExtras(ctx, req.GetUserId(), page...); err != nil {
		return nil, err
	}
	authors, err := s.batchGetAuthorProfiles(ctx, authorIDs)
	if err != nil {
		return nil, err
	}

	resp := new(messagev1.SearchMessagesResponse)
	resp.SetMessages(messagesToProto(page))
	resp.SetAuthors(authors)
	if hasMore {
		next, encErr := s.svcCtx.Cursors.Encode(cursor.KindMessageSearch, messageSearchPayload{
			UserID:         req.GetUserId(),
			GuildID:        req.GetGuildId(),
			ChannelID:      req.GetChannelId(),
			Query:          query,
			AuthorID:       req.GetAuthorId(),
			HasAttachments: req.GetHasAttachments(),
			BeforeID:       page[len(page)-1].ID,
		})
		if encErr != nil {
			return nil, status.Error(codes.Internal, "failed to encode cursor")
		}
		resp.SetNextCursor(next)
	}
	return resp, nil
}

func (s *messageServer) batchGetAuthorProfiles(ctx context.Context, userIDs []int64) ([]*userv1.UserProfile, error) {
	if len(userIDs) == 0 {
		return nil, nil
	}
	const batchSize = 100
	profiles := make([]*userv1.UserProfile, 0, len(userIDs))
	for chunk := range slices.Chunk(userIDs, batchSize) {
		req := new(userv1.BatchGetUserProfilesRequest)
		req.SetUserIds(chunk)
		resp, err := s.svcCtx.UserClient.BatchGetUserProfiles(ctx, req)
		if err != nil {
			return nil, err
		}
		if resp == nil {
			return nil, status.Error(codes.Internal, "user service returned an invalid response")
		}
		profiles = append(profiles, resp.GetProfiles()...)
	}
	return profiles, nil
}
