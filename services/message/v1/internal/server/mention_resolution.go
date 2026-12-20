package server

import (
	"context"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/services/message/v1/internal/mention"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

// Keep this in sync with Guild's maxVisibleUserFilterBatch and User's
// maxUserProfileBatch; both downstream RPCs reject larger requests.
const mentionUserBatchSize = 100

// resolveMentions parses content, applies optional allowed_mentions filtering,
// checks mention permissions, and reduces the mention set to entities the
// service is willing to persist.
func (s *messageServer) resolveMentions(
	ctx context.Context,
	content string,
	allowed *messagev1.AllowedMentions,
	audience messageAudience,
	actorUserID int64,
) (model.MessageMentions, error) {
	parsed := mention.Parse(content)
	if allowed != nil {
		var err error
		parsed, err = applyAllowedMentions(parsed, allowed, s.svcCtx.Cfg.Limits.Mentions())
		if err != nil {
			return model.MessageMentions{}, err
		}
	}
	if audience.guildID == 0 {
		parsed.RoleIDs = nil
		parsed.ChannelIDs = nil
		parsed.Everyone = false
		parsed.Here = false
		return s.filterMentionUsers(ctx, parsed, audience, actorUserID)
	}
	canMentionEveryone := audience.permissions&permissionMentionEveryone != 0
	if (parsed.Everyone || parsed.Here) && !canMentionEveryone {
		return model.MessageMentions{}, permissionDenied()
	}
	if len(parsed.RoleIDs) > 0 {
		roles, err := s.guildRoleMap(ctx, audience.guildID, actorUserID)
		if err != nil {
			return model.MessageMentions{}, err
		}
		kept := parsed.RoleIDs[:0]
		for _, roleID := range parsed.RoleIDs {
			role, ok := roles[roleID]
			if !ok {
				continue
			}
			if !canMentionEveryone && !role.GetMentionable() {
				return model.MessageMentions{}, permissionDenied()
			}
			kept = append(kept, roleID)
		}
		parsed.RoleIDs = kept
	}
	if len(parsed.ChannelIDs) > 0 {
		visibleChannels, err := s.guildVisibleChannelSet(ctx, audience.guildID, actorUserID)
		if err != nil {
			return model.MessageMentions{}, err
		}
		kept := parsed.ChannelIDs[:0]
		for _, chID := range parsed.ChannelIDs {
			if _, ok := visibleChannels[chID]; ok {
				kept = append(kept, chID)
			}
		}
		parsed.ChannelIDs = kept
	}
	return s.filterMentionUsers(ctx, parsed, audience, actorUserID)
}

func applyAllowedMentions(parsed mention.Set, allowed *messagev1.AllowedMentions, limit int) (mention.Set, error) {
	var (
		parseUsers    bool
		parseRoles    bool
		parseEveryone bool
	)
	seenParse := make(map[messagev1.MentionParseType]struct{}, len(allowed.GetParse()))
	for _, entry := range allowed.GetParse() {
		if entry == messagev1.MentionParseType_MENTION_PARSE_TYPE_UNSPECIFIED {
			return mention.Set{}, invalidRequest("allowed_mentions.parse contains unspecified type")
		}
		if _, dup := seenParse[entry]; dup {
			return mention.Set{}, invalidRequest("allowed_mentions.parse contains duplicate type")
		}
		seenParse[entry] = struct{}{}
		switch entry {
		case messagev1.MentionParseType_MENTION_PARSE_TYPE_USERS:
			parseUsers = true
		case messagev1.MentionParseType_MENTION_PARSE_TYPE_ROLES:
			parseRoles = true
		case messagev1.MentionParseType_MENTION_PARSE_TYPE_EVERYONE:
			parseEveryone = true
		default:
			return mention.Set{}, invalidRequest("allowed_mentions.parse contains unknown type")
		}
	}
	if parseUsers && len(allowed.GetUsers()) > 0 {
		return mention.Set{}, invalidRequest("allowed_mentions.parse USERS cannot be combined with users list")
	}
	if parseRoles && len(allowed.GetRoles()) > 0 {
		return mention.Set{}, invalidRequest("allowed_mentions.parse ROLES cannot be combined with roles list")
	}
	if len(allowed.GetUsers())+len(allowed.GetRoles()) > limit {
		return mention.Set{}, resourceLimitExceeded("allowed_mentions limit exceeded")
	}
	userAllow := make(map[int64]struct{}, len(allowed.GetUsers()))
	for _, id := range allowed.GetUsers() {
		if id <= 0 {
			return mention.Set{}, invalidRequest("allowed_mentions.users must contain positive ids")
		}
		userAllow[id] = struct{}{}
	}
	roleAllow := make(map[int64]struct{}, len(allowed.GetRoles()))
	for _, id := range allowed.GetRoles() {
		if id <= 0 {
			return mention.Set{}, invalidRequest("allowed_mentions.roles must contain positive ids")
		}
		roleAllow[id] = struct{}{}
	}

	out := mention.Set{
		ChannelIDs: parsed.ChannelIDs,
	}
	if parseUsers {
		out.UserIDs = parsed.UserIDs
	} else if len(userAllow) > 0 {
		for _, id := range parsed.UserIDs {
			if _, ok := userAllow[id]; ok {
				out.UserIDs = append(out.UserIDs, id)
			}
		}
	}
	if parseRoles {
		out.RoleIDs = parsed.RoleIDs
	} else if len(roleAllow) > 0 {
		for _, id := range parsed.RoleIDs {
			if _, ok := roleAllow[id]; ok {
				out.RoleIDs = append(out.RoleIDs, id)
			}
		}
	}
	if parseEveryone {
		out.Everyone = parsed.Everyone
		out.Here = parsed.Here
	}
	return out, nil
}

// filterMentionUsers drops user mentions whose profiles no longer exist and
// normalizes the resulting set to ascending ID order.
func (s *messageServer) filterMentionUsers(ctx context.Context, parsed mention.Set, audience messageAudience, actorUserID int64) (model.MessageMentions, error) {
	if len(parsed.UserIDs) > 0 {
		if audience.guildID != 0 {
			visible, err := s.filterGuildVisibleUsers(ctx, audience, actorUserID, parsed.UserIDs)
			if err != nil {
				return model.MessageMentions{}, err
			}
			parsed.UserIDs = visible
		}
		users, err := s.filterExistingUsers(ctx, parsed.UserIDs)
		if err != nil {
			return model.MessageMentions{}, err
		}
		parsed.UserIDs = users
	}
	return toMessageMentions(parsed), nil
}

func (s *messageServer) filterGuildVisibleUsers(ctx context.Context, audience messageAudience, actorUserID int64, userIDs []int64) ([]int64, error) {
	visible := make([]int64, 0, len(userIDs))
	channelID := audience.guildChannelID()
	for start := 0; start < len(userIDs); start += mentionUserBatchSize {
		end := min(start+mentionUserBatchSize, len(userIDs))
		req := new(guildv1.FilterGuildChannelVisibleUsersRequest)
		req.SetGuildId(audience.guildID)
		req.SetActorUserId(actorUserID)
		req.SetChannelId(channelID)
		req.SetUserIds(userIDs[start:end])
		resp, err := s.svcCtx.GuildClient.FilterGuildChannelVisibleUsers(ctx, req)
		if err != nil {
			return nil, err
		}
		if resp == nil {
			return nil, status.Error(codes.Internal, "guild service returned an invalid visibility response")
		}
		visible = append(visible, resp.GetUserIds()...)
	}
	return visible, nil
}

func toMessageMentions(set mention.Set) model.MessageMentions {
	slices.Sort(set.UserIDs)
	slices.Sort(set.RoleIDs)
	slices.Sort(set.ChannelIDs)
	return model.MessageMentions{
		UserIDs:    set.UserIDs,
		RoleIDs:    set.RoleIDs,
		ChannelIDs: set.ChannelIDs,
		Everyone:   set.Everyone || set.Here,
	}
}

func (s *messageServer) guildRoleMap(ctx context.Context, guildID, actorUserID int64) (map[int64]*guildv1.GuildRole, error) {
	req := new(guildv1.ListGuildRolesRequest)
	req.SetGuildId(guildID)
	req.SetActorUserId(actorUserID)
	resp, err := s.svcCtx.GuildClient.ListGuildRoles(ctx, req)
	if err != nil {
		return nil, err
	}
	roles := make(map[int64]*guildv1.GuildRole, len(resp.GetRoles()))
	for _, role := range resp.GetRoles() {
		if role.GetGuildId() == guildID && role.GetId() > 0 && !role.GetIsDefault() {
			roles[role.GetId()] = role
		}
	}
	return roles, nil
}

func (s *messageServer) guildVisibleChannelSet(ctx context.Context, guildID, actorUserID int64) (map[int64]struct{}, error) {
	req := new(guildv1.ListGuildChannelsRequest)
	req.SetGuildId(guildID)
	req.SetActorUserId(actorUserID)
	resp, err := s.svcCtx.GuildClient.ListGuildChannels(ctx, req)
	if err != nil {
		return nil, err
	}
	channels := make(map[int64]struct{}, len(resp.GetChannels()))
	for _, ch := range resp.GetChannels() {
		if ch.GetGuildId() == guildID && ch.GetId() > 0 {
			channels[ch.GetId()] = struct{}{}
		}
	}
	return channels, nil
}

func (s *messageServer) filterExistingUsers(ctx context.Context, userIDs []int64) ([]int64, error) {
	found := make(map[int64]struct{}, len(userIDs))
	for start := 0; start < len(userIDs); start += mentionUserBatchSize {
		end := min(start+mentionUserBatchSize, len(userIDs))
		req := new(userv1.BatchGetUserProfilesRequest)
		req.SetUserIds(userIDs[start:end])
		resp, err := s.svcCtx.UserClient.BatchGetUserProfiles(ctx, req)
		if err != nil {
			return nil, err
		}
		if resp == nil {
			return nil, status.Error(codes.Internal, "user service returned an invalid response")
		}
		for _, profile := range resp.GetProfiles() {
			if profile == nil || profile.GetUserId() <= 0 {
				continue
			}
			found[profile.GetUserId()] = struct{}{}
		}
	}
	values := make([]int64, 0, len(userIDs))
	for _, userID := range userIDs {
		if _, ok := found[userID]; ok {
			values = append(values, userID)
		}
	}
	return values, nil
}
