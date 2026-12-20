package server

import (
	"context"
	"database/sql"
	"errors"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
)

const (
	permissionViewChannel     = uint64(guildv1.GuildPermission_GUILD_PERMISSION_VIEW_CHANNEL)
	permissionSendMessages    = uint64(guildv1.GuildPermission_GUILD_PERMISSION_SEND_MESSAGES)
	permissionManageChannels  = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_CHANNELS)
	permissionManageMessages  = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_MESSAGES)
	permissionMentionEveryone = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MENTION_EVERYONE)
	permissionManageThreads   = uint64(guildv1.GuildPermission_GUILD_PERMISSION_MANAGE_THREADS)
)

type messageAudience struct {
	guildID          int64
	channelID        int64
	parentChannelID  int64
	userIDs          []int64
	permissions      uint64
	rateLimitPerUser int32
}

func (a messageAudience) guildChannelID() int64 {
	if a.parentChannelID > 0 {
		return a.parentChannelID
	}
	return a.channelID
}

func (s *messageServer) requireChannelPermission(
	ctx context.Context,
	channelID, userID int64,
	permission uint64,
) (messageAudience, error) {
	// DM channels are owned locally; a hit settles authorization without a
	// Guild round trip. A miss checks threads, then falls through to Guild.
	dmChannel, err := s.svcCtx.Store.GetDmChannel(ctx, channelID)
	if err == nil {
		if err := s.authorizeDmMessage(ctx, dmChannel, userID, permission); err != nil {
			return messageAudience{}, err
		}
		return messageAudience{userIDs: []int64{dmChannel.UserLo, dmChannel.UserHi}}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return messageAudience{}, err
	}

	thread, err := s.svcCtx.Store.GetThread(ctx, channelID)
	if err == nil {
		resp, authErr := s.authorizeGuildChannel(ctx, thread.ParentChannelID, userID, permission)
		if authErr != nil {
			return messageAudience{}, authErr
		}
		if permission&permissionSendMessages != 0 {
			if thread.Archived {
				return messageAudience{}, invalidRequest("thread is archived")
			}
			if thread.Locked && resp.GetPermissions()&permissionManageThreads == 0 {
				return messageAudience{}, permissionDenied()
			}
		}
		return messageAudience{
			guildID:          thread.GuildID,
			channelID:        thread.ID,
			parentChannelID:  thread.ParentChannelID,
			permissions:      resp.GetPermissions(),
			rateLimitPerUser: resp.GetRateLimitPerUser(),
		}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return messageAudience{}, err
	}

	resp, err := s.authorizeGuildChannel(ctx, channelID, userID, permission)
	if err != nil {
		return messageAudience{}, err
	}
	return messageAudience{
		guildID:          resp.GetGuildId(),
		channelID:        channelID,
		permissions:      resp.GetPermissions(),
		rateLimitPerUser: resp.GetRateLimitPerUser(),
	}, nil
}

func (s *messageServer) authorizeGuildChannel(
	ctx context.Context,
	channelID, userID int64,
	permission uint64,
) (*guildv1.AuthorizeGuildChannelResponse, error) {
	req := new(guildv1.AuthorizeGuildChannelRequest)
	req.SetChannelId(channelID)
	req.SetUserId(userID)
	req.SetPermission(permission)
	resp, err := s.svcCtx.GuildClient.AuthorizeGuildChannel(ctx, req)
	if err != nil {
		return nil, err
	}
	if !resp.GetAllowed() {
		return nil, permissionDenied()
	}
	if resp.GetChannelType() == guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_CATEGORY ||
		resp.GetChannelType() == guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_VOICE {
		return nil, invalidRequest("messages are only supported in text channels")
	}
	if resp.GetGuildId() <= 0 {
		return nil, errors.New("guild channel authorization returned invalid guild id")
	}
	return resp, nil
}
