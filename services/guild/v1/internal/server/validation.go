package server

import (
	"strings"
	"time"
	"unicode/utf8"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
)

const (
	defaultGuildLimit          = 50
	maxGuildLimit              = 100
	maxGuildNameRunes          = 100
	maxGuildDescriptionRunes   = 1024
	maxRoleNameRunes           = 100
	maxNicknameRunes           = 32
	maxRoleColor               = 0xFFFFFF
	maxChannelRateLimitSeconds = 21600
	maxModerationReasonRunes   = 512
	maxMemberTimeoutDuration   = 28 * 24 * time.Hour
)

func normalizeGuildName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", invalidRequest("guild name is required")
	}
	if utf8.RuneCountInString(name) > maxGuildNameRunes {
		return "", invalidRequest("guild name is too long")
	}
	return name, nil
}

func normalizeGuildDescription(description string) (string, error) {
	description = strings.TrimSpace(description)
	if utf8.RuneCountInString(description) > maxGuildDescriptionRunes {
		return "", invalidRequest("guild description is too long")
	}
	return description, nil
}

func normalizeRoleName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return "", invalidRequest("role name is required")
	}
	if utf8.RuneCountInString(name) > maxRoleNameRunes {
		return "", invalidRequest("role name is too long")
	}
	return name, nil
}

func normalizeNickname(nickname string) (string, error) {
	nickname = strings.TrimSpace(nickname)
	if utf8.RuneCountInString(nickname) > maxNicknameRunes {
		return "", invalidRequest("guild nickname is too long")
	}
	return nickname, nil
}

func normalizeModerationReason(reason string) (string, error) {
	reason = strings.TrimSpace(reason)
	if utf8.RuneCountInString(reason) > maxModerationReasonRunes {
		return "", invalidRequest("reason is too long")
	}
	return reason, nil
}

func validateRoleColor(color uint32) error {
	if color > maxRoleColor {
		return invalidRequest("role color must be a 24-bit RGB value")
	}
	return nil
}

func validateMemberTimeout(until, now int64) error {
	if until < 0 {
		return invalidRequest("communication_disabled_until must not be negative")
	}
	if until == 0 {
		return nil
	}
	if until <= now {
		return invalidRequest("communication_disabled_until must be in the future")
	}
	if until > now+maxMemberTimeoutDuration.Milliseconds() {
		return invalidRequest("communication_disabled_until exceeds maximum timeout duration")
	}
	return nil
}

func validateChannelRateLimit(channelType guildv1.GuildChannelType, rateLimit int32) error {
	if rateLimit < 0 || rateLimit > maxChannelRateLimitSeconds {
		return invalidRequest("rate_limit_per_user is out of range")
	}
	if rateLimit > 0 && channelType != guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_TEXT {
		return invalidRequest("rate_limit_per_user is only supported on text channels")
	}
	return nil
}

func validateChannelNSFW(channelType guildv1.GuildChannelType, nsfw bool) error {
	if nsfw && channelType == guildv1.GuildChannelType_GUILD_CHANNEL_TYPE_CATEGORY {
		return invalidRequest("category channels cannot be marked nsfw")
	}
	return nil
}

func validateIdempotencyKey(hasKey bool, key string, maxLength int) error {
	if !hasKey {
		return nil
	}
	switch {
	case key == "":
		return invalidRequest("idempotency key must not be empty")
	case len(key) > maxLength:
		return invalidRequest("idempotency key is too long")
	case strings.TrimSpace(key) != key:
		return invalidRequest("idempotency key must not have leading or trailing whitespace")
	default:
		return nil
	}
}

func normalizeLimit(value int32) (int, error) {
	if value == 0 {
		return defaultGuildLimit, nil
	}
	if value < 0 || int(value) > maxGuildLimit {
		return 0, invalidRequest("limit is out of range")
	}
	return int(value), nil
}

func normalizeMentionTargetsLimit(value int32) (int, error) {
	if value == 0 {
		return defaultMentionTargetsLimit, nil
	}
	if value < 0 || int(value) > maxMentionTargetsLimit {
		return 0, invalidRequest("limit is out of range")
	}
	return int(value), nil
}
