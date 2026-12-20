package ratelimit

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/zeromicro/go-zero/core/logx"

	"github.com/soasurs/cordis/pkg/clientip"
	coreratelimit "github.com/soasurs/cordis/pkg/ratelimit"
)

const (
	// PolicySourceIPGuard is a high-volume safety guard shared by requests
	// from one public source address. Per-user and endpoint policies provide
	// the normal business quotas.
	PolicySourceIPGuard = "source_ip_guard"
	// PolicyAuthenticatedUser is the general per-user policy applied after
	// access-token verification succeeds.
	PolicyAuthenticatedUser = "authenticated_user"
	// PolicyRegisterIP limits registration attempts from one source address.
	PolicyRegisterIP = "register_ip"
	// PolicyRegisterEmail limits registration attempts for one normalized email.
	PolicyRegisterEmail = "register_email"
	// PolicyLoginIP limits login attempts from one source address.
	PolicyLoginIP = "login_ip"
	// PolicyLoginEmail limits login attempts for one normalized email.
	PolicyLoginEmail = "login_email"
	// PolicyConfirmPasswordResetIP limits password-reset confirmations by source address.
	PolicyConfirmPasswordResetIP = "confirm_password_reset_ip"
	// PolicyConfirmEmailChangeIP limits email-change confirmations by source address.
	PolicyConfirmEmailChangeIP = "confirm_email_change_ip"
	// PolicyEmailChangeUser limits email-change requests by authenticated user.
	PolicyEmailChangeUser = "email_change_user"
	// PolicyGetUserProfileIP limits anonymous profile reads by source address.
	PolicyGetUserProfileIP = "get_user_profile_ip"
	// PolicyCheckEmailAvailabilityIP limits anonymous availability checks by source address.
	PolicyCheckEmailAvailabilityIP = "check_email_availability_ip"
	// PolicyCheckUsernameAvailabilityIP limits username availability checks by source address.
	PolicyCheckUsernameAvailabilityIP = "check_username_availability_ip"
	// PolicyCheckUsernameAvailabilityUser limits username availability checks by authenticated user.
	PolicyCheckUsernameAvailabilityUser = "check_username_availability_user"
	// PolicyGetAvatarUploadConstraintsIP limits avatar constraint discovery by source address.
	PolicyGetAvatarUploadConstraintsIP = "get_avatar_upload_constraints_ip"
	// PolicyResolvePresenceIP limits presence reconciliation by source address.
	PolicyResolvePresenceIP = "resolve_presence_ip"
	// PolicyResolvePresenceUser limits presence reconciliation by authenticated user.
	PolicyResolvePresenceUser = "resolve_presence_user"
	// PolicyRecoveryRequestIP limits aggregate recovery mail requests by source address.
	PolicyRecoveryRequestIP = "recovery_request_ip"
	// PolicyCreateMessageUser limits message creation by author.
	PolicyCreateMessageUser = "create_message_user"
	// PolicyCreateMessageChannel limits aggregate message creation in a channel.
	PolicyCreateMessageChannel = "create_message_channel"
	// PolicyReactionWriteUser limits reaction mutations by user.
	PolicyReactionWriteUser = "reaction_write_user"
	// PolicyTriggerTypingUser limits typing indicators by user.
	PolicyTriggerTypingUser = "trigger_typing_user"
	// PolicyNotificationSettingWriteUser limits notification preference writes by user.
	PolicyNotificationSettingWriteUser = "notification_setting_write_user"
	// PolicyRelationshipWrite is shared by relationship mutations from one user.
	PolicyRelationshipWrite = "relationship_write"
	// PolicySendFriendRequestMinute limits short-term friend requests by sender.
	PolicySendFriendRequestMinute = "send_friend_request_minute"
	// PolicySendFriendRequestDay limits daily friend requests by sender.
	PolicySendFriendRequestDay = "send_friend_request_day"
	// PolicyBlockUnblockDebounce is shared by block and unblock for one user pair.
	PolicyBlockUnblockDebounce = "block_unblock_debounce"
	// PolicyCreateGuildUser limits guild creation by owner.
	PolicyCreateGuildUser = "create_guild_user"
	// PolicyGuildResourceCreateActor limits role, channel, and invite creation by actor.
	PolicyGuildResourceCreateActor = "guild_resource_create_actor"
	// PolicyGuildResourceCreateGuild limits role, channel, and invite creation in a guild.
	PolicyGuildResourceCreateGuild = "guild_resource_create_guild"
	// PolicyJoinGuildInviteUser limits invite joins by user.
	PolicyJoinGuildInviteUser = "join_guild_invite_user"
	// PolicyJoinGuildInviteIP limits invite joins by source address.
	PolicyJoinGuildInviteIP = "join_guild_invite_ip"
)

var ipPolicies = [...]string{
	PolicySourceIPGuard,
	PolicyRegisterIP,
	PolicyLoginIP,
	PolicyConfirmPasswordResetIP,
	PolicyConfirmEmailChangeIP,
	PolicyGetUserProfileIP,
	PolicyCheckEmailAvailabilityIP,
	PolicyCheckUsernameAvailabilityIP,
	PolicyGetAvatarUploadConstraintsIP,
	PolicyResolvePresenceIP,
	PolicyRecoveryRequestIP,
	PolicyJoinGuildInviteIP,
}

var requiredPolicies = [...]string{
	PolicyAuthenticatedUser,
	PolicyEmailChangeUser,
	PolicyRegisterEmail,
	PolicyLoginEmail,
	PolicyCheckUsernameAvailabilityUser,
	PolicyResolvePresenceUser,
	PolicyCreateMessageUser,
	PolicyCreateMessageChannel,
	PolicyReactionWriteUser,
	PolicyTriggerTypingUser,
	PolicyNotificationSettingWriteUser,
	PolicyRelationshipWrite,
	PolicySendFriendRequestMinute,
	PolicySendFriendRequestDay,
	PolicyBlockUnblockDebounce,
	PolicyCreateGuildUser,
	PolicyGuildResourceCreateActor,
	PolicyGuildResourceCreateGuild,
	PolicyJoinGuildInviteUser,
}

type requestState struct {
	limiter  coreratelimit.Limiter
	scope    clientip.Scope
	clientIP string
}

type requestStateKey struct{}

// UnaryInterceptor applies the coarse source-IP guard and makes request
// limiter state available to authentication and later endpoint policies.
func UnaryInterceptor(
	limiter coreratelimit.Limiter,
	resolver *ClientIPResolver,
) connect.Interceptor {
	return connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			if limiter == nil || resolver == nil {
				return nil, connect.NewError(connect.CodeInternal, errors.New("rate limiter is not configured"))
			}
			clientIP, err := resolver.Resolve(req.Peer().Addr, req.Header())
			if err != nil {
				logx.WithContext(ctx).Errorw("resolve client ip", logx.Field("error", err))
				return nil, connect.NewError(connect.CodeInternal, errors.New("resolve client address"))
			}
			state := &requestState{
				limiter: limiter, scope: clientip.SourceScope(clientIP), clientIP: clientIP.String(),
			}
			ctx = context.WithValue(ctx, requestStateKey{}, state)
			decision, err := limiter.Take(ctx,
				PolicyForFamily(PolicySourceIPGuard, state.scope.Family), state.scope.Key(), 1,
			)
			if err != nil {
				return nil, limiterError(ctx, err)
			}
			if !decision.Allowed {
				return nil, exhaustedError(decision)
			}
			return next(ctx, req)
		}
	})
}

// CheckAuthenticated applies the general authenticated-user policy when the
// request passed through UnaryInterceptor. Direct handler calls without an
// interceptor are left unchanged for focused unit tests.
func CheckAuthenticated(ctx context.Context, userID int64) error {
	return CheckKey(ctx, PolicyAuthenticatedUser, strconv.FormatInt(userID, 10))
}

// ClientIP returns the trusted client address extracted by UnaryInterceptor.
func ClientIP(ctx context.Context) (string, bool) {
	state, ok := ctx.Value(requestStateKey{}).(*requestState)
	if !ok || state == nil || state.clientIP == "" {
		return "", false
	}
	return state.clientIP, true
}

// CheckIP consumes one unit from policy using the trusted client IP.
func CheckIP(ctx context.Context, policy string) error {
	state, ok := ctx.Value(requestStateKey{}).(*requestState)
	if !ok || state == nil || !state.scope.Prefix.IsValid() {
		return nil
	}
	return CheckKey(ctx, PolicyForFamily(policy, state.scope.Family), state.scope.Key())
}

// CheckKey consumes one unit from a named policy. Direct handler calls that
// bypass UnaryInterceptor are unchanged for focused unit tests.
func CheckKey(ctx context.Context, policy, key string) error {
	state, ok := ctx.Value(requestStateKey{}).(*requestState)
	if !ok || state == nil {
		return nil
	}
	decision, err := state.limiter.Take(ctx, policy, key, 1)
	if err != nil {
		return limiterError(ctx, err)
	}
	if !decision.Allowed {
		return exhaustedError(decision)
	}
	return nil
}

// EmailKey returns a stable, non-reversible key for a normalized email.
func EmailKey(email string) string {
	normalized := strings.ToLower(strings.TrimSpace(email))
	return fmt.Sprintf("%x", sha256.Sum256([]byte(normalized)))
}

// RequiredPolicies returns every API policy required at service startup.
func RequiredPolicies() []string {
	result := append([]string(nil), requiredPolicies[:]...)
	for _, policy := range ipPolicies {
		result = append(result,
			PolicyForFamily(policy, clientip.FamilyIPv4),
			PolicyForFamily(policy, clientip.FamilyIPv6),
		)
	}
	return result
}

// PolicyForFamily selects the configured policy for an IP source family.
func PolicyForFamily(policy string, family clientip.Family) string {
	return policy + "_" + string(family)
}

func limiterError(ctx context.Context, err error) error {
	logx.WithContext(ctx).Errorw("rate limiter", logx.Field("error", err))
	return connect.NewError(connect.CodeInternal, errors.New("rate limiter unavailable"))
}

func exhaustedError(decision coreratelimit.Decision) error {
	retryAfter := max(decision.RetryAfter, time.Second)
	retryAfterSeconds := int64((retryAfter + time.Second - 1) / time.Second)
	err := connect.NewError(connect.CodeResourceExhausted, errors.New("rate limit exceeded"))
	err.Meta().Set("Retry-After", strconv.FormatInt(retryAfterSeconds, 10))
	err.Meta().Set("X-RateLimit-Limit", strconv.FormatInt(decision.Limit, 10))
	err.Meta().Set("X-RateLimit-Remaining", strconv.FormatInt(decision.Remaining, 10))
	return err
}
