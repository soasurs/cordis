package apierror

import (
	"errors"

	"connectrpc.com/connect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	apiv1 "github.com/soasurs/cordis/gen/api/v1"
	"github.com/soasurs/cordis/pkg/rpcerror"
)

const (
	CodeInvalidCredentials         = "auth.invalid_credentials"
	CodeEmailAlreadyExists         = "auth.email_already_exists"
	CodeInvalidAccessToken         = "auth.invalid_access_token"
	CodeInvalidRefreshToken        = "auth.invalid_refresh_token"
	CodeSessionExpired             = "auth.session_expired"
	CodeSessionRevoked             = "auth.session_revoked"
	CodeInvalidTwoFactorCode       = "auth.invalid_two_factor_code"
	CodeTwoFactorChallengeExpired  = "auth.two_factor_challenge_expired"
	CodeTwoFactorNotEnabled        = "auth.two_factor_not_enabled"
	CodeTwoFactorAlreadyEnabled    = "auth.two_factor_already_enabled"
	CodeTwoFactorEnrollmentPending = "auth.two_factor_enrollment_pending"
	CodeInvalidRegistrationInvite  = "auth.invalid_registration_invite"
	CodeRegistrationClosed         = "auth.registration_closed"
	CodeAvatarFileTooLarge         = "profile.avatar_file_too_large"
	CodeAvatarContentTypeInvalid   = "profile.avatar_content_type_invalid"
	CodeAvatarDimensionsExceeded   = "profile.avatar_dimensions_exceeded"
	CodeAvatarPixelsExceeded       = "profile.avatar_pixels_exceeded"
	CodeInvalidArgument            = "request.invalid_argument"
	CodeFailedPrecondition         = "request.failed_precondition"
	CodeRateLimitExceeded          = "rate_limit.exceeded"
	CodeCanceled                   = "request.canceled"
	CodeDeadlineExceeded           = "request.deadline_exceeded"
	CodeNotFound                   = "resource.not_found"
	CodeAlreadyExists              = "resource.already_exists"
	CodeConflict                   = "resource.conflict"
	CodePermissionDenied           = "auth.permission_denied"
	CodeResourceExhausted          = "system.resource_exhausted"
	CodeIdempotencyKeyReused       = "request.idempotency_key_reused"
	CodeUnavailable                = "system.unavailable"
	CodeInternal                   = "system.internal"
)

type mapping struct {
	connectCode connect.Code
	publicCode  string
	message     string
}

var reasonMappings = map[rpcerror.Key]mapping{
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidCredentials}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeInvalidCredentials,
		message:     "Invalid email or password.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidAccessToken}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeInvalidAccessToken,
		message:     "Invalid access token.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidRefreshToken}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeInvalidRefreshToken,
		message:     "Invalid refresh token.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorSessionExpired}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeSessionExpired,
		message:     "Session expired.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorSessionRevoked}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeSessionRevoked,
		message:     "Session revoked.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidTwoFactorCode}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeInvalidTwoFactorCode,
		message:     "Invalid authenticator code.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorTwoFactorChallengeExpired}: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeTwoFactorChallengeExpired,
		message:     "Two-factor challenge expired.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorTwoFactorNotEnabled}: {
		connectCode: connect.CodeFailedPrecondition,
		publicCode:  CodeTwoFactorNotEnabled,
		message:     "Two-factor authentication is not enabled.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorTwoFactorAlreadyEnabled}: {
		connectCode: connect.CodeFailedPrecondition,
		publicCode:  CodeTwoFactorAlreadyEnabled,
		message:     "Two-factor authentication is already enabled.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorTwoFactorEnrollmentPending}: {
		connectCode: connect.CodeFailedPrecondition,
		publicCode:  CodeTwoFactorEnrollmentPending,
		message:     "Two-factor enrollment is already pending.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidRegistrationInvite}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidRegistrationInvite,
		message:     "Invalid or unavailable registration invite.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorRegistrationClosed}: {
		connectCode: connect.CodeFailedPrecondition,
		publicCode:  CodeRegistrationClosed,
		message:     "Registration is currently closed.",
	},
	{Domain: rpcerror.UserDomain, Reason: rpcerror.UserEmailAlreadyExists}: {
		connectCode: connect.CodeAlreadyExists,
		publicCode:  CodeEmailAlreadyExists,
		message:     "Email already exists.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessageNotFound}: {
		connectCode: connect.CodeNotFound,
		publicCode:  CodeNotFound,
		message:     "Resource not found.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessagePermissionDenied}: {
		connectCode: connect.CodePermissionDenied,
		publicCode:  CodePermissionDenied,
		message:     "Permission denied.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessageInvalidRequest}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid request.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessageResourceLimitExceeded}: {
		connectCode: connect.CodeResourceExhausted,
		publicCode:  CodeResourceExhausted,
		message:     "Resource limit exceeded.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessageIdempotencyKeyReused}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeIdempotencyKeyReused,
		message:     "Idempotency key was already used with different request parameters.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessageSlowmodeActive}: {
		connectCode: connect.CodeResourceExhausted,
		publicCode:  CodeRateLimitExceeded,
		message:     "Slowmode is active in this channel. Please wait before sending another message.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidPasswordResetToken}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid or expired token.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidEmailVerificationToken}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid or expired token.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorInvalidEmailChangeToken}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid or expired token.",
	},
	{Domain: rpcerror.AuthenticatorDomain, Reason: rpcerror.AuthenticatorEmailChangeRateLimited}: {
		connectCode: connect.CodeResourceExhausted,
		publicCode:  CodeRateLimitExceeded,
		message:     "Too many email change requests. Please try again later.",
	},
	{Domain: rpcerror.UserDomain, Reason: rpcerror.UserEmailMismatch}: {
		connectCode: connect.CodeFailedPrecondition,
		publicCode:  CodeFailedPrecondition,
		message:     "Current email address does not match.",
	},
	{Domain: rpcerror.UserDomain, Reason: rpcerror.UserUsernameTaken}: {
		connectCode: connect.CodeAlreadyExists,
		publicCode:  CodeAlreadyExists,
		message:     "Username is already taken.",
	},
	{Domain: rpcerror.MediaDomain, Reason: rpcerror.MediaAvatarFileTooLarge}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeAvatarFileTooLarge,
		message:     "Avatar file is too large.",
	},
	{Domain: rpcerror.MediaDomain, Reason: rpcerror.MediaAvatarContentTypeInvalid}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeAvatarContentTypeInvalid,
		message:     "Avatar content type is invalid.",
	},
	{Domain: rpcerror.MediaDomain, Reason: rpcerror.MediaAvatarDimensionsExceeded}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeAvatarDimensionsExceeded,
		message:     "Avatar dimensions exceed limit.",
	},
	{Domain: rpcerror.MediaDomain, Reason: rpcerror.MediaAvatarPixelsExceeded}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeAvatarPixelsExceeded,
		message:     "Avatar pixel count exceeds limit.",
	},
	{Domain: rpcerror.UserDomain, Reason: rpcerror.UserRelationshipNotFound}: {
		connectCode: connect.CodeNotFound,
		publicCode:  CodeNotFound,
		message:     "Resource not found.",
	},
	{Domain: rpcerror.UserDomain, Reason: rpcerror.UserRelationshipAlreadyExists}: {
		connectCode: connect.CodeAlreadyExists,
		publicCode:  CodeAlreadyExists,
		message:     "Resource already exists.",
	},
	{Domain: rpcerror.UserDomain, Reason: rpcerror.UserRelationshipBlocked}: {
		connectCode: connect.CodePermissionDenied,
		publicCode:  CodePermissionDenied,
		message:     "Permission denied.",
	},
	{Domain: rpcerror.MessageDomain, Reason: rpcerror.MessageDmRequiresFriendship}: {
		connectCode: connect.CodePermissionDenied,
		publicCode:  CodePermissionDenied,
		message:     "Direct messages require friendship.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildNotFound}: {
		connectCode: connect.CodeNotFound,
		publicCode:  CodeNotFound,
		message:     "Resource not found.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildPermissionDenied}: {
		connectCode: connect.CodePermissionDenied,
		publicCode:  CodePermissionDenied,
		message:     "Permission denied.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildInvalidRequest}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid request.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildMemberAlreadyExists}: {
		connectCode: connect.CodeAlreadyExists,
		publicCode:  CodeAlreadyExists,
		message:     "Resource already exists.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildInviteNotFound}: {
		connectCode: connect.CodeNotFound,
		publicCode:  CodeNotFound,
		message:     "Resource not found.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildResourceLimitExceeded}: {
		connectCode: connect.CodeResourceExhausted,
		publicCode:  CodeResourceExhausted,
		message:     "Resource limit exceeded.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildChannelLayoutConflict}: {
		connectCode: connect.CodeAborted,
		publicCode:  CodeConflict,
		message:     "The channel layout changed. Refresh the channel list and try again.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildIdempotencyKeyReused}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeIdempotencyKeyReused,
		message:     "Idempotency key was already used with different request parameters.",
	},
	{Domain: rpcerror.GuildDomain, Reason: rpcerror.GuildVoiceUnavailable}: {
		connectCode: connect.CodeUnavailable,
		publicCode:  CodeUnavailable,
		message:     "Voice service is unavailable.",
	},
	{Domain: rpcerror.MediaDomain, Reason: rpcerror.MediaIdempotencyKeyReused}: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeIdempotencyKeyReused,
		message:     "Idempotency key was already used with different request parameters.",
	},
}

var codeMappings = map[codes.Code]mapping{
	codes.Canceled: {
		connectCode: connect.CodeCanceled,
		publicCode:  CodeCanceled,
		message:     "Request canceled.",
	},
	codes.InvalidArgument: {
		connectCode: connect.CodeInvalidArgument,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid request.",
	},
	codes.DeadlineExceeded: {
		connectCode: connect.CodeDeadlineExceeded,
		publicCode:  CodeDeadlineExceeded,
		message:     "Request timed out.",
	},
	codes.NotFound: {
		connectCode: connect.CodeNotFound,
		publicCode:  CodeNotFound,
		message:     "Resource not found.",
	},
	codes.AlreadyExists: {
		connectCode: connect.CodeAlreadyExists,
		publicCode:  CodeAlreadyExists,
		message:     "Resource already exists.",
	},
	codes.PermissionDenied: {
		connectCode: connect.CodePermissionDenied,
		publicCode:  CodePermissionDenied,
		message:     "Permission denied.",
	},
	codes.ResourceExhausted: {
		connectCode: connect.CodeResourceExhausted,
		publicCode:  CodeResourceExhausted,
		message:     "Resource exhausted.",
	},
	codes.FailedPrecondition: {
		connectCode: connect.CodeFailedPrecondition,
		publicCode:  CodeInvalidArgument,
		message:     "Invalid request state.",
	},
	codes.Aborted: {
		connectCode: connect.CodeAborted,
		publicCode:  CodeInternal,
		message:     "Request aborted.",
	},
	codes.Unavailable: {
		connectCode: connect.CodeUnavailable,
		publicCode:  CodeUnavailable,
		message:     "Service unavailable.",
	},
	codes.Unauthenticated: {
		connectCode: connect.CodeUnauthenticated,
		publicCode:  CodeInvalidCredentials,
		message:     "Unauthenticated.",
	},
}

func FromRPC(err error) error {
	if err == nil {
		return nil
	}

	if info, ok := rpcerror.Parse(err); ok {
		if mapping, ok := reasonMappings[info.Key()]; ok {
			return newConnectError(mapping)
		}
		return newConnectError(internalMapping())
	}

	if mapping, ok := codeMappings[status.Code(err)]; ok {
		return newConnectError(mapping)
	}
	return newConnectError(internalMapping())
}

func PublicCode(err error) string {
	info, ok := PublicInfo(err)
	if !ok {
		return ""
	}
	return info.GetCode()
}

func PublicInfo(err error) (*apiv1.PublicErrorInfo, bool) {
	if err == nil {
		return nil, false
	}

	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		return nil, false
	}
	for _, detail := range connectErr.Details() {
		value, err := detail.Value()
		if err != nil {
			continue
		}
		publicInfo, ok := value.(*apiv1.PublicErrorInfo)
		if ok {
			return publicInfo, true
		}
	}
	return nil, false
}

func newConnectError(mapping mapping) error {
	connectErr := connect.NewError(mapping.connectCode, errors.New(mapping.message))
	publicInfo := new(apiv1.PublicErrorInfo)
	publicInfo.SetCode(mapping.publicCode)
	publicInfo.SetMessage(mapping.message)
	detail, err := connect.NewErrorDetail(publicInfo)
	if err == nil {
		connectErr.AddDetail(detail)
	}
	return connectErr
}

func internalMapping() mapping {
	return mapping{
		connectCode: connect.CodeInternal,
		publicCode:  CodeInternal,
		message:     "Internal server error.",
	}
}
