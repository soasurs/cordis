package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	authenticatorv1 "github.com/soasurs/cordis/gen/authenticator/v1"
	mailerv1 "github.com/soasurs/cordis/gen/mailer/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/mail"
	"github.com/soasurs/cordis/pkg/password"
	"github.com/soasurs/cordis/pkg/rpcerror"
	"github.com/soasurs/cordis/pkg/snowflake"
	"github.com/soasurs/cordis/services/authenticator/v1/config"
	"github.com/soasurs/cordis/services/authenticator/v1/internal/model"
	"github.com/soasurs/cordis/services/authenticator/v1/internal/store"
	"github.com/soasurs/cordis/services/authenticator/v1/internal/token"
	"github.com/soasurs/cordis/services/authenticator/v1/svc"
)

type sentMail struct {
	to       string
	template string
	token    string
}

type fakeMailerClient struct {
	mailerv1.MailerServiceClient
	sent []sentMail
	err  error
}

func (c *fakeMailerClient) SendEmail(_ context.Context, req *mailerv1.SendEmailRequest, _ ...grpc.CallOption) (*mailerv1.SendEmailResponse, error) {
	c.sent = append(c.sent, sentMail{
		to:       req.GetTo(),
		template: req.GetTemplate(),
		token:    req.GetVariables()[mail.VariableToken],
	})
	if c.err != nil {
		return nil, c.err
	}
	resp := new(mailerv1.SendEmailResponse)
	resp.SetOk(true)
	return resp, nil
}

func (c *fakeMailerClient) onlyMail(t *testing.T) sentMail {
	t.Helper()
	require.Len(t, c.sent, 1)
	return c.sent[0]
}

func newRecoveryTestServer(
	t *testing.T,
	sessionStore store.Store,
	userClient userv1.UserServiceClient,
	mailerClient mailerv1.MailerServiceClient,
) authenticatorv1.AuthenticatorServiceServer {
	t.Helper()
	return newThrottledRecoveryTestServer(t, sessionStore, userClient, mailerClient, nil)
}

func newThrottledRecoveryTestServer(
	t *testing.T,
	sessionStore store.Store,
	userClient userv1.UserServiceClient,
	mailerClient mailerv1.MailerServiceClient,
	limiter svc.RecoveryLimiter,
) authenticatorv1.AuthenticatorServiceServer {
	t.Helper()

	node, err := snowflake.New()
	require.NoError(t, err)
	tokens, err := token.NewManager(token.Config{
		Issuer:        "cordis.test",
		AccessSecret:  "access-secret-0123456789abcdef-0123",
		RefreshSecret: "refresh-secret-0123456789abcdef-012",
		AccessTTL:     time.Minute,
		RefreshTTL:    time.Hour,
	})
	require.NoError(t, err)

	return New(&svc.ServiceContext{
		Cfg: config.Config{
			Sessions: config.SessionConfig{IdleTTL: time.Hour, AbsoluteTTL: 24 * time.Hour, RotationGrace: 30 * time.Second},
			Recovery: config.RecoveryConfig{
				PasswordResetTTL:     30 * time.Minute,
				EmailVerificationTTL: 24 * time.Hour,
			},
		},
		Store:           sessionStore,
		Tokens:          tokens,
		TwoFactor:       newTestTwoFactorCipher(t),
		Snowflake:       node,
		UserClient:      userClient,
		MailerClient:    mailerClient,
		RecoveryLimiter: limiter,
	})
}

func recoveryTestUser(userID int64, email string, verifiedAt int64) *userv1.GetUserResponse {
	user := new(userv1.User)
	user.SetUserId(userID)
	user.SetEmail(email)
	user.SetEmailVerifiedAt(verifiedAt)
	resp := new(userv1.GetUserResponse)
	resp.SetUser(user)
	return resp
}

func TestRequestPasswordResetStoresTokenAndSendsMail(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "old-password")
	mailerClient := new(fakeMailerClient)
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, mailerClient)

	req := new(authenticatorv1.RequestPasswordResetRequest)
	req.SetEmail("user@example.com")
	resp, err := server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())

	delivered := mailerClient.onlyMail(t)
	require.Equal(t, "user@example.com", delivered.to)
	require.Equal(t, mail.TemplatePasswordReset, delivered.template)
	require.NotEmpty(t, delivered.token)

	stored := sessionStore.passwordResets[token.Hash(delivered.token)]
	require.NotNil(t, stored)
	require.Equal(t, int64(1001), stored.UserID)
	require.Greater(t, stored.ExpiresAt, time.Now().UnixMilli())

	// A new request replaces the previous token.
	_, err = server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, sessionStore.passwordResets, 1)
	require.Nil(t, sessionStore.passwordResets[token.Hash(delivered.token)])
}

func TestRequestPasswordResetUnknownEmailReturnsOk(t *testing.T) {
	sessionStore := newFakeSessionStore()
	mailerClient := new(fakeMailerClient)
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserErr: status.Error(codes.NotFound, "user not found"),
	}, mailerClient)

	req := new(authenticatorv1.RequestPasswordResetRequest)
	req.SetEmail("unknown@example.com")
	resp, err := server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Empty(t, mailerClient.sent)
	require.Empty(t, sessionStore.passwordResets)
}

func TestRequestPasswordResetHalfRegisteredAccountReturnsOkWithoutToken(t *testing.T) {
	sessionStore := newFakeSessionStore()
	mailerClient := new(fakeMailerClient)
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, mailerClient)

	req := new(authenticatorv1.RequestPasswordResetRequest)
	req.SetEmail("user@example.com")
	resp, err := server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Empty(t, mailerClient.sent)
	require.Empty(t, sessionStore.passwordResets)
}

func TestRequestPasswordResetValidation(t *testing.T) {
	server := newRecoveryTestServer(t, newFakeSessionStore(), &fakeUserClient{}, new(fakeMailerClient))

	req := new(authenticatorv1.RequestPasswordResetRequest)
	_, err := server.RequestPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	req.SetEmail("not-an-email")
	_, err = server.RequestPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestRequestPasswordResetWithoutMailerStillSucceeds(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "old-password")
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, nil)

	req := new(authenticatorv1.RequestPasswordResetRequest)
	req.SetEmail("user@example.com")
	resp, err := server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Len(t, sessionStore.passwordResets, 1)
}

func TestConfirmPasswordResetSuccess(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "old-password")
	now := time.Now().UnixMilli()
	sessionStore.passwordResets[token.Hash("raw-reset-token")] = &model.PasswordResetToken{
		UserID:    1001,
		TokenHash: token.Hash("raw-reset-token"),
		CreatedAt: now,
		ExpiresAt: now + 60_000,
	}
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{}, new(fakeMailerClient))
	limiter := new(recordingPasswordLimiter)
	server.(*authenticatorServer).svcCtx.PasswordLimiter = limiter

	req := new(authenticatorv1.ConfirmPasswordResetRequest)
	req.SetToken("raw-reset-token")
	req.SetNewPassword("new-password")
	resp, err := server.ConfirmPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())

	// The credential is replaced locally, atomically with the consume.
	require.NotNil(t, sessionStore.credentials[1001])
	match, err := password.Verify(sessionStore.credentials[1001].HashedPassword, "new-password")
	require.NoError(t, err)
	require.True(t, match)
	require.NotZero(t, sessionStore.passwordResets[token.Hash("raw-reset-token")].ConsumedAt)
	// All sessions are revoked: currentSessionID zero matches none.
	require.Equal(t, int64(1001), sessionStore.revokedOtherUserID)
	require.Zero(t, sessionStore.currentSessionID)
	require.Equal(t, []bool{false, true}, sessionStore.passwordResetReads)
	calls, releases := limiter.snapshot()
	require.Equal(t, 1, calls)
	require.Equal(t, 1, releases)

	// The consumed token cannot be replayed.
	_, err = server.ConfirmPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidPasswordResetToken))
	calls, releases = limiter.snapshot()
	require.Equal(t, 1, calls)
	require.Equal(t, 1, releases)
}

func TestConfirmPasswordResetRejectsUnknownAndExpired(t *testing.T) {
	sessionStore := newFakeSessionStore()
	now := time.Now().UnixMilli()
	sessionStore.passwordResets[token.Hash("expired-token")] = &model.PasswordResetToken{
		UserID:    1001,
		TokenHash: token.Hash("expired-token"),
		CreatedAt: now - 120_000,
		ExpiresAt: now - 60_000,
	}
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{}, new(fakeMailerClient))
	limiter := new(recordingPasswordLimiter)
	server.(*authenticatorServer).svcCtx.PasswordLimiter = limiter

	req := new(authenticatorv1.ConfirmPasswordResetRequest)
	req.SetToken("missing-token")
	req.SetNewPassword("new-password")
	_, err := server.ConfirmPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidPasswordResetToken))

	req.SetToken("expired-token")
	_, err = server.ConfirmPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	calls, releases := limiter.snapshot()
	require.Zero(t, calls)
	require.Zero(t, releases)

	req.SetToken("")
	_, err = server.ConfirmPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	req.SetToken("missing-token")
	req.SetNewPassword("")
	_, err = server.ConfirmPasswordReset(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestRequestEmailVerificationStoresTokenAndSendsMail(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "password")
	mailerClient := new(fakeMailerClient)
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, mailerClient)

	req := new(authenticatorv1.RequestEmailVerificationRequest)
	req.SetEmail(" User@Example.COM ")
	resp, err := server.RequestEmailVerification(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())

	delivered := mailerClient.onlyMail(t)
	require.Equal(t, mail.TemplateEmailVerification, delivered.template)
	stored := sessionStore.emailVerifications[token.Hash(delivered.token)]
	require.NotNil(t, stored)
	require.Equal(t, "user@example.com", stored.Email)
}

func TestRequestEmailVerificationAlreadyVerifiedSkipsMail(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "password")
	mailerClient := new(fakeMailerClient)
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 4001),
	}, mailerClient)

	req := new(authenticatorv1.RequestEmailVerificationRequest)
	req.SetEmail("user@example.com")
	resp, err := server.RequestEmailVerification(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Empty(t, mailerClient.sent)
	require.Empty(t, sessionStore.emailVerifications)
}

func TestRequestEmailVerificationUnknownEmailStaysSilent(t *testing.T) {
	sessionStore := newFakeSessionStore()
	mailerClient := new(fakeMailerClient)
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserErr: status.Error(codes.NotFound, "resource not found"),
	}, mailerClient)

	req := new(authenticatorv1.RequestEmailVerificationRequest)
	req.SetEmail("unknown@example.com")
	resp, err := server.RequestEmailVerification(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Empty(t, mailerClient.sent)
	require.Empty(t, sessionStore.emailVerifications)
}

func TestConfirmEmailVerificationSuccess(t *testing.T) {
	sessionStore := newFakeSessionStore()
	now := time.Now().UnixMilli()
	sessionStore.emailVerifications[token.Hash("raw-verify-token")] = &model.EmailVerificationToken{
		UserID:    1001,
		TokenHash: token.Hash("raw-verify-token"),
		Email:     "user@example.com",
		CreatedAt: now,
		ExpiresAt: now + 60_000,
	}
	userClient := &fakeUserClient{}
	server := newRecoveryTestServer(t, sessionStore, userClient, new(fakeMailerClient))

	req := new(authenticatorv1.ConfirmEmailVerificationRequest)
	req.SetToken("raw-verify-token")
	resp, err := server.ConfirmEmailVerification(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())

	require.Equal(t, int64(1001), userClient.markEmailVerifiedRequest.GetUserId())
	require.Equal(t, "user@example.com", userClient.markEmailVerifiedRequest.GetEmail())
	require.NotZero(t, userClient.markEmailVerifiedRequest.GetVerifiedAt())
	require.NotZero(t, sessionStore.emailVerifications[token.Hash("raw-verify-token")].ConsumedAt)

	_, err = server.ConfirmEmailVerification(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidEmailVerificationToken))
}

func TestConfirmEmailVerificationStaleEmail(t *testing.T) {
	sessionStore := newFakeSessionStore()
	now := time.Now().UnixMilli()
	sessionStore.emailVerifications[token.Hash("stale-token")] = &model.EmailVerificationToken{
		UserID:    1001,
		TokenHash: token.Hash("stale-token"),
		Email:     "old@example.com",
		CreatedAt: now,
		ExpiresAt: now + 60_000,
	}
	server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
		markEmailVerifiedErr: status.Error(codes.NotFound, "resource not found"),
	}, new(fakeMailerClient))

	req := new(authenticatorv1.ConfirmEmailVerificationRequest)
	req.SetToken("stale-token")
	_, err := server.ConfirmEmailVerification(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidEmailVerificationToken))
}

type fakeRecoveryLimiter struct {
	allow bool
	err   error
	keys  []string
}

func (l *fakeRecoveryLimiter) Allow(_ context.Context, key string) (bool, error) {
	l.keys = append(l.keys, key)
	if l.err != nil {
		return false, l.err
	}
	return l.allow, nil
}

func TestRequestPasswordResetThrottledStaysSilent(t *testing.T) {
	sessionStore := newFakeSessionStore()
	mailerClient := new(fakeMailerClient)
	limiter := &fakeRecoveryLimiter{allow: false}
	server := newThrottledRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, mailerClient, limiter)

	req := new(authenticatorv1.RequestPasswordResetRequest)
	req.SetEmail("User@Example.com")
	resp, err := server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Empty(t, sessionStore.passwordResets)
	require.Empty(t, mailerClient.sent)

	// The throttle key is derived from the lowercased email hash.
	require.Len(t, limiter.keys, 1)
	require.Equal(t, "pwreset:"+token.Hash("user@example.com"), limiter.keys[0])
}

func TestRequestEmailVerificationThrottledStaysSilent(t *testing.T) {
	sessionStore := newFakeSessionStore()
	mailerClient := new(fakeMailerClient)
	limiter := &fakeRecoveryLimiter{allow: false}
	server := newThrottledRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, mailerClient, limiter)

	req := new(authenticatorv1.RequestEmailVerificationRequest)
	req.SetEmail("User@Example.com")
	resp, err := server.RequestEmailVerification(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Empty(t, sessionStore.emailVerifications)
	require.Empty(t, mailerClient.sent)
	require.Equal(t, []string{"emailverify:" + token.Hash("user@example.com")}, limiter.keys)
}

func TestRecoveryLimiterFailsOpen(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "old-password")
	mailerClient := new(fakeMailerClient)
	limiter := &fakeRecoveryLimiter{err: errors.New("redis down")}
	server := newThrottledRecoveryTestServer(t, sessionStore, &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "user@example.com", 0),
	}, mailerClient, limiter)

	req := new(authenticatorv1.RequestPasswordResetRequest)
	req.SetEmail("user@example.com")
	resp, err := server.RequestPasswordReset(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Len(t, sessionStore.passwordResets, 1)
	require.Len(t, mailerClient.sent, 1)
}

func TestRequestEmailChangeSuccess(t *testing.T) {
	sessionStore := newFakeSessionStore()
	seedCredential(t, sessionStore, 1001, "current-password")
	mailerClient := new(fakeMailerClient)
	userClient := &fakeUserClient{
		getUserResponse: recoveryTestUser(1001, "old@example.com", 100),
	}
	server := newRecoveryTestServer(t, sessionStore, userClient, mailerClient)

	req := new(authenticatorv1.RequestEmailChangeRequest)
	req.SetUserId(1001)
	req.SetCurrentSessionId(42)
	req.SetCurrentPassword("current-password")
	req.SetNewEmail("  New@Example.COM ")

	resp, err := server.RequestEmailChange(t.Context(), req)
	require.NoError(t, err)
	require.True(t, resp.GetOk())
	require.Equal(t, "new@example.com", userClient.checkEmailAvailabilityRequest.GetEmail())

	delivered := mailerClient.onlyMail(t)
	require.Equal(t, "new@example.com", delivered.to)
	require.Equal(t, mail.TemplateEmailChange, delivered.template)
	stored := sessionStore.emailChanges[token.Hash(delivered.token)]
	require.NotNil(t, stored)
	require.Equal(t, int64(1001), stored.UserID)
	require.Equal(t, "old@example.com", stored.CurrentEmail)
	require.Equal(t, "new@example.com", stored.NewEmail)
}

func TestRequestEmailChangeRejections(t *testing.T) {
	t.Run("wrong password", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		seedCredential(t, sessionStore, 1001, "right-password")
		mailerClient := new(fakeMailerClient)
		server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
			getUserResponse: recoveryTestUser(1001, "old@example.com", 100),
		}, mailerClient)

		req := new(authenticatorv1.RequestEmailChangeRequest)
		req.SetUserId(1001)
		req.SetCurrentPassword("wrong-password")
		req.SetNewEmail("new@example.com")

		_, err := server.RequestEmailChange(t.Context(), req)
		require.Equal(t, codes.Unauthenticated, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidCredentials))
		require.Empty(t, sessionStore.emailChanges)
		require.Empty(t, mailerClient.sent)
	})

	t.Run("same email", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		seedCredential(t, sessionStore, 1001, "right-password")
		server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
			getUserResponse: recoveryTestUser(1001, "old@example.com", 100),
		}, new(fakeMailerClient))

		req := new(authenticatorv1.RequestEmailChangeRequest)
		req.SetUserId(1001)
		req.SetCurrentPassword("right-password")
		req.SetNewEmail("OLD@example.com")

		_, err := server.RequestEmailChange(t.Context(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("email already exists", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		seedCredential(t, sessionStore, 1001, "right-password")
		avail := new(userv1.CheckEmailAvailabilityResponse)
		avail.SetAvailable(false)
		server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
			getUserResponse:                recoveryTestUser(1001, "old@example.com", 100),
			checkEmailAvailabilityResponse: avail,
		}, new(fakeMailerClient))

		req := new(authenticatorv1.RequestEmailChangeRequest)
		req.SetUserId(1001)
		req.SetCurrentPassword("right-password")
		req.SetNewEmail("taken@example.com")

		_, err := server.RequestEmailChange(t.Context(), req)
		require.Equal(t, codes.AlreadyExists, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.UserDomain, rpcerror.UserEmailAlreadyExists))
	})

	t.Run("rate limited", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		seedCredential(t, sessionStore, 1001, "right-password")
		limiter := &fakeRecoveryLimiter{allow: false}
		server := newThrottledRecoveryTestServer(t, sessionStore, &fakeUserClient{
			getUserResponse: recoveryTestUser(1001, "old@example.com", 100),
		}, new(fakeMailerClient), limiter)

		req := new(authenticatorv1.RequestEmailChangeRequest)
		req.SetUserId(1001)
		req.SetCurrentPassword("right-password")
		req.SetNewEmail("new@example.com")

		_, err := server.RequestEmailChange(t.Context(), req)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorEmailChangeRateLimited))
		require.Equal(t, []string{"emailchange:1001"}, limiter.keys)
	})
}

func TestConfirmEmailChangeSuccessAndErrors(t *testing.T) {
	t.Run("success and replay rejected", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		now := time.Now().UnixMilli()
		sessionStore.emailChanges[token.Hash("raw-change-token")] = &model.EmailChangeToken{
			UserID:       1001,
			TokenHash:    token.Hash("raw-change-token"),
			CurrentEmail: "old@example.com",
			NewEmail:     "new@example.com",
			CreatedAt:    now,
			ExpiresAt:    now + 60_000,
		}
		userClient := &fakeUserClient{}
		server := newRecoveryTestServer(t, sessionStore, userClient, new(fakeMailerClient))

		req := new(authenticatorv1.ConfirmEmailChangeRequest)
		req.SetToken("raw-change-token")
		resp, err := server.ConfirmEmailChange(t.Context(), req)
		require.NoError(t, err)
		require.True(t, resp.GetOk())
		require.Equal(t, int64(1001), userClient.updateEmailRequest.GetUserId())
		require.Equal(t, "new@example.com", userClient.updateEmailRequest.GetEmail())
		require.Equal(t, "old@example.com", userClient.updateEmailRequest.GetExpectedCurrentEmail())
		require.Positive(t, userClient.updateEmailRequest.GetVerifiedAt())
		require.NotZero(t, sessionStore.emailChanges[token.Hash("raw-change-token")].ConsumedAt)

		_, err = server.ConfirmEmailChange(t.Context(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidEmailChangeToken))
	})

	t.Run("expired token rejected", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		now := time.Now().UnixMilli()
		sessionStore.emailChanges[token.Hash("expired-change")] = &model.EmailChangeToken{
			UserID:       1001,
			TokenHash:    token.Hash("expired-change"),
			CurrentEmail: "old@example.com",
			NewEmail:     "new@example.com",
			CreatedAt:    now - 120_000,
			ExpiresAt:    now - 60_000,
		}
		server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{}, new(fakeMailerClient))

		req := new(authenticatorv1.ConfirmEmailChangeRequest)
		req.SetToken("expired-change")
		_, err := server.ConfirmEmailChange(t.Context(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidEmailChangeToken))
	})

	t.Run("stale current email rejected as invalid token", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		now := time.Now().UnixMilli()
		sessionStore.emailChanges[token.Hash("stale-change")] = &model.EmailChangeToken{
			UserID:       1001,
			TokenHash:    token.Hash("stale-change"),
			CurrentEmail: "old@example.com",
			NewEmail:     "new@example.com",
			CreatedAt:    now,
			ExpiresAt:    now + 60_000,
		}
		server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
			updateEmailErr: rpcerror.New(codes.FailedPrecondition, rpcerror.UserDomain, rpcerror.UserEmailMismatch, "current email does not match"),
		}, new(fakeMailerClient))

		req := new(authenticatorv1.ConfirmEmailChangeRequest)
		req.SetToken("stale-change")
		_, err := server.ConfirmEmailChange(t.Context(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.AuthenticatorDomain, rpcerror.AuthenticatorInvalidEmailChangeToken))
	})

	t.Run("duplicate email race propagates already exists", func(t *testing.T) {
		sessionStore := newFakeSessionStore()
		now := time.Now().UnixMilli()
		sessionStore.emailChanges[token.Hash("dup-change")] = &model.EmailChangeToken{
			UserID:       1001,
			TokenHash:    token.Hash("dup-change"),
			CurrentEmail: "old@example.com",
			NewEmail:     "taken@example.com",
			CreatedAt:    now,
			ExpiresAt:    now + 60_000,
		}
		server := newRecoveryTestServer(t, sessionStore, &fakeUserClient{
			updateEmailErr: rpcerror.New(codes.AlreadyExists, rpcerror.UserDomain, rpcerror.UserEmailAlreadyExists, "email already exists"),
		}, new(fakeMailerClient))

		req := new(authenticatorv1.ConfirmEmailChangeRequest)
		req.SetToken("dup-change")
		_, err := server.ConfirmEmailChange(t.Context(), req)
		require.Equal(t, codes.AlreadyExists, status.Code(err))
		require.True(t, rpcerror.Is(err, rpcerror.UserDomain, rpcerror.UserEmailAlreadyExists))
	})
}
