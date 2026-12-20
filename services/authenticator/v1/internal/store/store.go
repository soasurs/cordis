package store

import (
	"context"
	"database/sql"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soasurs/cordis/services/authenticator/v1/internal/model"
)

type Store interface {
	Transact(ctx context.Context, fn func(Store) error) error
	CreateSession(ctx context.Context, params CreateSessionParams) (*model.Session, error)
	GetSession(ctx context.Context, sessionID int64) (*model.Session, error)
	ListSessions(ctx context.Context, userID int64) ([]*model.Session, error)
	RotateRefreshToken(ctx context.Context, params RotateRefreshTokenParams) error
	RevokeSession(ctx context.Context, sessionID int64) error
	RevokeUserSession(ctx context.Context, userID, sessionID int64) error
	RevokeOtherSessions(ctx context.Context, userID, currentSessionID int64) (int64, error)
	GetTOTPFactor(ctx context.Context, userID int64, forUpdate bool) (*model.TOTPFactor, error)
	CreateTOTPEnrollment(ctx context.Context, enrollment *model.TOTPEnrollment) error
	GetTOTPEnrollment(ctx context.Context, userID int64, tokenHash string, forUpdate bool) (*model.TOTPEnrollment, error)
	DeleteTOTPEnrollment(ctx context.Context, userID int64, tokenHash string) error
	UpsertTOTPFactor(ctx context.Context, factor *model.TOTPFactor) error
	DeleteTOTPFactor(ctx context.Context, userID int64) error
	UpdateTOTPLastUsedCounter(ctx context.Context, userID, counter int64) error
	CreateTwoFactorLoginChallenge(ctx context.Context, challenge *model.TwoFactorLoginChallenge) error
	GetTwoFactorLoginChallenge(ctx context.Context, tokenHash string, forUpdate bool) (*model.TwoFactorLoginChallenge, error)
	IncrementTwoFactorLoginChallengeAttempts(ctx context.Context, tokenHash string) error
	ConsumeTwoFactorLoginChallenge(ctx context.Context, tokenHash string) error
	// ReplaceRecoveryCodes must be called within a Store transaction.
	ReplaceRecoveryCodes(ctx context.Context, userID int64, codeHashes []string) error
	CountUnusedRecoveryCodes(ctx context.Context, userID int64) (int64, error)
	ConsumeRecoveryCode(ctx context.Context, userID int64, codeHash string) error
	UpsertPasswordResetToken(ctx context.Context, token *model.PasswordResetToken) error
	GetPasswordResetToken(ctx context.Context, tokenHash string, forUpdate bool) (*model.PasswordResetToken, error)
	ConsumePasswordResetToken(ctx context.Context, tokenHash string, consumedAt int64) error
	UpsertEmailVerificationToken(ctx context.Context, token *model.EmailVerificationToken) error
	GetEmailVerificationToken(ctx context.Context, tokenHash string, forUpdate bool) (*model.EmailVerificationToken, error)
	ConsumeEmailVerificationToken(ctx context.Context, tokenHash string, consumedAt int64) error
	UpsertEmailChangeToken(ctx context.Context, token *model.EmailChangeToken) error
	GetEmailChangeTokenForUpdate(ctx context.Context, tokenHash string) (*model.EmailChangeToken, error)
	ConsumeEmailChangeToken(ctx context.Context, userID, consumedAt int64) error
	CreateRegistrationInvite(ctx context.Context, invite *model.RegistrationInvite) error
	ReserveRegistrationInvite(ctx context.Context, codeHash, email string, now, reservedUntil int64) (*model.RegistrationInvite, error)
	RedeemRegistrationInvite(ctx context.Context, inviteID int64, email string, userID, redeemedAt int64) error
	ReleaseRegistrationInvite(ctx context.Context, inviteID int64, email string) error
	ListRegistrationInvites(ctx context.Context, beforeID int64, limit int) ([]*model.RegistrationInvite, error)
	RevokeRegistrationInvite(ctx context.Context, inviteID, revokedAt int64) error
	CreateUserCredential(ctx context.Context, credential *model.UserCredential) error
	GetUserCredential(ctx context.Context, userID int64, forUpdate bool) (*model.UserCredential, error)
	UpdateUserCredential(ctx context.Context, userID int64, hashedPassword string, updatedAt int64) error
}

type CreateSessionParams struct {
	SessionID             int64
	UserID                int64
	RefreshTokenHash      string
	RefreshTokenID        string
	RefreshTokenIssuedAt  int64
	RefreshTokenExpiresAt int64
	UserAgent             string
	IP                    string
	ExpiresAt             int64
	AbsoluteExpiresAt     int64
}

type RotateRefreshTokenParams struct {
	SessionID                      int64
	OldRefreshTokenHash            string
	NewRefreshTokenHash            string
	NewRefreshTokenID              string
	NewRefreshTokenIssuedAt        int64
	NewRefreshTokenExpiresAt       int64
	ExpiresAt                      int64
	PreviousRefreshTokenValidUntil int64
}

type SQLStore struct {
	db *pgxpool.Pool
	q  queryer
}

// queryer is the pgx-native query surface used by SQLStore. The top-level
// store uses the pool; transactions replace it with the pgx transaction.
type queryer interface {
	Exec(ctx context.Context, query string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, query string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, query string, args ...any) pgx.Row
}

func New(db *pgxpool.Pool) Store {
	return &SQLStore{
		db: db,
		q:  db,
	}
}

func (s *SQLStore) Transact(ctx context.Context, fn func(Store) error) (err error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(ctx)
			panic(p)
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			return
		}
		err = tx.Commit(ctx)
	}()

	return fn(&SQLStore{db: s.db, q: tx})
}

func checkRowsAffected(tag pgconn.CommandTag) error {
	if tag.RowsAffected() == 0 {
		return sql.ErrNoRows
	}
	return nil
}
