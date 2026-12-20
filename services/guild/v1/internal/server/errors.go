package server

import (
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/soasurs/cordis/pkg/rpcerror"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

func invalidRequest(message string) error {
	return rpcerror.New(codes.InvalidArgument, rpcerror.GuildDomain, rpcerror.GuildInvalidRequest, message)
}

func notFound() error {
	return rpcerror.New(codes.NotFound, rpcerror.GuildDomain, rpcerror.GuildNotFound, "guild not found")
}

func permissionDenied() error {
	return rpcerror.New(codes.PermissionDenied, rpcerror.GuildDomain, rpcerror.GuildPermissionDenied, "permission denied")
}

func memberAlreadyExists() error {
	return rpcerror.New(codes.AlreadyExists, rpcerror.GuildDomain, rpcerror.GuildMemberAlreadyExists, "guild member already exists")
}

func inviteNotFound() error {
	return rpcerror.New(codes.NotFound, rpcerror.GuildDomain, rpcerror.GuildInviteNotFound, "guild invite not found")
}

func userBanned() error {
	return rpcerror.New(codes.PermissionDenied, rpcerror.GuildDomain, rpcerror.GuildPermissionDenied, "user is banned from the guild")
}

func resourceLimitExceeded() error {
	return rpcerror.New(codes.ResourceExhausted, rpcerror.GuildDomain, rpcerror.GuildResourceLimitExceeded, "resource limit exceeded")
}

func channelLayoutConflict() error {
	return rpcerror.New(
		codes.Aborted,
		rpcerror.GuildDomain,
		rpcerror.GuildChannelLayoutConflict,
		"guild channel layout changed",
	)
}

func idempotencyKeyReused() error {
	return rpcerror.New(
		codes.InvalidArgument,
		rpcerror.GuildDomain,
		rpcerror.GuildIdempotencyKeyReused,
		"idempotency key was already used with different request parameters",
	)
}

func voiceUnavailable() error {
	return rpcerror.New(
		codes.Unavailable,
		rpcerror.GuildDomain,
		rpcerror.GuildVoiceUnavailable,
		"voice service is not configured",
	)
}

func mapStoreError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return notFound()
	}
	if errors.Is(err, store.ErrIdempotencyContention) {
		return status.Error(codes.Unavailable, "idempotency claim contention, retry request")
	}
	if errors.Is(err, store.ErrMemberAlreadyExists) {
		return memberAlreadyExists()
	}
	if errors.Is(err, store.ErrUserBanned) {
		return userBanned()
	}
	if errors.Is(err, store.ErrResourceLimitExceeded) {
		return resourceLimitExceeded()
	}
	if errors.Is(err, store.ErrGuildChannelLayoutRevisionConflict) {
		return channelLayoutConflict()
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23514" {
		return invalidRequest("invalid guild state")
	}
	return err
}
