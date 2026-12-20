package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"math/big"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

const (
	maxInviteMaxUses      = 10000
	inviteCodeLength      = 10
	inviteCodeAlphabet    = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	maxInviteCodeAttempts = 3
)

func (s *guildServer) CreateGuildInvite(ctx context.Context, req *guildv1.CreateGuildInviteRequest) (*guildv1.CreateGuildInviteResponse, error) {
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	if req.GetMaxUses() < 0 || req.GetMaxUses() > maxInviteMaxUses {
		return nil, invalidRequest("max uses is out of range")
	}
	if req.GetExpiresInMs() < 0 {
		return nil, invalidRequest("expires in must not be negative")
	}
	if err := validateIdempotencyKey(req.HasIdempotencyKey(), req.GetIdempotencyKey(), s.svcCtx.Cfg.Idempotency.KeyLength()); err != nil {
		return nil, err
	}
	createdAt := time.Now().UnixMilli()
	var expiresAt int64
	if req.GetExpiresInMs() > 0 {
		expiresAt = createdAt + req.GetExpiresInMs()
	}
	var requestHash []byte
	if req.HasIdempotencyKey() {
		hash, err := createGuildInviteRequestHash(req.GetGuildId(), req.GetMaxUses(), req.GetExpiresInMs())
		if err != nil {
			return nil, err
		}
		requestHash = hash
	}

	var created *model.GuildInvite
	for attempt := 1; ; attempt++ {
		code, err := newInviteCode()
		if err != nil {
			return nil, err
		}
		err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
			authority, err := loadMemberAuthority(ctx, txStore, req.GetGuildId(), req.GetActorUserId())
			if err != nil {
				return err
			}
			if !authority.has(PermissionCreateInvite) {
				return permissionDenied()
			}
			inviteID := s.svcCtx.Snowflake.Generate().Int64()
			if req.HasIdempotencyKey() {
				claim, err := txStore.ClaimGuildIdempotency(ctx, store.ClaimGuildIdempotencyParams{
					ActorUserID:    req.GetActorUserId(),
					Operation:      createGuildInviteOperation,
					IdempotencyKey: req.GetIdempotencyKey(),
					RequestHash:    requestHash,
					ResourceID:     inviteID,
					CreatedAt:      createdAt,
					ExpiresAt:      createdAt + s.svcCtx.Cfg.Idempotency.CreateGuildInviteTTL().Milliseconds(),
				})
				if err != nil {
					return err
				}
				if !bytes.Equal(claim.RequestHash, requestHash) {
					return idempotencyKeyReused()
				}
				if !claim.Claimed {
					invite, err := txStore.GetGuildInviteByID(ctx, claim.ResourceID)
					if err != nil {
						return err
					}
					created = invite
					return nil
				}
			}
			if err := txStore.CheckResourceQuota(ctx, store.ResourceQuota{
				Kind: store.QuotaActiveInvites, ScopeID: req.GetGuildId(), Limit: s.svcCtx.Cfg.Limits.ActiveInvites(), Now: createdAt,
			}); err != nil {
				return err
			}
			created, err = txStore.CreateGuildInvite(ctx, &model.GuildInvite{
				ID:            inviteID,
				Code:          code,
				GuildID:       req.GetGuildId(),
				CreatorUserID: req.GetActorUserId(),
				MaxUses:       req.GetMaxUses(),
				ExpiresAt:     expiresAt,
				CreatedAt:     createdAt,
			})
			if err != nil {
				return err
			}
			return recordAuditLog(
				ctx, txStore, req.GetGuildId(), req.GetActorUserId(),
				guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_INVITE_CREATE,
				"invite", created.ID, "",
				map[string]any{"code": created.Code, "max_uses": created.MaxUses, "expires_at": created.ExpiresAt},
				createdAt, s.svcCtx.Snowflake.Generate().Int64(),
			)
		})
		if err == nil {
			break
		}
		// Retry only on the astronomically unlikely random code collision.
		if !isUniqueViolation(err) || attempt >= maxInviteCodeAttempts {
			return nil, mapStoreError(err)
		}
	}

	resp := new(guildv1.CreateGuildInviteResponse)
	resp.SetInvite(guildInviteToProto(created))
	return resp, nil
}

func (s *guildServer) GetGuildInvite(ctx context.Context, req *guildv1.GetGuildInviteRequest) (*guildv1.GetGuildInviteResponse, error) {
	code, err := normalizeInviteCode(req.GetCode())
	if err != nil {
		return nil, err
	}
	invite, err := s.svcCtx.Store.GetGuildInvite(ctx, code)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, inviteNotFound()
	}
	if err != nil {
		return nil, err
	}
	if !inviteUsable(invite, time.Now().UnixMilli()) {
		return nil, inviteNotFound()
	}
	guild, err := s.svcCtx.Store.GetGuild(ctx, invite.GuildID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, inviteNotFound()
	}
	if err != nil {
		return nil, err
	}
	memberCount, err := s.svcCtx.Store.CountGuildMembers(ctx, invite.GuildID)
	if err != nil {
		return nil, err
	}

	preview := new(guildv1.GuildInvitePreview)
	preview.SetCode(invite.Code)
	preview.SetGuildId(guild.ID)
	preview.SetGuildName(guild.Name)
	preview.SetGuildDescription(guild.Description)
	preview.SetGuildIconAssetId(guild.IconAssetID)
	preview.SetMemberCount(memberCount)
	preview.SetExpiresAt(invite.ExpiresAt)
	resp := new(guildv1.GetGuildInviteResponse)
	resp.SetPreview(preview)
	return resp, nil
}

func (s *guildServer) ListGuildInvites(ctx context.Context, req *guildv1.ListGuildInvitesRequest) (*guildv1.ListGuildInvitesResponse, error) {
	if err := validateMemberActorRequest(req.GetGuildId(), req.GetActorUserId()); err != nil {
		return nil, err
	}
	token, err := readCursor(req.HasCursor(), req.GetCursor())
	if err != nil {
		return nil, err
	}
	beforeID, _, err := decodeGuildIDCursor(s.svcCtx.Cursors, cursor.KindGuildInvites, token, req.GetGuildId())
	if err != nil {
		return nil, err
	}
	limit, err := normalizeLimit(req.GetLimit())
	if err != nil {
		return nil, err
	}
	authority, err := loadMemberAuthority(ctx, s.svcCtx.Store, req.GetGuildId(), req.GetActorUserId())
	if err != nil {
		return nil, mapStoreError(err)
	}
	if !authority.has(PermissionManageGuild) {
		return nil, permissionDenied()
	}
	invites, err := s.svcCtx.Store.ListGuildInvites(ctx, store.ListGuildInvitesParams{
		GuildID:  req.GetGuildId(),
		BeforeID: beforeID,
		Limit:    limit + 1,
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	page, hasMore := cursor.Trim(invites, limit)
	resp := new(guildv1.ListGuildInvitesResponse)
	resp.SetInvites(guildInvitesToProto(page))
	if err := setNextGuildIDCursor(s.svcCtx.Cursors, cursor.KindGuildInvites, resp.SetNextCursor, hasMore, page, req.GetGuildId(), func(inv *model.GuildInvite) int64 { return inv.ID }); err != nil {
		return nil, err
	}
	return resp, nil
}

func (s *guildServer) DeleteGuildInvite(ctx context.Context, req *guildv1.DeleteGuildInviteRequest) (*guildv1.DeleteGuildInviteResponse, error) {
	code, err := normalizeInviteCode(req.GetCode())
	if err != nil {
		return nil, err
	}
	if req.GetActorUserId() <= 0 {
		return nil, invalidRequest("actor user id is required")
	}
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		invite, err := txStore.GetGuildInvite(ctx, code)
		if errors.Is(err, sql.ErrNoRows) {
			return inviteNotFound()
		}
		if err != nil {
			return err
		}
		authority, err := loadMemberAuthority(ctx, txStore, invite.GuildID, req.GetActorUserId())
		if err != nil {
			return err
		}
		if invite.CreatorUserID != req.GetActorUserId() && !authority.has(PermissionManageGuild) {
			return permissionDenied()
		}
		if err := txStore.DeleteGuildInvite(ctx, code); err != nil {
			return err
		}
		return recordAuditLog(
			ctx, txStore, invite.GuildID, req.GetActorUserId(),
			guildv1.GuildAuditLogActionType_GUILD_AUDIT_LOG_ACTION_TYPE_INVITE_DELETE,
			"invite", invite.ID, "",
			map[string]any{"code": invite.Code},
			time.Now().UnixMilli(), s.svcCtx.Snowflake.Generate().Int64(),
		)
	})
	if err != nil {
		return nil, mapStoreError(err)
	}
	resp := new(guildv1.DeleteGuildInviteResponse)
	resp.SetOk(true)
	return resp, nil
}

func (s *guildServer) JoinGuildByInvite(ctx context.Context, req *guildv1.JoinGuildByInviteRequest) (*guildv1.JoinGuildByInviteResponse, error) {
	code, err := normalizeInviteCode(req.GetCode())
	if err != nil {
		return nil, err
	}
	if req.GetUserId() <= 0 {
		return nil, invalidRequest("user id is required")
	}
	profiles, err := s.getEventUserProfiles(ctx, req.GetUserId())
	if err != nil {
		return nil, err
	}

	joinedAt := time.Now().UnixMilli()
	var guild *model.Guild
	var member *model.GuildMember
	err = s.svcCtx.Store.Transact(ctx, func(txStore store.Store) error {
		preview, err := txStore.GetGuildInvite(ctx, code)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && !inviteUsable(preview, joinedAt)) {
			return inviteNotFound()
		}
		if err != nil {
			return err
		}
		if _, err := txStore.GetGuildMember(ctx, preview.GuildID, req.GetUserId()); err == nil {
			return store.ErrMemberAlreadyExists
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err := txStore.CheckResourceQuota(ctx, store.ResourceQuota{
			Kind: store.QuotaJoinedGuilds, ScopeID: req.GetUserId(), Limit: s.svcCtx.Cfg.Limits.JoinedGuilds(), TargetID: preview.GuildID,
		}); err != nil {
			return err
		}
		// Consumption and membership creation remain in one transaction, so a
		// failed membership write cannot burn an invite use.
		invite, err := txStore.ConsumeGuildInvite(ctx, code, joinedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return inviteNotFound()
		}
		if err != nil {
			return err
		}
		guild, err = txStore.GetGuild(ctx, invite.GuildID)
		if errors.Is(err, sql.ErrNoRows) {
			return inviteNotFound()
		}
		if err != nil {
			return err
		}
		if _, err := txStore.GetGuildBan(ctx, invite.GuildID, req.GetUserId()); err == nil {
			return store.ErrUserBanned
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		member, err = txStore.CreateGuildMember(ctx, invite.GuildID, req.GetUserId(), joinedAt)
		if err != nil {
			return err
		}
		if err := txStore.UpsertGuildMemberProfile(ctx, guildMemberProfileFromProto(invite.GuildID, member.Nickname, profiles[req.GetUserId()])); err != nil {
			return err
		}
		event, err := newGuildMemberJoinedEvent(member, profiles[member.UserID], s.svcCtx.Snowflake.Generate().Int64())
		if err != nil {
			return err
		}
		return s.enqueueEvents(ctx, txStore, []guildEvent{event})
	})
	if err != nil {
		return nil, mapStoreError(err)
	}

	resp := new(guildv1.JoinGuildByInviteResponse)
	resp.SetGuild(guildToProto(guild))
	resp.SetMember(guildMemberToProto(member))
	return resp, nil
}

func normalizeInviteCode(code string) (string, error) {
	code = strings.TrimSpace(code)
	if code == "" {
		return "", invalidRequest("invite code is required")
	}
	return code, nil
}

func inviteUsable(invite *model.GuildInvite, now int64) bool {
	if invite.ExpiresAt != 0 && invite.ExpiresAt <= now {
		return false
	}
	if invite.MaxUses != 0 && invite.Uses >= invite.MaxUses {
		return false
	}
	return true
}

func newInviteCode() (string, error) {
	code := make([]byte, inviteCodeLength)
	alphabetSize := big.NewInt(int64(len(inviteCodeAlphabet)))
	for i := range code {
		index, err := rand.Int(rand.Reader, alphabetSize)
		if err != nil {
			return "", err
		}
		code[i] = inviteCodeAlphabet[index.Int64()]
	}
	return string(code), nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func guildInviteToProto(invite *model.GuildInvite) *guildv1.GuildInvite {
	if invite == nil {
		return nil
	}
	value := new(guildv1.GuildInvite)
	value.SetId(invite.ID)
	value.SetCode(invite.Code)
	value.SetGuildId(invite.GuildID)
	value.SetCreatorUserId(invite.CreatorUserID)
	value.SetMaxUses(invite.MaxUses)
	value.SetUses(invite.Uses)
	value.SetExpiresAt(invite.ExpiresAt)
	value.SetCreatedAt(invite.CreatedAt)
	return value
}

func guildInvitesToProto(invites []*model.GuildInvite) []*guildv1.GuildInvite {
	values := make([]*guildv1.GuildInvite, 0, len(invites))
	for _, invite := range invites {
		values = append(values, guildInviteToProto(invite))
	}
	return values
}
