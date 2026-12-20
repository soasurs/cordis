package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soasurs/cordis/pkg/outbox"
	"github.com/soasurs/cordis/services/guild/v1/internal/model"
)

var (
	ErrMemberAlreadyExists                = errors.New("member already exists")
	ErrUserBanned                         = errors.New("user is banned")
	ErrGuildChannelLayoutRevisionConflict = errors.New("guild channel layout revision conflict")
	// ErrResourceLimitExceeded indicates that a persistent resource quota is full.
	ErrResourceLimitExceeded = errors.New("resource limit exceeded")
)

// QuotaKind identifies one independently serialized resource quota.
type QuotaKind string

const (
	// QuotaOwnedGuilds limits active guild ownership by user.
	QuotaOwnedGuilds QuotaKind = "owned_guilds"
	// QuotaJoinedGuilds limits active guild memberships by user.
	QuotaJoinedGuilds QuotaKind = "joined_guilds"
	// QuotaGuildRoles limits active roles by guild, including the default role.
	QuotaGuildRoles QuotaKind = "guild_roles"
	// QuotaGuildChannels limits active channels by guild.
	QuotaGuildChannels QuotaKind = "guild_channels"
	// QuotaActiveInvites limits usable invites by guild.
	QuotaActiveInvites QuotaKind = "active_invites"
	// QuotaChannelOverwrites limits permission overwrites by channel.
	QuotaChannelOverwrites QuotaKind = "channel_overwrites"
)

// ResourceQuota describes a quota check performed inside a store transaction.
type ResourceQuota struct {
	Kind    QuotaKind
	ScopeID int64
	Limit   int
	Now     int64
	// AppliesTo/AppliesToID identify an overwrite being upserted.
	AppliesTo   int32
	AppliesToID int64
	// TargetID is the guild being joined (QuotaJoinedGuilds).
	TargetID int64
}

type UpdateGuildParams struct {
	GuildID     int64
	Name        *string
	Description *string
}

type ListUserGuildsParams struct {
	UserID int64
	Before int64
	Limit  int
}

type ListGuildMembersParams struct {
	GuildID        int64
	BeforeJoinedAt int64
	BeforeUserID   int64
	Limit          int
}

type SearchGuildMentionUsersParams struct {
	GuildID        int64
	Query          string
	After          bool
	AfterMatchRank int32
	AfterUsername  string
	AfterUserID    int64
	Limit          int
}

type ListGuildMemberProfileKeysParams struct {
	AfterGuildID int64
	AfterUserID  int64
	Limit        int
}

type ListGuildRoleMembersParams struct {
	GuildID        int64
	RoleID         int64
	BeforeJoinedAt int64
	BeforeUserID   int64
	Limit          int
}

type ListGuildBansParams struct {
	GuildID         int64
	BeforeCreatedAt int64
	BeforeUserID    int64
	Limit           int
}

type ListGuildInvitesParams struct {
	GuildID  int64
	BeforeID int64
	Limit    int
}

type UpdateGuildRoleParams struct {
	GuildID     int64
	RoleID      int64
	Name        *string
	Permissions *uint64
	Color       *uint32
	Hoist       *bool
	Mentionable *bool
	UpdatedAt   int64
}

type UpdateGuildChannelParams struct {
	ChannelID        int64
	Name             *string
	Topic            *string
	ParentID         *int64
	RateLimitPerUser *int32
	NSFW             *bool
	UpdatedAt        int64
}

type UpdateGuildMemberParams struct {
	GuildID                    int64
	UserID                     int64
	Nickname                   *string
	CommunicationDisabledUntil *int64
	UpdatedAt                  int64
}

type ListGuildAuditLogsParams struct {
	GuildID     int64
	ActionType  int32
	ActorUserID int64
	TargetID    int64
	BeforeID    int64
	Limit       int
}

type UpdateGuildVoiceStateParams struct {
	GuildID    int64
	UserID     int64
	SelfMute   *bool
	SelfDeaf   *bool
	SelfVideo  *bool
	SelfStream *bool
	ServerMute *bool
	ServerDeaf *bool
	UpdatedAt  int64
}

type CreateGuildRoleParams struct {
	RoleID      int64
	GuildID     int64
	Name        string
	Permissions uint64
	Position    int32
	Color       uint32
	Hoist       bool
	Mentionable bool
	CreatedAt   int64
}

type CreateGuildChannelParams struct {
	ChannelID        int64
	GuildID          int64
	Name             string
	ChannelType      int32
	Position         int32
	Topic            string
	ParentID         int64
	RateLimitPerUser int32
	NSFW             bool
	CreatedAt        int64
}

// GuildChannelPositionUpdate contains one resolved atomic placement update.
type GuildChannelPositionUpdate struct {
	ChannelID int64
	Position  int32
	ParentID  int64
}

// ClaimGuildIdempotencyParams describes one idempotency key reservation for a
// resource creation request.
type ClaimGuildIdempotencyParams struct {
	ActorUserID    int64
	Operation      string
	IdempotencyKey string
	RequestHash    []byte
	// ResourceID is the ID of the resource created by the request that claimed
	// the key.
	ResourceID int64
	CreatedAt  int64
	ExpiresAt  int64
}

// GuildIdempotencyClaim is the outcome of reserving an idempotency key.
// Claimed is true when the caller created the reservation and may proceed
// with the resource creation.
type GuildIdempotencyClaim struct {
	ResourceID  int64
	RequestHash []byte
	Claimed     bool
}

type Store interface {
	Transact(ctx context.Context, fn func(txStore Store) error) error
	ClaimGuildIdempotency(ctx context.Context, params ClaimGuildIdempotencyParams) (*GuildIdempotencyClaim, error)
	LockGuildChannelMutations(ctx context.Context, guildID int64) error
	CheckResourceQuota(ctx context.Context, quota ResourceQuota) error
	CreateGuild(ctx context.Context, guildID, ownerID int64, name string, createdAt int64) (*model.Guild, error)
	CreateGuildMember(ctx context.Context, guildID, userID, joinedAt int64) (*model.GuildMember, error)
	CreateDefaultRole(ctx context.Context, guildID, createdAt int64) error
	GetGuildForMember(ctx context.Context, guildID, userID int64) (*model.Guild, error)
	ListUserGuilds(ctx context.Context, params ListUserGuildsParams) ([]*model.Guild, error)
	UpdateGuild(ctx context.Context, params UpdateGuildParams) (*model.Guild, error)
	UpdateGuildIcon(ctx context.Context, guildID, assetID int64) (*model.Guild, error)
	DeleteGuild(ctx context.Context, guildID, deletedAt int64) (*model.Guild, error)
	DeleteGuildMembers(ctx context.Context, guildID, deletedAt int64) error
	DeleteGuildRoles(ctx context.Context, guildID, deletedAt int64) error
	GetGuildMember(ctx context.Context, guildID, userID int64) (*model.GuildMember, error)
	ListGuildMembers(ctx context.Context, params ListGuildMembersParams) ([]*model.GuildMember, error)
	ListGuildMemberIDsPage(ctx context.Context, guildID, afterUserID int64, limit int) ([]int64, error)
	ListGuildRoleTargetIDsPage(ctx context.Context, guildID int64, roleIDs []int64, afterUserID int64, limit int) ([]int64, error)
	ListGuildMemberRolesByUsers(ctx context.Context, guildID int64, userIDs []int64) (map[int64][]*model.Role, error)
	SearchGuildMentionUsers(ctx context.Context, params SearchGuildMentionUsersParams) ([]*model.GuildMemberProfile, error)
	UpsertGuildMemberProfile(ctx context.Context, profile *model.GuildMemberProfile) error
	UpdateGuildMemberProfilesByUser(ctx context.Context, profile *model.GuildMemberProfile) error
	UpdateGuildMemberProfilesByUserWithoutAvatar(ctx context.Context, profile *model.GuildMemberProfile) error
	UpdateGuildMemberProfileNickname(ctx context.Context, guildID, userID int64, nickname string) error
	DeleteGuildMemberProfile(ctx context.Context, guildID, userID int64) error
	DeleteGuildMemberProfiles(ctx context.Context, guildID int64) error
	ListGuildMemberProfileKeys(ctx context.Context, params ListGuildMemberProfileKeysParams) ([]model.GuildMemberProfileKey, error)
	ListUsersWithCommonGuild(ctx context.Context, userID int64, targetUserIDs []int64) ([]int64, error)
	ListGuildRoleMembers(ctx context.Context, params ListGuildRoleMembersParams) ([]*model.GuildMember, error)
	UpdateGuildMemberNickname(ctx context.Context, guildID, userID int64, nickname string) (*model.GuildMember, error)
	UpdateGuildMember(ctx context.Context, params UpdateGuildMemberParams) (*model.GuildMember, error)
	RemoveGuildMember(ctx context.Context, guildID, userID, removedAt int64) (*model.GuildMember, error)
	UpsertGuildBan(ctx context.Context, ban *model.GuildBan) (*model.GuildBan, error)
	DeleteGuildBan(ctx context.Context, guildID, userID int64) error
	GetGuildBan(ctx context.Context, guildID, userID int64) (*model.GuildBan, error)
	ListGuildBans(ctx context.Context, params ListGuildBansParams) ([]*model.GuildBan, error)
	DeleteGuildBans(ctx context.Context, guildID int64) error
	GetGuild(ctx context.Context, guildID int64) (*model.Guild, error)
	GetGuildChannelLayoutRevision(ctx context.Context, guildID int64) (int64, error)
	AdvanceGuildChannelLayoutRevision(ctx context.Context, guildID, expectedRevision int64) (int64, error)
	CountGuildMembers(ctx context.Context, guildID int64) (int64, error)
	CreateGuildInvite(ctx context.Context, invite *model.GuildInvite) (*model.GuildInvite, error)
	GetGuildInvite(ctx context.Context, code string) (*model.GuildInvite, error)
	GetGuildInviteByID(ctx context.Context, inviteID int64) (*model.GuildInvite, error)
	ListGuildInvites(ctx context.Context, params ListGuildInvitesParams) ([]*model.GuildInvite, error)
	ConsumeGuildInvite(ctx context.Context, code string, now int64) (*model.GuildInvite, error)
	DeleteGuildInvite(ctx context.Context, code string) error
	DeleteGuildInvites(ctx context.Context, guildID int64) error
	TransferGuildOwnership(ctx context.Context, guildID, currentOwnerID, newOwnerID int64) (*model.Guild, error)
	CreateGuildRole(ctx context.Context, roleID, guildID int64, name string, permissions uint64, position int32, createdAt int64) (*model.Role, error)
	CreateGuildRoleWithMetadata(ctx context.Context, params CreateGuildRoleParams) (*model.Role, error)
	GetGuildRole(ctx context.Context, guildID, roleID int64) (*model.Role, error)
	ListGuildRoles(ctx context.Context, guildID int64) ([]*model.Role, error)
	ListGuildRolesByGuilds(ctx context.Context, guildIDs []int64) ([]*model.Role, error)
	UpdateGuildRole(ctx context.Context, params UpdateGuildRoleParams) (*model.Role, error)
	UpdateGuildRolePosition(ctx context.Context, guildID, roleID int64, position int32, updatedAt int64) (*model.Role, error)
	UpdateGuildRolePositions(ctx context.Context, guildID int64, roleIDs []int64, positions []int32, updatedAt int64) ([]*model.Role, error)
	DeleteGuildRole(ctx context.Context, guildID, roleID, deletedAt int64) (*model.Role, error)
	AddGuildMemberRole(ctx context.Context, guildID, userID, roleID, createdAt int64) error
	RemoveGuildMemberRole(ctx context.Context, guildID, userID, roleID int64) error
	DeleteGuildMemberRoleAssignments(ctx context.Context, guildID, userID int64) error
	DeleteGuildRoleAssignments(ctx context.Context, guildID, roleID int64) error
	DeleteAllGuildRoleAssignments(ctx context.Context, guildID int64) error
	ListGuildMemberRoles(ctx context.Context, guildID, userID int64) ([]*model.Role, error)
	ListGuildMemberRolesByGuilds(ctx context.Context, guildIDs []int64, userID int64) ([]*model.Role, error)
	CreateGuildChannel(ctx context.Context, channelID, guildID int64, name string, channelType, position int32, topic string, parentID, createdAt int64) (*model.Channel, error)
	CreateGuildChannelWithMetadata(ctx context.Context, params CreateGuildChannelParams) (*model.Channel, error)
	GetGuildChannel(ctx context.Context, channelID int64) (*model.Channel, error)
	ListGuildChannels(ctx context.Context, guildID int64) ([]*model.Channel, error)
	ListGuildChannelsWithRevision(ctx context.Context, guildID int64) ([]*model.Channel, int64, error)
	ListGuildChannelsByGuilds(ctx context.Context, guildIDs []int64) ([]*model.Channel, error)
	ListGuildChannelsWithRevisionsByGuilds(ctx context.Context, guildIDs []int64) ([]*model.Channel, map[int64]int64, error)
	UpdateGuildChannel(ctx context.Context, params UpdateGuildChannelParams) (*model.Channel, error)
	UpdateGuildChannelPosition(ctx context.Context, guildID, channelID int64, position int32, updatedAt int64) (*model.Channel, error)
	UpdateGuildChannelPositions(ctx context.Context, guildID int64, updates []GuildChannelPositionUpdate, updatedAt int64) ([]*model.Channel, error)
	DeleteGuildChannel(ctx context.Context, channelID, deletedAt int64) (*model.Channel, error)
	DeleteGuildChannels(ctx context.Context, guildID, deletedAt int64) error
	ClearGuildChannelParent(ctx context.Context, guildID, parentID, updatedAt int64) error
	UpsertGuildChannelPermissionOverwrite(ctx context.Context, overwrite *model.ChannelPermissionOverwrite) (*model.ChannelPermissionOverwrite, error)
	DeleteGuildChannelPermissionOverwrite(ctx context.Context, channelID int64, appliesTo int32, appliesToID int64) error
	DeleteGuildChannelPermissionOverwrites(ctx context.Context, channelID int64) error
	DeleteAllGuildChannelPermissionOverwrites(ctx context.Context, guildID int64) error
	DeleteGuildChannelPermissionOverwritesForAppliesTo(ctx context.Context, guildID int64, appliesTo int32, appliesToID int64) error
	ListGuildChannelPermissionOverwrites(ctx context.Context, channelID int64) ([]*model.ChannelPermissionOverwrite, error)
	ListGuildChannelPermissionOverwritesByChannels(ctx context.Context, channelIDs []int64) ([]*model.ChannelPermissionOverwrite, error)
	ListGuildChannelPermissionOverwritesByGuild(ctx context.Context, guildID int64) ([]*model.ChannelPermissionOverwrite, error)
	ListGuildChannelPermissionOverwritesByGuilds(ctx context.Context, guildIDs []int64, userID int64) ([]*model.ChannelPermissionOverwrite, error)
	EnsureGuildStream(ctx context.Context, streamKey string, shardID int) error
	ReserveGuildSequences(ctx context.Context, streamKey string, count int) (outbox.ReservedRange, error)
	InsertGuildOutbox(ctx context.Context, records []outbox.Record) error
	NotifyOutbox(ctx context.Context, channel string) error
	CreateGuildAuditLog(ctx context.Context, entry *model.GuildAuditLogEntry) error
	ListGuildAuditLogs(ctx context.Context, params ListGuildAuditLogsParams) ([]*model.GuildAuditLogEntry, error)
	UpsertGuildVoiceState(ctx context.Context, state *model.VoiceState) (*model.VoiceState, error)
	GetGuildVoiceState(ctx context.Context, guildID, userID int64) (*model.VoiceState, error)
	UpdateGuildVoiceState(ctx context.Context, params UpdateGuildVoiceStateParams) (*model.VoiceState, error)
	DeleteGuildVoiceState(ctx context.Context, guildID, userID int64) (*model.VoiceState, error)
	DeleteGuildChannelVoiceStates(ctx context.Context, channelID int64) ([]*model.VoiceState, error)
	DeleteGuildVoiceStates(ctx context.Context, guildID int64) error
	ListGuildVoiceStates(ctx context.Context, guildID int64) ([]*model.VoiceState, error)
	ListGuildVoiceStatesByChannels(ctx context.Context, channelIDs []int64) ([]*model.VoiceState, error)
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
	return &SQLStore{db: db, q: db}
}

func (s *SQLStore) Transact(ctx context.Context, fn func(txStore Store) error) (err error) {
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
		}
	}()

	err = fn(&SQLStore{db: s.db, q: tx})
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}
