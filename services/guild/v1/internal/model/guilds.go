package model

type Guild struct {
	ID                    int64
	OwnerID               int64
	Name                  string
	Description           string
	IconAssetID           int64
	Revision              int64
	AccessRevision        int64
	ChannelLayoutRevision int64
	CreatedAt             int64
	UpdatedAt             int64
	DeletedAt             int64
}

type GuildMember struct {
	GuildID                    int64
	UserID                     int64
	Nickname                   string
	Revision                   int64
	JoinedAt                   int64
	UpdatedAt                  int64
	DeletedAt                  int64
	CommunicationDisabledUntil int64
}

// GuildMemberProfile is the Guild-local, searchable projection of a User
// profile. User remains the source of truth; ProfileUpdatedAt lets consumers
// discard stale profile events.
type GuildMemberProfile struct {
	GuildID          int64
	UserID           int64
	Username         string
	Name             string
	Nickname         string
	UsernameSearch   string
	NameSearch       string
	NicknameSearch   string
	AvatarAssetID    int64
	ProfileUpdatedAt int64
}

type GuildMemberProfileKey struct {
	GuildID  int64  `db:"guild_id"`
	UserID   int64  `db:"user_id"`
	Nickname string `db:"nickname"`
}

type GuildBan struct {
	GuildID     int64
	UserID      int64
	ActorUserID int64
	Reason      string
	CreatedAt   int64
}

type GuildInvite struct {
	ID            int64
	Code          string
	GuildID       int64
	CreatorUserID int64
	MaxUses       int32
	Uses          int32
	ExpiresAt     int64
	CreatedAt     int64
}

type Role struct {
	ID          int64
	GuildID     int64
	Name        string
	Permissions uint64
	Position    int32
	IsDefault   bool
	Revision    int64
	CreatedAt   int64
	UpdatedAt   int64
	DeletedAt   int64
	Color       uint32
	Hoist       bool
	Mentionable bool
}

type Channel struct {
	ID               int64
	GuildID          int64
	Name             string
	Type             int32
	Position         int32
	Topic            string
	Revision         int64
	CreatedAt        int64
	UpdatedAt        int64
	DeletedAt        int64
	ParentID         int64
	RateLimitPerUser int32
	NSFW             bool
}

type GuildAuditLogEntry struct {
	ID          int64
	GuildID     int64
	ActorUserID int64
	ActionType  int32
	TargetType  string
	TargetID    int64
	Reason      string
	ChangesJSON string
	CreatedAt   int64
}

type ChannelPermissionOverwrite struct {
	ChannelID   int64
	GuildID     int64
	AppliesTo   int32
	AppliesToID int64
	Allow       uint64
	Deny        uint64
	Revision    int64
	CreatedAt   int64
	UpdatedAt   int64
}

// VoiceState represents one user's active presence inside a Guild voice channel.
type VoiceState struct {
	GuildID    int64
	ChannelID  int64
	UserID     int64
	SessionID  string
	SelfMute   bool
	SelfDeaf   bool
	SelfVideo  bool
	SelfStream bool
	ServerMute bool
	ServerDeaf bool
	JoinedAt   int64
	UpdatedAt  int64
}
