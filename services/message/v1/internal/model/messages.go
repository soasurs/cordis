package model

type Message struct {
	ID                  int64
	ChannelID           int64
	AuthorID            int64
	Content             string
	Type                int32
	Flags               int32
	ReferencedMessageID int64
	ReferencedChannelID int64
	Attachments         []Attachment
	EditedAt            int64
	CreatedAt           int64
	UpdatedAt           int64
	Revision            int64
	DeletedAt           int64
	Mentions            MessageMentions
	Reactions           []MessageReaction
	Pinned              bool
}

// MessageReaction summarizes reactions for one emoji on a message.
type MessageReaction struct {
	Emoji string
	Count int32
	Me    bool
}

// ReactionUser is one user's reaction row ordered for cursor pagination.
type ReactionUser struct {
	UserID    int64
	CreatedAt int64
}

// PinnedMessage pairs a pinned message with its pin metadata.
type PinnedMessage struct {
	Message        *Message
	PinnedByUserID int64
	PinnedAt       int64
}

// NotificationSetting stores a user's guild or channel notification override.
type NotificationSetting struct {
	UserID            int64
	ScopeType         int16
	TargetID          int64
	NotificationLevel int16
	Muted             bool
	MutedUntil        int64
	SuppressEveryone  bool
	SuppressRoles     bool
	UpdatedAt         int64
}

// PushToken stores a registered APNs, FCM, or Web Push destination for one user device.
type PushToken struct {
	ID              int64
	UserID          int64
	DeviceID        string
	Platform        int16
	Token           string
	WebPushEndpoint string
	WebPushP256DH   string
	WebPushAuth     string
	AppID           string
	CreatedAt       int64
	UpdatedAt       int64
}

// MessageMentions is the parsed mention set stored with a message. UserIDs
// are written synchronously; RoleIDs and Everyone are definitions that the
// expansion worker additionally materializes per visible member.
type MessageMentions struct {
	UserIDs    []int64
	RoleIDs    []int64
	ChannelIDs []int64
	Everyone   bool
}

// Thread represents a conversation thread attached to a Guild text channel.
type Thread struct {
	ID                         int64
	GuildID                    int64
	ParentChannelID            int64
	StarterMessageID           int64
	CreatorUserID              int64
	Name                       string
	Archived                   bool
	Locked                     bool
	AutoArchiveDurationMinutes int32
	MessageCount               int32
	MemberCount                int32
	LastMessageID              int64
	LastActivityAt             int64
	CreatedAt                  int64
	UpdatedAt                  int64
	DeletedAt                  int64
	Joined                     bool
}

type Attachment struct {
	AssetID      int64
	Filename     string
	Size         int64
	ContentType  string
	Width        int32
	Height       int32
	Blurhash     string
	URL          string
	URLExpiresAt int64
}

// DmChannel is a private 1:1 conversation; participants are stored in
// ascending user ID order.
type DmChannel struct {
	ID             int64
	UserLo         int64
	UserHi         int64
	CreatedAt      int64
	LastMessageID  int64
	LastActivityAt int64
}

// Participates reports whether userID is one of the two members.
func (c *DmChannel) Participates(userID int64) bool {
	return userID == c.UserLo || userID == c.UserHi
}

// OtherParticipant returns the peer of userID.
func (c *DmChannel) OtherParticipant(userID int64) int64 {
	if userID == c.UserLo {
		return c.UserHi
	}
	return c.UserLo
}
