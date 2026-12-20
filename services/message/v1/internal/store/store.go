package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/soasurs/cordis/pkg/outbox"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
)

var ErrPermissionDenied = errors.New("permission denied")
var ErrThreadAlreadyExists = errors.New("thread already exists")

type ThreadMemberStats struct {
	MemberCount int32
	Joined      bool
}

type CreateMessageParams struct {
	MessageID           int64
	ChannelID           int64
	AuthorID            int64
	Content             string
	Type                int32
	Flags               int32
	ReferencedMessageID int64
	ReferencedChannelID int64
	Attachments         []model.Attachment
}

type ClaimMessageIdempotencyParams struct {
	ActorUserID    int64
	Operation      string
	IdempotencyKey string
	RequestHash    []byte
	MessageID      int64
	CreatedAt      int64
	ExpiresAt      int64
}

type MessageIdempotencyClaim struct {
	MessageID   int64
	RequestHash []byte
	Claimed     bool
}

type UpdateMessageParams struct {
	MessageID        int64
	ActorUserID      int64
	HasModPermission bool
	Content          *string
	Flags            *int32
	Attachments      *[]model.Attachment
}

type ListMessagesParams struct {
	ChannelID int64
	Before    int64
	After     int64
	Around    int64
	Limit     int
}

type ListReactionUsersParams struct {
	MessageID      int64
	Emoji          string
	AfterCreatedAt int64
	AfterUserID    int64
	Limit          int
}

type SearchMessagesParams struct {
	ChannelIDs     []int64
	Query          string
	AuthorID       int64
	HasAttachments bool
	BeforeID       int64
	Limit          int
}

type ListThreadsParams struct {
	ParentChannelID      int64
	Archived             bool
	BeforeLastActivityAt int64
	BeforeID             int64
	Limit                int
}

type UpdateThreadParams struct {
	ThreadID                   int64
	Name                       *string
	Archived                   *bool
	Locked                     *bool
	AutoArchiveDurationMinutes *int32
	UpdatedAt                  int64
}

type Store interface {
	Transact(ctx context.Context, fn func(txStore Store) error) error
	ClaimMessageIdempotency(ctx context.Context, params ClaimMessageIdempotencyParams) (*MessageIdempotencyClaim, error)
	CreateMessage(ctx context.Context, params CreateMessageParams) (*model.Message, error)
	GetMessage(ctx context.Context, messageID int64) (*model.Message, error)
	GetMessageForUpdate(ctx context.Context, messageID int64) (*model.Message, error)
	ListMessages(ctx context.Context, params ListMessagesParams) ([]*model.Message, error)
	UpdateMessage(ctx context.Context, params UpdateMessageParams) (*model.Message, error)
	DeleteMessage(ctx context.Context, messageID, actorUserID int64, hasModPermission bool) (*model.Message, error)
	ReplaceMessageMentions(ctx context.Context, messageID int64, mentions model.MessageMentions) error
	ListMessageMentions(ctx context.Context, messageID int64) (*model.MessageMentions, error)
	ListMessagesMentions(ctx context.Context, messageIDs []int64) (map[int64]*model.MessageMentions, error)
	RebuildExpandedMessageMentions(ctx context.Context, messageID, expectedRevision int64, userIDs []int64) (bool, error)
	AddMessageReaction(ctx context.Context, messageID, channelID int64, emoji string, userID, createdAt int64) (bool, error)
	RemoveMessageReaction(ctx context.Context, messageID int64, emoji string, userID int64) (bool, error)
	CountMessageReactionEmojis(ctx context.Context, messageID int64) (int, error)
	HasMessageReactionEmoji(ctx context.Context, messageID int64, emoji string) (bool, error)
	CountMessageReactionUsers(ctx context.Context, messageID int64, emoji string) (int32, error)
	HasUserMessageReaction(ctx context.Context, messageID int64, emoji string, userID int64) (bool, error)
	ListMessagesReactions(ctx context.Context, messageIDs []int64, viewerUserID int64) (map[int64][]model.MessageReaction, error)
	ListReactionUsers(ctx context.Context, params ListReactionUsersParams) ([]model.ReactionUser, error)
	LockChannelPins(ctx context.Context, channelID int64) error
	GetPinnedMessage(ctx context.Context, channelID, messageID int64) (pinnedAt int64, ok bool, err error)
	CountPinnedMessages(ctx context.Context, channelID int64) (int, error)
	PinMessage(ctx context.Context, channelID, messageID, pinnedByUserID, pinnedAt int64) (bool, error)
	UnpinMessage(ctx context.Context, channelID, messageID int64) (bool, error)
	ListPinnedMessageIDs(ctx context.Context, messageIDs []int64) (map[int64]bool, error)
	ListPinnedMessages(ctx context.Context, channelID int64) ([]*model.PinnedMessage, error)
	CreateDmChannel(ctx context.Context, channel *model.DmChannel) error
	GetDmChannel(ctx context.Context, channelID int64) (*model.DmChannel, error)
	GetDmChannelByPair(ctx context.Context, userLo, userHi int64) (*model.DmChannel, error)
	ListDmChannels(ctx context.Context, params ListDmChannelsParams) ([]*model.DmChannel, error)
	ListAllDmChannels(ctx context.Context, userID int64) ([]*model.DmChannel, error)
	TouchDmChannelActivity(ctx context.Context, channelID, messageID, activityAt int64) error
	RefreshDmChannelActivity(ctx context.Context, channelID int64) error
	GetNotificationSetting(ctx context.Context, userID int64, scopeType int16, targetID int64) (*model.NotificationSetting, error)
	ListUserNotificationSettings(ctx context.Context, userID int64) ([]*model.NotificationSetting, error)
	ListUsersNotificationSettings(ctx context.Context, userIDs []int64, guildID, channelID, parentChannelID int64) ([]*model.NotificationSetting, error)
	UpsertNotificationSetting(ctx context.Context, setting *model.NotificationSetting) (*model.NotificationSetting, error)
	UpsertPushToken(ctx context.Context, token *model.PushToken) (*model.PushToken, error)
	GetPushToken(ctx context.Context, userID int64, deviceID string) (*model.PushToken, error)
	DeletePushToken(ctx context.Context, userID int64, deviceID string) (bool, error)
	DeletePushTokenByID(ctx context.Context, id int64) (bool, error)
	ListUserPushTokens(ctx context.Context, userID int64) ([]*model.PushToken, error)
	ListUsersPushTokens(ctx context.Context, userIDs []int64) ([]*model.PushToken, error)
	CountUserPushTokens(ctx context.Context, userID int64) (int, error)
	AckMessage(ctx context.Context, userID, channelID, messageID int64) (bool, error)
	ListReadyChannelReadStates(ctx context.Context, userID int64, channelIDs []int64) ([]*model.ChannelReadState, error)
	GetLastMessageID(ctx context.Context, channelID int64) (int64, error)
	LockAuthorSlowmode(ctx context.Context, channelID, authorID int64) error
	GetLastAuthorMessageCreatedAt(ctx context.Context, channelID, authorID int64) (int64, error)
	BulkDeleteMessages(ctx context.Context, channelID int64, messageIDs []int64, deletedAt int64) ([]*model.Message, error)
	UnpinMessages(ctx context.Context, channelID int64, messageIDs []int64) ([]int64, error)
	SearchMessages(ctx context.Context, params SearchMessagesParams) ([]*model.Message, error)
	CreateThread(ctx context.Context, thread *model.Thread) (*model.Thread, error)
	GetThread(ctx context.Context, threadID int64) (*model.Thread, error)
	GetThreadForUpdate(ctx context.Context, threadID int64) (*model.Thread, error)
	ListThreads(ctx context.Context, params ListThreadsParams) ([]*model.Thread, error)
	ListThreadIDsByParentChannels(ctx context.Context, parentChannelIDs []int64) ([]int64, error)
	UpdateThread(ctx context.Context, params UpdateThreadParams) (*model.Thread, error)
	DeleteThread(ctx context.Context, threadID, deletedAt int64) (*model.Thread, error)
	JoinThread(ctx context.Context, threadID, userID, joinedAt int64) (bool, error)
	LeaveThread(ctx context.Context, threadID, userID int64) (bool, error)
	IsThreadMember(ctx context.Context, threadID, userID int64) (bool, error)
	CountThreadMembers(ctx context.Context, threadID int64) (int32, error)
	ListThreadMemberStats(ctx context.Context, threadIDs []int64, userID int64) (map[int64]ThreadMemberStats, error)
	TouchThreadActivity(ctx context.Context, threadID, messageID, activityAt int64) error
	RefreshThreadActivity(ctx context.Context, threadID int64) error
	SetMessageHasThreadFlag(ctx context.Context, messageID int64, hasThread bool, updatedAt int64) (*model.Message, error)
	EnsureMessageStream(ctx context.Context, streamKey string, shardID int) error
	ReserveMessageSequences(ctx context.Context, streamKey string, count int) (outbox.ReservedRange, error)
	InsertMessageOutbox(ctx context.Context, records []outbox.Record) error
	EnsureReadStateStream(ctx context.Context, streamKey string, shardID int) error
	ReserveReadStateSequences(ctx context.Context, streamKey string, count int) (outbox.ReservedRange, error)
	InsertReadStateOutbox(ctx context.Context, records []outbox.Record) error
	NotifyOutbox(ctx context.Context, channel string) error
}

type ListDmChannelsParams struct {
	UserID           int64
	BeforeActivityAt int64
	BeforeID         int64
	Limit            int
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

func (s *SQLStore) Transact(ctx context.Context, fn func(txStore Store) error) (err error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return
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
		return
	}
	err = tx.Commit(ctx)
	return
}
