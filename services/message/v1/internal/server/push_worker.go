package server

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/zeromicro/go-zero/core/logx"

	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	"github.com/soasurs/cordis/pkg/kafka/partitionconsumer"
	"github.com/soasurs/cordis/pkg/push"
	"github.com/soasurs/cordis/services/message/v1/internal/model"
	"github.com/soasurs/cordis/services/message/v1/internal/svc"
)

const (
	pushWorkerRetryMin     = 100 * time.Millisecond
	pushWorkerRetryMax     = 5 * time.Second
	pushWorkerMaxAttempts  = 8
	pushPreviewMaxRunes    = 180
	defaultPushTitle       = "New message"
	defaultAttachmentAlert = "Sent an attachment"
)

type pushWorkerStore interface {
	ListUsersNotificationSettings(ctx context.Context, userIDs []int64, guildID, channelID, parentChannelID int64) ([]*model.NotificationSetting, error)
	ListUsersPushTokens(ctx context.Context, userIDs []int64) ([]*model.PushToken, error)
	DeletePushTokenByID(ctx context.Context, id int64) (bool, error)
}

// pushWorker consumes message.created events and dispatches offline push
// notifications to registered devices for eligible, non-foreground recipients.
type pushWorker struct {
	consumer *partitionconsumer.Consumer
	store    pushWorkerStore
	presence presencev1.PresenceServiceClient
	router   *push.Router
	now      func() int64
}

// NewPushWorker constructs the offline push consumer, or returns nil when push
// or Kafka is not configured.
func NewPushWorker(svcCtx *svc.ServiceContext) (*pushWorker, error) {
	if !svcCtx.Cfg.Push.Enabled || len(svcCtx.Cfg.Kafka.Seeds) == 0 || svcCtx.PushRouter == nil {
		return nil, nil
	}
	worker := &pushWorker{
		store:    svcCtx.Store,
		presence: svcCtx.PresenceClient,
		router:   svcCtx.PushRouter,
		now:      timeNowMilli,
	}
	consumer, err := partitionconsumer.New(
		partitionconsumer.Config{
			RetryMin:                pushWorkerRetryMin,
			RetryMax:                pushWorkerRetryMax,
			RetryMaxAttempts:        pushWorkerMaxAttempts,
			ShutdownTimeout:         svcCtx.Cfg.ShutdownDuration(),
			DropAfterRetryExhausted: true,
		},
		func(ctx context.Context, record *kgo.Record) (bool, error) {
			return true, worker.handleRecord(ctx, record)
		},
		kgo.SeedBrokers(svcCtx.Cfg.Kafka.Seeds...),
		kgo.ConsumerGroup(svcCtx.Cfg.Push.PushConsumerGroup()),
		kgo.ConsumeTopics(svcCtx.Cfg.Kafka.EventTopic()),
	)
	if err != nil {
		return nil, err
	}
	worker.consumer = consumer
	return worker, nil
}

func (w *pushWorker) CloseContext(ctx context.Context) error {
	if w != nil && w.consumer != nil {
		return w.consumer.CloseContext(ctx)
	}
	return nil
}

func (w *pushWorker) Run(ctx context.Context) {
	if w == nil || w.consumer == nil {
		return
	}
	w.consumer.Run(ctx)
}

func (w *pushWorker) handleRecord(ctx context.Context, record *kgo.Record) error {
	var envelope eventEnvelope[json.RawMessage]
	if err := json.Unmarshal(record.Value, &envelope); err != nil {
		logx.WithContext(ctx).Errorw("drop malformed message event in push worker", logx.Field("error", err))
		return nil
	}
	if envelope.Type != EventTypeMessageCreated {
		return nil
	}
	var payload messagePayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		logx.WithContext(ctx).Errorw("drop malformed message payload in push worker", logx.Field("error", err))
		return nil
	}
	if payload.Flags&int32(messagev1.MessageFlag_MESSAGE_FLAG_SUPPRESS_NOTIFICATIONS) != 0 {
		return nil
	}
	if payload.Type == int32(messagev1.MessageType_MESSAGE_TYPE_THREAD_STARTER) {
		return nil
	}

	authorID, _ := strconv.ParseInt(payload.Author.UserID, 10, 64)
	channelID, err := strconv.ParseInt(payload.ChannelID, 10, 64)
	if err != nil || channelID <= 0 {
		return nil
	}
	messageID, _ := strconv.ParseInt(payload.MessageID, 10, 64)
	guildID, _ := strconv.ParseInt(payload.GuildID, 10, 64)
	parentChannelID, _ := strconv.ParseInt(payload.ParentChannelID, 10, 64)

	candidates := pushCandidates(payload, authorID)
	if len(candidates) == 0 {
		return nil
	}

	settings, err := w.store.ListUsersNotificationSettings(ctx, candidates, guildID, channelID, parentChannelID)
	if err != nil {
		return err
	}
	eligible := filterByNotificationSettings(candidates, settings, guildID, channelID, parentChannelID, w.now())
	if len(eligible) == 0 {
		return nil
	}

	if w.presence != nil {
		eligible = w.filterForegroundUsers(ctx, eligible)
		if len(eligible) == 0 {
			return nil
		}
	}

	tokens, err := w.store.ListUsersPushTokens(ctx, eligible)
	if err != nil {
		return err
	}
	if len(tokens) == 0 {
		return nil
	}

	notif := push.Notification{
		Title:     pushNotificationTitle(payload.Author),
		Body:      pushNotificationBody(payload.Content, len(payload.Attachments)),
		ChannelID: channelID,
		GuildID:   guildID,
		MessageID: messageID,
	}
	for _, token := range tokens {
		platform := push.Platform(token.Platform)
		err := w.router.Send(ctx, push.DeviceToken{
			ID:              token.ID,
			UserID:          token.UserID,
			DeviceID:        token.DeviceID,
			Platform:        platform,
			Token:           token.Token,
			WebPushEndpoint: token.WebPushEndpoint,
			WebPushP256DH:   token.WebPushP256DH,
			WebPushAuth:     token.WebPushAuth,
			AppID:           token.AppID,
		}, notif)
		if errors.Is(err, push.ErrInvalidToken) {
			if _, delErr := w.store.DeletePushTokenByID(ctx, token.ID); delErr != nil {
				logx.WithContext(ctx).Errorw("prune invalid push token failed",
					logx.Field("token_id", token.ID),
					logx.Field("user_id", token.UserID),
					logx.Field("error", delErr),
				)
			} else {
				w.router.RecordPruned(platform)
			}
			continue
		}
		if err != nil {
			logx.WithContext(ctx).Errorw("send offline push failed",
				logx.Field("token_id", token.ID),
				logx.Field("user_id", token.UserID),
				logx.Field("platform", platform.String()),
				logx.Field("error", err),
			)
		}
	}
	return nil
}

func pushCandidates(payload messagePayload, authorID int64) []int64 {
	seen := make(map[int64]struct{})
	var candidates []int64
	add := func(id int64) {
		if id <= 0 || id == authorID {
			return
		}
		if _, exists := seen[id]; exists {
			return
		}
		seen[id] = struct{}{}
		candidates = append(candidates, id)
	}
	if payload.GuildID == "" && payload.UserID != "" {
		userID, err := strconv.ParseInt(payload.UserID, 10, 64)
		if err == nil {
			add(userID)
		}
		return candidates
	}
	for _, rawID := range payload.MentionUserIDs {
		userID, err := strconv.ParseInt(rawID, 10, 64)
		if err == nil {
			add(userID)
		}
	}
	return candidates
}

func filterByNotificationSettings(
	candidates []int64,
	settings []*model.NotificationSetting,
	guildID, channelID, parentChannelID, now int64,
) []int64 {
	type userOverrides struct {
		guild   *model.NotificationSetting
		parent  *model.NotificationSetting
		channel *model.NotificationSetting
	}
	byUser := make(map[int64]*userOverrides, len(candidates))
	for _, s := range settings {
		entry := byUser[s.UserID]
		if entry == nil {
			entry = &userOverrides{}
			byUser[s.UserID] = entry
		}
		switch messagev1.NotificationScopeType(s.ScopeType) {
		case messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_GUILD:
			if guildID > 0 && s.TargetID == guildID {
				entry.guild = s
			}
		case messagev1.NotificationScopeType_NOTIFICATION_SCOPE_TYPE_CHANNEL:
			if s.TargetID == channelID {
				entry.channel = s
			} else if parentChannelID > 0 && s.TargetID == parentChannelID {
				entry.parent = s
			}
		}
	}

	eligible := make([]int64, 0, len(candidates))
	for _, userID := range candidates {
		overrides := byUser[userID]
		if overrides == nil {
			eligible = append(eligible, userID)
			continue
		}
		if shouldSkipPush(overrides.guild, overrides.parent, overrides.channel, now) {
			continue
		}
		eligible = append(eligible, userID)
	}
	return eligible
}

func shouldSkipPush(guild, parent, channel *model.NotificationSetting, now int64) bool {
	channelOverride := channel
	if channelOverride == nil {
		channelOverride = parent
	}
	if isSettingMuted(channelOverride, now) {
		return true
	}
	if isSettingMuted(guild, now) {
		return true
	}
	level := effectiveNotificationLevel(guild, parent, channel)
	return level == messagev1.NotificationLevel_NOTIFICATION_LEVEL_NOTHING
}

func isSettingMuted(setting *model.NotificationSetting, now int64) bool {
	if setting == nil || !setting.Muted {
		return false
	}
	return setting.MutedUntil == 0 || setting.MutedUntil > now
}

func effectiveNotificationLevel(guild, parent, channel *model.NotificationSetting) messagev1.NotificationLevel {
	for _, candidate := range []*model.NotificationSetting{channel, parent, guild} {
		if candidate == nil {
			continue
		}
		level := messagev1.NotificationLevel(candidate.NotificationLevel)
		if level != messagev1.NotificationLevel_NOTIFICATION_LEVEL_UNSPECIFIED &&
			level != messagev1.NotificationLevel_NOTIFICATION_LEVEL_INHERIT {
			return level
		}
	}
	return messagev1.NotificationLevel_NOTIFICATION_LEVEL_ONLY_MENTIONS
}

func (w *pushWorker) filterForegroundUsers(ctx context.Context, userIDs []int64) []int64 {
	req := new(presencev1.ResolveUsersPresenceRequest)
	req.SetUserIds(userIDs)
	resp, err := w.presence.ResolveUsersPresence(ctx, req)
	if err != nil {
		logx.WithContext(ctx).Infow("presence lookup failed for push worker; continuing without suppression",
			logx.Field("error", err),
		)
		return userIDs
	}
	foreground := make(map[int64]struct{})
	for _, presence := range resp.GetPresences() {
		for _, session := range presence.GetSessions() {
			if session.GetClientState() == presencev1.ClientState_CLIENT_STATE_FOREGROUND {
				foreground[presence.GetUserId()] = struct{}{}
				break
			}
		}
	}
	if len(foreground) == 0 {
		return userIDs
	}
	filtered := make([]int64, 0, len(userIDs))
	for _, userID := range userIDs {
		if _, active := foreground[userID]; !active {
			filtered = append(filtered, userID)
		}
	}
	return filtered
}

func pushNotificationTitle(author userProfilePayload) string {
	if name := strings.TrimSpace(author.Name); name != "" {
		return name
	}
	if username := strings.TrimSpace(author.Username); username != "" {
		return username
	}
	return defaultPushTitle
}

func pushNotificationBody(content string, attachmentCount int) string {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		if attachmentCount > 0 {
			return defaultAttachmentAlert
		}
		return defaultPushTitle
	}
	if utf8.RuneCountInString(trimmed) <= pushPreviewMaxRunes {
		return trimmed
	}
	runes := []rune(trimmed)
	return string(runes[:pushPreviewMaxRunes-1]) + "…"
}
