package svc

import (
	"context"
	"fmt"

	sn "github.com/bwmarrin/snowflake"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/zeromicro/go-zero/zrpc"

	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	mediav1 "github.com/soasurs/cordis/gen/media/v1"
	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/concurrencylimit"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/kafka"
	"github.com/soasurs/cordis/pkg/push"
	"github.com/soasurs/cordis/pkg/snowflake"
	"github.com/soasurs/cordis/services/message/v1/config"
	"github.com/soasurs/cordis/services/message/v1/internal/store"
)

// ConcurrencyLimiter acquires weighted process-local capacity.
type ConcurrencyLimiter interface {
	Acquire(ctx context.Context, weight int64) (func(), error)
}

// EventPublisher delivers best-effort transient events (such as typing).
type EventPublisher interface {
	Publish(ctx context.Context, key, payload []byte) error
}

type ServiceContext struct {
	Cfg               config.Config
	Store             store.Store
	Snowflake         *sn.Node
	Cursors           *cursor.Codec
	GuildClient       guildv1.GuildServiceClient
	UserClient        userv1.UserServiceClient
	MediaClient       mediav1.MediaServiceClient
	ReadStatesLimiter ConcurrencyLimiter
	// Publisher is optional; transient typing events are skipped when nil.
	Publisher EventPublisher
	// PresenceClient is optional; push delivery skips foreground suppression when nil.
	PresenceClient presencev1.PresenceServiceClient
	// PushRouter is optional; offline push worker is disabled when nil.
	PushRouter *push.Router
}

type Dependencies struct {
	Store             store.Store
	Snowflake         *sn.Node
	Cursors           *cursor.Codec
	GuildClient       guildv1.GuildServiceClient
	UserClient        userv1.UserServiceClient
	MediaClient       mediav1.MediaServiceClient
	PresenceClient    presencev1.PresenceServiceClient
	PushRouter        *push.Router
	ReadStatesLimiter ConcurrencyLimiter
	DB                *pgxpool.Pool
	Kafka             *kgo.Client
	Publisher         EventPublisher
}

func NewDependencies(cfg config.Config) (Dependencies, error) {
	readStatesLimiter, err := concurrencylimit.New("message_read_states", cfg.ReadStates.MaxConcurrentChannels)
	if err != nil {
		return Dependencies{}, fmt.Errorf("create read states concurrency limiter: %w", err)
	}
	node, err := snowflake.New()
	if err != nil {
		return Dependencies{}, err
	}
	cursors, err := cursor.NewCodec(cfg.Cursor.Secret)
	if err != nil {
		return Dependencies{}, err
	}

	db, err := database.NewPostgresPool(context.Background(), cfg.Database)
	if err != nil {
		return Dependencies{}, err
	}
	dialOpts, err := cfg.GRPCTLS.ZRPCDialOptions()
	if err != nil {
		db.Close()
		return Dependencies{}, err
	}
	guildRPCClient, err := zrpc.NewClient(cfg.Services.Guild, dialOpts...)
	if err != nil {
		db.Close()
		return Dependencies{}, err
	}
	userRPCClient, err := zrpc.NewClient(cfg.Services.User, dialOpts...)
	if err != nil {
		db.Close()
		return Dependencies{}, err
	}
	mediaRPCClient, err := zrpc.NewClient(cfg.Services.Media, dialOpts...)
	if err != nil {
		db.Close()
		return Dependencies{}, err
	}
	var (
		presenceClient presencev1.PresenceServiceClient
		pushRouter     *push.Router
	)
	if cfg.Push.Enabled {
		providers := make(map[push.Platform]push.Provider)
		if cfg.Push.APNS.Enabled {
			apnsProvider, err := push.NewAPNSProvider(push.APNSConfig{
				TeamID:         cfg.Push.APNS.TeamID,
				KeyID:          cfg.Push.APNS.KeyID,
				BundleID:       cfg.Push.APNS.BundleID,
				PrivateKeyPEM:  cfg.Push.APNS.PrivateKeyPEM,
				PrivateKeyPath: cfg.Push.APNS.PrivateKeyPath,
				Sandbox:        cfg.Push.APNS.Sandbox,
				BaseURL:        cfg.Push.APNS.BaseURL,
			})
			if err != nil {
				db.Close()
				return Dependencies{}, err
			}
			providers[push.PlatformAPNS] = apnsProvider
		}
		if cfg.Push.FCM.Enabled {
			fcmProvider, err := push.NewFCMProvider(push.FCMConfig{
				ProjectID:       cfg.Push.FCM.ProjectID,
				ClientEmail:     cfg.Push.FCM.ClientEmail,
				PrivateKeyPEM:   cfg.Push.FCM.PrivateKeyPEM,
				CredentialsFile: cfg.Push.FCM.CredentialsFile,
				BaseURL:         cfg.Push.FCM.BaseURL,
				TokenURL:        cfg.Push.FCM.TokenURL,
			})
			if err != nil {
				db.Close()
				return Dependencies{}, err
			}
			providers[push.PlatformFCM] = fcmProvider
		}
		if cfg.Push.WebPush.Enabled {
			webPushProvider, err := push.NewWebPushProvider(push.WebPushConfig{
				Subject:        cfg.Push.WebPush.Subject,
				PrivateKey:     cfg.Push.WebPush.PrivateKey,
				PrivateKeyPEM:  cfg.Push.WebPush.PrivateKeyPEM,
				PrivateKeyPath: cfg.Push.WebPush.PrivateKeyPath,
				TTLSeconds:     cfg.Push.WebPush.TTLSeconds,
			})
			if err != nil {
				db.Close()
				return Dependencies{}, err
			}
			providers[push.PlatformWebPush] = webPushProvider
		}
		pushRouter = push.NewRouter(providers)
		if cfg.Push.Presence != nil {
			presenceRPCClient, err := zrpc.NewClient(*cfg.Push.Presence, dialOpts...)
			if err != nil {
				db.Close()
				return Dependencies{}, err
			}
			presenceClient = presencev1.NewPresenceServiceClient(presenceRPCClient.Conn())
		}
	}

	var kafkaClient *kgo.Client
	if len(cfg.Kafka.Seeds) > 0 {
		kafkaClient, err = kafka.NewProducer(cfg.Kafka.ProducerConfig())
		if err != nil {
			db.Close()
			return Dependencies{}, err
		}
	}

	return Dependencies{
		Store:             store.New(db),
		Snowflake:         node,
		Cursors:           cursors,
		DB:                db,
		Kafka:             kafkaClient,
		GuildClient:       guildv1.NewGuildServiceClient(guildRPCClient.Conn()),
		UserClient:        userv1.NewUserServiceClient(userRPCClient.Conn()),
		MediaClient:       mediav1.NewMediaServiceClient(mediaRPCClient.Conn()),
		PresenceClient:    presenceClient,
		PushRouter:        pushRouter,
		ReadStatesLimiter: readStatesLimiter,
	}, nil
}

func NewServiceContext(cfg config.Config) *ServiceContext {
	deps, err := NewDependencies(cfg)
	if err != nil {
		panic(err)
	}
	return NewServiceContextWithDependencies(cfg, deps)
}

func NewServiceContextWithDependencies(cfg config.Config, deps Dependencies) *ServiceContext {
	if deps.Store == nil {
		panic("message store is required")
	}
	if deps.Snowflake == nil {
		panic("snowflake node is required")
	}
	if deps.Cursors == nil {
		panic("cursor codec is required")
	}
	if deps.GuildClient == nil {
		panic("guild client is required")
	}
	if deps.UserClient == nil {
		panic("user client is required")
	}
	if deps.MediaClient == nil {
		panic("media client is required")
	}
	if cfg.ReadStates.MaxConcurrentChannels > 0 && deps.ReadStatesLimiter == nil {
		panic("read states concurrency limiter is required")
	}
	publisher := deps.Publisher
	if publisher == nil && deps.Kafka != nil {
		publisher = kafka.NewPublisher(deps.Kafka, cfg.Kafka.EventTopic())
	}
	return &ServiceContext{
		Cfg:               cfg,
		Store:             deps.Store,
		Snowflake:         deps.Snowflake,
		Cursors:           deps.Cursors,
		GuildClient:       deps.GuildClient,
		UserClient:        deps.UserClient,
		MediaClient:       deps.MediaClient,
		ReadStatesLimiter: deps.ReadStatesLimiter,
		Publisher:         publisher,
		PresenceClient:    deps.PresenceClient,
		PushRouter:        deps.PushRouter,
	}
}
