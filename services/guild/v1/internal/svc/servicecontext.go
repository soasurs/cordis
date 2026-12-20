package svc

import (
	"context"

	sn "github.com/bwmarrin/snowflake"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zeromicro/go-zero/zrpc"

	mediav1 "github.com/soasurs/cordis/gen/media/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/cursor"
	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/sfu"
	"github.com/soasurs/cordis/pkg/snowflake"
	"github.com/soasurs/cordis/services/guild/v1/config"
	"github.com/soasurs/cordis/services/guild/v1/internal/store"
)

type ServiceContext struct {
	Cfg         config.Config
	Store       store.Store
	Snowflake   *sn.Node
	Cursors     *cursor.Codec
	UserClient  userv1.UserServiceClient
	MediaClient mediav1.MediaServiceClient
	// VoiceIssuer is optional; voice join and token refresh return unavailable when nil.
	VoiceIssuer sfu.TokenIssuer
}

type Dependencies struct {
	Store       store.Store
	Snowflake   *sn.Node
	Cursors     *cursor.Codec
	UserClient  userv1.UserServiceClient
	MediaClient mediav1.MediaServiceClient
	VoiceIssuer sfu.TokenIssuer
	DB          *pgxpool.Pool
}

func NewDependencies(cfg config.Config) (Dependencies, error) {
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

	var voiceIssuer sfu.TokenIssuer
	if cfg.Voice.SFUURL != "" {
		issuer, err := sfu.NewLiveKitIssuer(sfu.LiveKitConfig{
			URL:             cfg.Voice.SFUURL,
			APIKey:          cfg.Voice.APIKey,
			APISecret:       cfg.Voice.APISecret,
			TokenTTLSeconds: cfg.Voice.TokenTTLSeconds,
		})
		if err != nil {
			db.Close()
			return Dependencies{}, err
		}
		voiceIssuer = issuer
	}

	return Dependencies{
		Store:       store.New(db),
		Snowflake:   node,
		Cursors:     cursors,
		UserClient:  userv1.NewUserServiceClient(userRPCClient.Conn()),
		MediaClient: mediav1.NewMediaServiceClient(mediaRPCClient.Conn()),
		VoiceIssuer: voiceIssuer,
		DB:          db,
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
		panic("guild store is required")
	}
	if deps.Snowflake == nil {
		panic("snowflake node is required")
	}
	if deps.Cursors == nil {
		panic("cursor codec is required")
	}
	if deps.UserClient == nil {
		panic("user client is required")
	}
	if deps.MediaClient == nil {
		panic("media client is required")
	}
	return &ServiceContext{
		Cfg:         cfg,
		Store:       deps.Store,
		Snowflake:   deps.Snowflake,
		Cursors:     deps.Cursors,
		UserClient:  deps.UserClient,
		MediaClient: deps.MediaClient,
		VoiceIssuer: deps.VoiceIssuer,
	}
}
