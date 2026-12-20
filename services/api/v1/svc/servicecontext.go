package svc

import (
	"context"
	"fmt"

	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"

	authenticatorv1 "github.com/soasurs/cordis/gen/authenticator/v1"
	guildv1 "github.com/soasurs/cordis/gen/guild/v1"
	messagev1 "github.com/soasurs/cordis/gen/message/v1"
	presencev1 "github.com/soasurs/cordis/gen/presence/v1"
	userv1 "github.com/soasurs/cordis/gen/user/v1"
	"github.com/soasurs/cordis/pkg/concurrencylimit"
	coreratelimit "github.com/soasurs/cordis/pkg/ratelimit"
	"github.com/soasurs/cordis/services/api/v1/config"
	apiratelimit "github.com/soasurs/cordis/services/api/v1/ratelimit"
)

// KeyedConcurrencyLimiter bounds concurrent work independently per key.
type KeyedConcurrencyLimiter interface {
	Acquire(ctx context.Context, key string, weight int64) (func(), error)
}

type ServiceContext struct {
	Cfg                 config.Config
	AuthenticatorClient authenticatorv1.AuthenticatorServiceClient
	UserClient          userv1.UserServiceClient
	MessageClient       messagev1.MessageServiceClient
	GuildClient         guildv1.GuildServiceClient
	PresenceClient      presencev1.PresenceServiceClient
	RateLimiter         coreratelimit.Limiter
	ReadStatesLimiter   KeyedConcurrencyLimiter
}

type Dependencies struct {
	AuthenticatorClient authenticatorv1.AuthenticatorServiceClient
	UserClient          userv1.UserServiceClient
	MessageClient       messagev1.MessageServiceClient
	GuildClient         guildv1.GuildServiceClient
	PresenceClient      presencev1.PresenceServiceClient
	RateLimiter         coreratelimit.Limiter
	ReadStatesLimiter   KeyedConcurrencyLimiter
}

type browserAuthenticatorClient struct {
	authenticatorv1.AuthenticatorServiceClient
	cfg config.BrowserAuthConfig
}

func (c browserAuthenticatorClient) BrowserAuthConfig() config.BrowserAuthConfig {
	return c.cfg
}

func NewBrowserAuthenticatorClient(client authenticatorv1.AuthenticatorServiceClient, cfg config.BrowserAuthConfig) authenticatorv1.AuthenticatorServiceClient {
	return browserAuthenticatorClient{AuthenticatorServiceClient: client, cfg: cfg}
}

func NewDependencies(cfg config.Config) (Dependencies, error) {
	readStatesLimiter, err := concurrencylimit.NewKeyed(
		"api_get_read_states_user",
		cfg.ReadStates.MaxConcurrencyPerUser,
	)
	if err != nil {
		return Dependencies{}, fmt.Errorf("create read states concurrency limiter: %w", err)
	}
	dialOpts, err := cfg.GRPCTLS.ZRPCDialOptions()
	if err != nil {
		return Dependencies{}, err
	}
	authenticatorClient, err := zrpc.NewClient(cfg.Services.Authenticator, dialOpts...)
	if err != nil {
		return Dependencies{}, err
	}
	userClient, err := zrpc.NewClient(cfg.Services.User, dialOpts...)
	if err != nil {
		return Dependencies{}, err
	}
	messageClient, err := zrpc.NewClient(cfg.Services.Message, dialOpts...)
	if err != nil {
		return Dependencies{}, err
	}
	guildClient, err := zrpc.NewClient(cfg.Services.Guild, dialOpts...)
	if err != nil {
		return Dependencies{}, err
	}
	presenceClient, err := zrpc.NewClient(cfg.Services.Presence, dialOpts...)
	if err != nil {
		return Dependencies{}, err
	}
	for _, policy := range apiratelimit.RequiredPolicies() {
		if _, ok := cfg.RateLimit.Policies[policy]; !ok {
			return Dependencies{}, fmt.Errorf("api rate limit policy %q is required", policy)
		}
	}
	rds, err := redis.NewRedis(cfg.RateLimit.Redis)
	if err != nil {
		return Dependencies{}, err
	}
	limiter, err := coreratelimit.NewManager(
		coreratelimit.NewRedisBackend(rds),
		cfg.RateLimit.Policies,
		coreratelimit.Options{
			KeyPrefix:             cfg.RateLimit.KeyPrefix,
			FallbackMaxKeys:       cfg.RateLimit.FallbackMaxKeys,
			FallbackRetryInterval: cfg.RateLimit.FallbackRetryInterval,
		},
	)
	if err != nil {
		return Dependencies{}, err
	}
	return Dependencies{
		AuthenticatorClient: browserAuthenticatorClient{
			AuthenticatorServiceClient: authenticatorv1.NewAuthenticatorServiceClient(authenticatorClient.Conn()),
			cfg:                        cfg.BrowserAuth,
		},
		UserClient:        userv1.NewUserServiceClient(userClient.Conn()),
		MessageClient:     messagev1.NewMessageServiceClient(messageClient.Conn()),
		GuildClient:       guildv1.NewGuildServiceClient(guildClient.Conn()),
		PresenceClient:    presencev1.NewPresenceServiceClient(presenceClient.Conn()),
		RateLimiter:       limiter,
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
	if deps.AuthenticatorClient == nil {
		panic("authenticator client is required")
	}
	if deps.UserClient == nil {
		panic("user client is required")
	}
	if deps.MessageClient == nil {
		panic("message client is required")
	}
	if deps.GuildClient == nil {
		panic("guild client is required")
	}
	if deps.PresenceClient == nil {
		panic("presence client is required")
	}
	if len(cfg.RateLimit.Policies) > 0 && deps.RateLimiter == nil {
		panic("api rate limiter is required")
	}
	if cfg.ReadStates.MaxConcurrencyPerUser > 0 && deps.ReadStatesLimiter == nil {
		panic("read states concurrency limiter is required")
	}
	authenticatorClient := deps.AuthenticatorClient
	if _, ok := authenticatorClient.(interface {
		BrowserAuthConfig() config.BrowserAuthConfig
	}); !ok {
		authenticatorClient = NewBrowserAuthenticatorClient(authenticatorClient, cfg.BrowserAuth)
	}
	return &ServiceContext{
		Cfg:                 cfg,
		AuthenticatorClient: authenticatorClient,
		UserClient:          deps.UserClient,
		MessageClient:       deps.MessageClient,
		GuildClient:         deps.GuildClient,
		PresenceClient:      deps.PresenceClient,
		RateLimiter:         deps.RateLimiter,
		ReadStatesLimiter:   deps.ReadStatesLimiter,
	}
}
