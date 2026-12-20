package compose_test

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/zrpc"
	"go.yaml.in/yaml/v3"

	apiconfig "github.com/soasurs/cordis/services/api/v1/config"
	authenticatorconfig "github.com/soasurs/cordis/services/authenticator/v1/config"
	dispatcherconfig "github.com/soasurs/cordis/services/dispatcher/v1/config"
	gatewayconfig "github.com/soasurs/cordis/services/gateway/v1/config"
	guildconfig "github.com/soasurs/cordis/services/guild/v1/config"
	mailerconfig "github.com/soasurs/cordis/services/mailer/v1/config"
	mediaconfig "github.com/soasurs/cordis/services/media/v1/config"
	messageconfig "github.com/soasurs/cordis/services/message/v1/config"
	presenceconfig "github.com/soasurs/cordis/services/presence/v1/config"
	sessionconfig "github.com/soasurs/cordis/services/session/v1/config"
	userconfig "github.com/soasurs/cordis/services/user/v1/config"
)

var serviceConfigNames = []string{
	"api",
	"authenticator",
	"dispatcher",
	"gateway",
	"guild",
	"mailer",
	"media",
	"message",
	"presence",
	"session",
	"user",
}

func TestComposeConfigsCoverLocalFields(t *testing.T) {
	for _, name := range serviceConfigNames {
		t.Run(name, func(t *testing.T) {
			local := loadConfigMap(t, filepath.Join("..", "..", "services", name, "v1", "etc", "config.yaml"))
			compose := loadConfigMap(t, filepath.Join("config", name+".yaml"))

			composePaths := make(map[string]struct{})
			for _, path := range configLeafPaths(compose) {
				composePaths[path] = struct{}{}
			}

			var missing []string
			for _, path := range configLeafPaths(local) {
				if isEnvironmentSpecificPath(path) {
					continue
				}
				if _, ok := composePaths[path]; !ok {
					missing = append(missing, path)
				}
			}
			sort.Strings(missing)
			require.Empty(t, missing, "fields configured for local startup must also be configured for Compose")
		})
	}
}

func TestRelayComposeConfigsCoverLocalFieldsAndUniqueProbes(t *testing.T) {
	relays := []struct {
		service string
		compose string
	}{
		{service: "message", compose: "relay.yaml"},
		{service: "user", compose: "user-relay.yaml"},
		{service: "guild", compose: "guild-relay.yaml"},
	}

	probeAddrs := make(map[string]string, len(relays))
	for _, r := range relays {
		t.Run(r.service, func(t *testing.T) {
			local := loadConfigMap(t, filepath.Join("..", "..", "services", r.service, "v1", "etc", "relay.yaml"))
			compose := loadConfigMap(t, filepath.Join("config", r.compose))

			composePaths := make(map[string]struct{})
			for _, path := range configLeafPaths(compose) {
				composePaths[path] = struct{}{}
			}
			var missing []string
			for _, path := range configLeafPaths(local) {
				if isEnvironmentSpecificPath(path) {
					continue
				}
				if _, ok := composePaths[path]; !ok {
					missing = append(missing, path)
				}
			}
			sort.Strings(missing)
			require.Empty(t, missing)

			probeSection, ok := compose["probeServer"].(map[string]any)
			require.True(t, ok, "probeServer must be configured for %s", r.compose)
			listenOn, ok := probeSection["listenOn"].(string)
			require.True(t, ok)
			require.NotEmpty(t, listenOn)
			if prev, exists := probeAddrs[listenOn]; exists {
				t.Fatalf("duplicate probeServer.listenOn %s between %s and %s", listenOn, prev, r.compose)
			}
			probeAddrs[listenOn] = r.compose
		})
	}
}

func TestServiceConfigsLoad(t *testing.T) {
	t.Setenv("CORDIS_DATABASE_DSN", "postgres://cordis:test@postgres:5432/cordis?sslmode=disable")
	t.Setenv("CORDIS_ACCESS_TOKEN_SECRET", "test-access-secret")
	t.Setenv("CORDIS_REFRESH_TOKEN_SECRET", "test-refresh-secret")
	t.Setenv("CORDIS_CURSOR_SECRET", "test-cursor-secret-at-least-32-bytes!")
	t.Setenv("CORDIS_TOTP_ENCRYPTION_KEY", "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=")
	t.Setenv("CORDIS_MINIO_ROOT_USER", "cordislocal")
	t.Setenv("CORDIS_MINIO_ROOT_PASSWORD", "cordislocalpass")
	t.Setenv("CORDIS_MEDIA_OBJECT_STORE_ENDPOINT", "storage.cordis.localhost:9000")
	t.Setenv("CORDIS_GATEWAY_ORIGIN", "http://localhost:5173")
	t.Setenv("CORDIS_EMAIL_VERIFICATION_URL", "http://localhost:5173/verify-email")
	t.Setenv("CORDIS_EMAIL_CHANGE_URL", "http://localhost:5173/confirm-email-change")
	t.Setenv("CORDIS_PASSWORD_RESET_URL", "http://localhost:5173/reset-password")

	loadConfig(t, "api.yaml", new(apiconfig.Config))
	loadConfig(t, "dispatcher.yaml", new(dispatcherconfig.Config))
	gateway := new(gatewayconfig.Config)
	loadConfig(t, "gateway.yaml", gateway)
	require.Equal(t, "/", gateway.Gateway.WebSocketRoute())
	require.Equal(t, []string{"http://localhost:5173"}, gateway.Gateway.OriginPatterns)

	authenticator := new(authenticatorconfig.Config)
	guild := new(guildconfig.Config)
	mailer := new(mailerconfig.Config)
	media := new(mediaconfig.Config)
	message := new(messageconfig.Config)
	presence := new(presenceconfig.Config)
	session := new(sessionconfig.Config)
	user := new(userconfig.Config)
	rpcConfigs := []struct {
		name        string
		target      any
		statEnabled func() bool
	}{
		{name: "authenticator.yaml", target: authenticator, statEnabled: func() bool { return authenticator.Middlewares.Stat }},
		{name: "guild.yaml", target: guild, statEnabled: func() bool { return guild.Middlewares.Stat }},
		{name: "mailer.yaml", target: mailer, statEnabled: func() bool { return mailer.Middlewares.Stat }},
		{name: "media.yaml", target: media, statEnabled: func() bool { return media.Middlewares.Stat }},
		{name: "message.yaml", target: message, statEnabled: func() bool { return message.Middlewares.Stat }},
		{name: "presence.yaml", target: presence, statEnabled: func() bool { return presence.Middlewares.Stat }},
		{name: "session.yaml", target: session, statEnabled: func() bool { return session.Middlewares.Stat }},
		{name: "user.yaml", target: user, statEnabled: func() bool { return user.Middlewares.Stat }},
	}
	for _, cfg := range rpcConfigs {
		loadConfig(t, cfg.name, cfg.target)
		require.False(t, cfg.statEnabled(), cfg.name)
	}
	require.Equal(t, "smtp", mailer.Mailer.Provider)
	require.Equal(t, "mailpit:1025", mailer.Mailer.SMTP.Address)
	require.False(t, mailer.Mailer.SMTP.RequireTLS)
	require.Equal(t, "http://localhost:5173/verify-email", mailer.Mailer.EmailVerificationURL)
	require.Equal(t, "http://localhost:5173/confirm-email-change", mailer.Mailer.EmailChangeURL)
	require.NoError(t, media.Validate())
}

func loadConfig(t *testing.T, name string, target any) {
	t.Helper()
	require.NoError(t, conf.LoadConfig(filepath.Join("config", name), target, conf.UseEnv()))
	require.NoError(t, validateRPCClients(target), name)
}

func loadConfigMap(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)

	var target map[string]any
	require.NoError(t, yaml.Unmarshal(data, &target))
	return target
}

func configLeafPaths(config map[string]any) []string {
	var paths []string
	collectLeafPaths(config, "", &paths)
	return paths
}

func collectLeafPaths(value any, prefix string, paths *[]string) {
	switch current := value.(type) {
	case map[string]any:
		if len(current) == 0 && prefix != "" {
			*paths = append(*paths, prefix)
			return
		}
		for key, child := range current {
			path := strings.ToLower(key)
			if prefix != "" {
				path = prefix + "." + path
			}
			collectLeafPaths(child, path, paths)
		}
	case []any:
		if len(current) == 0 {
			*paths = append(*paths, prefix)
			return
		}
		for _, child := range current {
			if _, ok := child.(map[string]any); ok {
				collectLeafPaths(child, prefix+"[]", paths)
				continue
			}
			*paths = append(*paths, prefix)
			break
		}
	default:
		*paths = append(*paths, prefix)
	}
}

func isEnvironmentSpecificPath(path string) bool {
	for part := range strings.SplitSeq(path, ".") {
		part = strings.TrimSuffix(part, "[]")
		switch part {
		case "devserver", "middlewares", "observability", "telemetry":
			return true
		}
	}
	return false
}

func validateRPCClients(target any) error {
	value := reflect.Indirect(reflect.ValueOf(target))
	services := value.FieldByName("Services")
	if !services.IsValid() {
		return nil
	}

	rpcClientType := reflect.TypeFor[zrpc.RpcClientConf]()
	servicesType := services.Type()
	for i := range services.NumField() {
		clientValue := services.Field(i)
		if clientValue.Type() != rpcClientType {
			continue
		}

		client := clientValue.Interface().(zrpc.RpcClientConf)
		if _, err := client.BuildTarget(); err != nil {
			return fmt.Errorf("services.%s: %w", servicesType.Field(i).Name, err)
		}
	}

	return nil
}
