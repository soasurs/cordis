package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

func TestLoadRelayConfigs(t *testing.T) {
	t.Run("local", func(t *testing.T) {
		var cfg Config
		require.NoError(t, conf.LoadConfig(filepath.Join("..", "..", "etc", "relay.yaml"), &cfg, conf.UseEnv()))
		require.Equal(t, "0.0.0.0:6072", cfg.ProbeServer.ListenOn)
		require.Equal(t, "cordis.guild.events.v1", cfg.Kafka.Topic)
		require.Positive(t, cfg.Relay.Workers)
	})

	t.Run("compose", func(t *testing.T) {
		t.Setenv("CORDIS_DATABASE_DSN", "postgres://cordis:test@postgres:5432/cordis?sslmode=disable")
		var cfg Config
		require.NoError(t, conf.LoadConfig(filepath.Join("..", "..", "..", "..", "..", "deploy", "compose", "config", "guild-relay.yaml"), &cfg, conf.UseEnv()))
		require.Equal(t, "0.0.0.0:6072", cfg.ProbeServer.ListenOn)
		require.Equal(t, "postgres://cordis:test@postgres:5432/cordis?sslmode=disable", cfg.Database.DataSource)
		require.Equal(t, "cordis.guild.events.v1", cfg.Kafka.Topic)
		require.Positive(t, cfg.Relay.Workers)
	})

	t.Run("minimal without optional sections", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "relay.yaml")
		data := []byte(`name: guild-outbox-relay
database:
  dataSource: postgres://cordis:test@127.0.0.1:5432/cordis?sslmode=disable
kafka:
  seeds:
    - 127.0.0.1:9092
relay:
  workers: 1
`)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		var cfg Config
		require.NoError(t, conf.LoadConfig(path, &cfg, conf.UseEnv()))
		require.Empty(t, cfg.ProbeServer.ListenOn)
		require.Equal(t, "cordis.guild.events.v1", cfg.Kafka.Topic)
		require.Equal(t, 1, cfg.Relay.Workers)
	})
}
