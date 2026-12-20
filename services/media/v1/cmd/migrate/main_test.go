package main

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zeromicro/go-zero/core/conf"
)

func TestMigrateConfigLoadsWithoutObjectStoreEnv(t *testing.T) {
	t.Run("local config", func(t *testing.T) {
		t.Setenv("CORDIS_MEDIA_DB_DSN", "postgres://cordis:test@127.0.0.1:5432/media?sslmode=disable")
		cfg := new(migrateConfig)
		require.NoError(t, conf.LoadConfig(filepath.Join("..", "..", "etc", "config.yaml"), cfg, conf.UseEnv()))
		require.Equal(t, "postgres://cordis:test@127.0.0.1:5432/media?sslmode=disable", cfg.Database.DataSource)
	})

	t.Run("compose config", func(t *testing.T) {
		t.Setenv("CORDIS_DATABASE_DSN", "postgres://cordis:test@postgres:5432/cordis?sslmode=disable")
		cfg := new(migrateConfig)
		require.NoError(t, conf.LoadConfig(filepath.Join("..", "..", "..", "..", "..", "deploy", "compose", "config", "media.yaml"), cfg, conf.UseEnv()))
		require.Equal(t, "postgres://cordis:test@postgres:5432/cordis?sslmode=disable", cfg.Database.DataSource)
	})
}
