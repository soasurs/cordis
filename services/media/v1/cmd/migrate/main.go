package main

import (
	"context"
	"flag"

	"github.com/zeromicro/go-zero/core/conf"

	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/migration"
	mediamigrations "github.com/soasurs/cordis/services/media/v1/db/migrations"
)

type migrateConfig struct {
	Database database.Config
}

var configPath = flag.String("c", "etc/config.yaml", "config file of service")

func main() {
	flag.Parse()

	cfg := new(migrateConfig)
	if err := conf.LoadConfig(*configPath, cfg, conf.UseEnv()); err != nil {
		panic(err)
	}

	db, err := database.NewPostgres(cfg.Database)
	if err != nil {
		panic(err)
	}
	defer db.Close()

	if err := migration.ApplyNamed(context.Background(), db, "media", mediamigrations.Files); err != nil {
		panic(err)
	}
}
