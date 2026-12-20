//go:build integration

package store

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/soasurs/cordis/internal/testkit"
	"github.com/soasurs/cordis/pkg/database"
	"github.com/soasurs/cordis/pkg/migration"
	messagemigrations "github.com/soasurs/cordis/services/message/v1/db/migrations"
)

func TestSQLStoreWithPostgres(t *testing.T) {
	postgres := testkit.StartPostgres(t)
	migrationDB, err := database.NewPostgres(database.Config{DataSource: postgres.DSN})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, migrationDB.Close()) })
	db, err := database.NewPostgresPool(t.Context(), database.Config{DataSource: postgres.DSN})
	require.NoError(t, err)
	t.Cleanup(db.Close)
	require.NoError(t, migration.Apply(t.Context(), migrationDB, messagemigrations.Files))

	store := New(db)
	t.Run("create and get", func(t *testing.T) { testCreateAndGetMessage(t, store) })
	t.Run("list pagination", func(t *testing.T) { testListMessages(t, store) })
	t.Run("update", func(t *testing.T) { testUpdateMessage(t, store) })
	t.Run("delete", func(t *testing.T) { testDeleteMessage(t, store) })
	t.Run("mentions", func(t *testing.T) { testMessageMentions(t, store) })
	t.Run("idempotency", func(t *testing.T) { testMessageIdempotency(t, store) })
	t.Run("transact rollback", func(t *testing.T) { testTransactRollback(t, store) })
	t.Run("constraint enforcement", func(t *testing.T) { testConstraintEnforcement(t, store) })
	t.Run("dm channels", func(t *testing.T) { testDmChannels(t, store) })
	t.Run("read states", func(t *testing.T) { testReadStates(t, store) })
	t.Run("reactions", func(t *testing.T) { testMessageReactions(t, store) })
	t.Run("pins", func(t *testing.T) { testPinnedMessages(t, store) })
	t.Run("notification settings", func(t *testing.T) { testNotificationSettings(t, store) })
	t.Run("outbox", func(t *testing.T) { testOutbox(t, store, db) })
	t.Run("phase 3", func(t *testing.T) { testMessagePhase3(t, store) })
	t.Run("push tokens", func(t *testing.T) { testPushTokens(t, store) })
}
