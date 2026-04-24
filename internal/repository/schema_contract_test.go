package repository

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestNotificationMigrationsUsePlainPostgresInboxSchema(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..")
	initial := mustReadFile(t, filepath.Join(root, "migrations", "000001_init.up.sql"))

	if strings.Contains(initial, "timescaledb") {
		t.Fatalf("initial migration should not depend on timescaledb")
	}
	if strings.Contains(initial, "notification_threads") || strings.Contains(initial, "notification_events") {
		t.Fatalf("initial migration should not recreate legacy notification projection tables")
	}
	if !strings.Contains(initial, "source_event_id TEXT NOT NULL") {
		t.Fatalf("initial migration must create source_event_id")
	}
	if !strings.Contains(initial, "CREATE UNIQUE INDEX uq_notifications_user_type_source_event") {
		t.Fatalf("initial migration must enforce immutable notification idempotency")
	}
	if strings.Contains(initial, "CREATE UNIQUE INDEX IF NOT EXISTS uq_notifications_user_type_source_event") {
		t.Fatalf("initial migration must not recreate the old hypertable-unsafe unique index")
	}
	if !strings.Contains(initial, "CREATE TABLE IF NOT EXISTS notification_feed_items") {
		t.Fatalf("initial migration must create grouped feed projection table")
	}
	if !strings.Contains(initial, "new_post_notifications BOOLEAN NOT NULL DEFAULT TRUE") {
		t.Fatalf("initial migration must include new post notification preference")
	}
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()

	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(content)
}
