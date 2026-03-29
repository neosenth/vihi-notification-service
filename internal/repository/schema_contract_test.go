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
	cutover := mustReadFile(t, filepath.Join(root, "migrations", "000003_immutable_notifications_cut.up.sql"))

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
	if strings.Contains(cutover, "CREATE UNIQUE INDEX IF NOT EXISTS uq_notifications_user_type_source_event") {
		t.Fatalf("cutover migration must not recreate the old hypertable-unsafe unique index")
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
