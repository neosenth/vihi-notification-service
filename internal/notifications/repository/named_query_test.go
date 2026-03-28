package repository

import (
	"context"
	"strings"
	"testing"
)

type fakeNamedThreadExecutor struct {
	query string
	args  []any
}

func (f *fakeNamedThreadExecutor) GetContext(_ context.Context, dest any, query string, args ...any) error {
	f.query = query
	f.args = append([]any(nil), args...)
	return nil
}

func TestHasUnboundNamedParams(t *testing.T) {
	t.Run("detects unbound named parameter", func(t *testing.T) {
		if !hasUnboundNamedParams(`SELECT * FROM notification_threads WHERE user_id = :user_id`) {
			t.Fatalf("expected unbound named parameter to be detected")
		}
	})

	t.Run("ignores postgres casts and quoted literals", func(t *testing.T) {
		query := `
SELECT id::text, 'https://example.com/notify:open' AS deep_link
FROM notification_threads
WHERE user_id = $1
`
		if hasUnboundNamedParams(query) {
			t.Fatalf("expected postgres casts and quoted literals to be ignored")
		}
	})
}

func TestQueryNamedThreadBindsToDollarPlaceholders(t *testing.T) {
	exec := &fakeNamedThreadExecutor{}
	query := `
INSERT INTO notification_threads (id, user_id, aggregate_key)
VALUES (:id, :user_id, :aggregate_key)
RETURNING id::text
`
	_, err := queryNamedThread(context.Background(), exec, query, map[string]any{
		"id":            "thread-123",
		"user_id":       "user-456",
		"aggregate_key": "agg-789",
	})
	if err != nil {
		t.Fatalf("queryNamedThread returned error: %v", err)
	}
	if strings.Contains(exec.query, ":id") || strings.Contains(exec.query, ":user_id") {
		t.Fatalf("expected named placeholders to be rebound, got query %q", exec.query)
	}
	if !strings.Contains(exec.query, "$1") || !strings.Contains(exec.query, "$2") {
		t.Fatalf("expected dollar placeholders in query, got %q", exec.query)
	}
	if len(exec.args) != 3 {
		t.Fatalf("expected 3 bound args, got %d", len(exec.args))
	}
}
