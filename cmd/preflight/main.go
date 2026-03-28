package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

type checkResult struct {
	Name string
	Err  error
}

type streamExpectation struct {
	Stream  string
	Subject string
}

type consumerExpectation struct {
	Stream  string
	Durable string
	Subject string
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := sqlx.Connect("postgres", cfg.Database.DSN())
	if err != nil {
		log.Fatalf("connect db: %v", err)
	}
	defer db.Close()

	redisClient := connectRedis(cfg.Redis)
	defer redisClient.Close()

	nc, err := nats.Connect(strings.Join(cfg.NATS.Servers, ","), nats.Token(cfg.NATS.AuthToken), nats.Name("notification-service-preflight"), nats.Timeout(5*time.Second))
	if err != nil {
		log.Fatalf("connect nats: %v", err)
	}
	defer nc.Drain()

	js, err := nc.JetStream()
	if err != nil {
		log.Fatalf("jetstream: %v", err)
	}

	checks := []checkResult{
		runCheck(ctx, "database", db.PingContext),
		runCheck(ctx, "database-extensions", func(context.Context) error {
			return requireExtensions(ctx, db, []string{"pgcrypto", "timescaledb"})
		}),
		runCheck(ctx, "migrations", func(context.Context) error {
			return checkMigrationVersion(ctx, db, migrationsDir())
		}),
		runCheck(ctx, "redis", func(context.Context) error {
			return redisClient.Ping(ctx).Err()
		}),
		runCheck(ctx, "user-service", func(context.Context) error {
			return checkHTTPReady(ctx, cfg.User.URL)
		}),
		runCheck(ctx, "gig-service", func(context.Context) error {
			return checkHTTPReady(ctx, cfg.Gig.URL)
		}),
		runCheck(ctx, "nats-interaction-events", func(context.Context) error {
			return requireStreamSubject(js, streamExpectation{Stream: "INTERACTION_EVENTS", Subject: cfg.NATS.Subjects.InteractionEvents})
		}),
		runCheck(ctx, "nats-video-events", func(context.Context) error {
			return requireStreamSubject(js, streamExpectation{Stream: "VIDEO_EVENTS", Subject: cfg.NATS.Subjects.VideoEvents})
		}),
		runCheck(ctx, "nats-user-events", func(context.Context) error {
			return requireStreamSubject(js, streamExpectation{Stream: "USER_CHAT_EVENTS", Subject: cfg.NATS.Subjects.UserEvents})
		}),
		runCheck(ctx, "nats-chat-events", func(context.Context) error {
			return requireStreamSubject(js, streamExpectation{Stream: "USER_CHAT_EVENTS", Subject: cfg.NATS.Subjects.ChatEvents})
		}),
		runCheck(ctx, "nats-gig-events", func(context.Context) error {
			return requireStreamSubject(js, streamExpectation{Stream: "GIG_SHARE_EVENTS", Subject: cfg.NATS.Subjects.GigEvents})
		}),
		runCheck(ctx, "consumer-interaction-events", func(context.Context) error {
			return requireConsumer(js, consumerExpectation{Stream: "INTERACTION_EVENTS", Durable: cfg.NATS.Durable, Subject: cfg.NATS.Subjects.InteractionEvents})
		}),
		runCheck(ctx, "consumer-video-events", func(context.Context) error {
			return requireConsumer(js, consumerExpectation{Stream: "VIDEO_EVENTS", Durable: cfg.NATS.Durable, Subject: cfg.NATS.Subjects.VideoEvents})
		}),
		runCheck(ctx, "consumer-user-events", func(context.Context) error {
			return requireConsumer(js, consumerExpectation{Stream: "USER_CHAT_EVENTS", Durable: "notification-service-user", Subject: cfg.NATS.Subjects.UserEvents})
		}),
		runCheck(ctx, "consumer-chat-events", func(context.Context) error {
			return requireConsumer(js, consumerExpectation{Stream: "USER_CHAT_EVENTS", Durable: "notification-service-chat", Subject: cfg.NATS.Subjects.ChatEvents})
		}),
		runCheck(ctx, "consumer-gig-events", func(context.Context) error {
			return requireConsumer(js, consumerExpectation{Stream: "GIG_SHARE_EVENTS", Durable: "notification-service-gig", Subject: cfg.NATS.Subjects.GigEvents})
		}),
	}

	if report(checks) {
		os.Exit(1)
	}
}

func runCheck(ctx context.Context, name string, fn func(context.Context) error) checkResult {
	return checkResult{Name: name, Err: fn(ctx)}
}

func report(checks []checkResult) bool {
	failed := false
	for _, check := range checks {
		if check.Err != nil {
			failed = true
			log.Printf("FAIL %s: %v", check.Name, check.Err)
			continue
		}
		log.Printf("OK   %s", check.Name)
	}
	return failed
}

func connectRedis(cfg config.RedisConfig) redis.UniversalClient {
	if strings.EqualFold(cfg.Mode, "sentinel") {
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       cfg.MasterName,
			SentinelAddrs:    cfg.SentinelAddrs,
			Password:         cfg.Password,
			SentinelPassword: cfg.SentinelPassword,
			DB:               cfg.DB,
			PoolSize:         cfg.PoolSize,
			MinIdleConns:     cfg.MinIdleConns,
		})
	}
	return redis.NewClient(&redis.Options{
		Addr:         cfg.Addr(),
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
	})
}

func checkHTTPReady(ctx context.Context, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/ready", nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func requireExtensions(ctx context.Context, db *sqlx.DB, expected []string) error {
	rows, err := db.QueryxContext(ctx, "SELECT extname FROM pg_extension")
	if err != nil {
		return err
	}
	defer rows.Close()
	found := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		found[name] = true
	}
	for _, extension := range expected {
		if !found[extension] {
			return fmt.Errorf("missing extension %s", extension)
		}
	}
	return nil
}

func checkMigrationVersion(ctx context.Context, db *sqlx.DB, dir string) error {
	latest, err := latestMigrationVersion(dir)
	if err != nil {
		return err
	}
	var version int64
	var dirty bool
	err = db.QueryRowContext(ctx, "SELECT version, dirty FROM schema_migrations LIMIT 1").Scan(&version, &dirty)
	if err != nil {
		if err == sql.ErrNoRows {
			return fmt.Errorf("schema_migrations is empty")
		}
		return err
	}
	if dirty {
		return fmt.Errorf("schema_migrations is dirty at version %d", version)
	}
	if version != latest {
		return fmt.Errorf("schema_migrations version %d does not match latest migration %d", version, latest)
	}
	return nil
}

func latestMigrationVersion(dir string) (int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	re := regexp.MustCompile(`^(\d+)`)
	var latest int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		match := re.FindStringSubmatch(entry.Name())
		if len(match) < 2 {
			continue
		}
		version, err := strconv.ParseInt(match[1], 10, 64)
		if err != nil {
			return 0, err
		}
		if version > latest {
			latest = version
		}
	}
	if latest == 0 {
		return 0, fmt.Errorf("no migration files found in %s", dir)
	}
	return latest, nil
}

func migrationsDir() string {
	if dir := strings.TrimSpace(os.Getenv("MIGRATIONS_DIR")); dir != "" {
		return dir
	}
	return filepath.Join("migrations")
}

func requireStreamSubject(js nats.JetStreamContext, expected streamExpectation) error {
	info, err := js.StreamInfo(expected.Stream)
	if err != nil {
		return err
	}
	for _, subject := range info.Config.Subjects {
		if subject == expected.Subject {
			return nil
		}
	}
	return fmt.Errorf("stream %s does not include subject %s", expected.Stream, expected.Subject)
}

func requireConsumer(js nats.JetStreamContext, expected consumerExpectation) error {
	info, err := js.ConsumerInfo(expected.Stream, expected.Durable)
	if err != nil {
		return err
	}
	if info.Config.FilterSubject != expected.Subject {
		return fmt.Errorf("consumer %s filter subject %s does not match expected %s", expected.Durable, info.Config.FilterSubject, expected.Subject)
	}
	return nil
}
