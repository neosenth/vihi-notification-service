package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-notification-service/internal/consumer"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	feedservice "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/service"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
)

func main() {
	var (
		quoteIDRaw        = flag.String("quote-id", "", "quote UUID to reconcile")
		gigIDRaw          = flag.String("gig-id", "", "gig UUID to reconcile")
		conversationIDRaw = flag.String("conversation-id", "", "conversation UUID to reconcile")
		workflowIDRaw     = flag.String("workflow-id", "", "workflow instance UUID to reconcile")
		projectionKeyRaw  = flag.String("projection-key", "", "smart projection key to reconcile")
		fromRaw           = flag.String("from", "", "UTC RFC3339 lower bound")
		toRaw             = flag.String("to", "", "UTC RFC3339 upper bound")
		recentRaw         = flag.String("recent", "", "relative lookback window such as 30m or 4h")
		limit             = flag.Int("limit", 250, "maximum quotes to reconcile")
		timeoutRaw        = flag.Duration("timeout", 2*time.Minute, "overall reconciliation timeout")
	)
	flag.Parse()

	filter := consumer.GigQuoteProjectionFilter{
		QuoteID:        mustParseOptionalUUID("quote-id", *quoteIDRaw),
		GigID:          mustParseOptionalUUID("gig-id", *gigIDRaw),
		ConversationID: mustParseOptionalUUID("conversation-id", *conversationIDRaw),
		From:           mustParseOptionalTime("from", *fromRaw),
		To:             mustParseOptionalTime("to", *toRaw),
		Limit:          *limit,
	}
	if strings.TrimSpace(*recentRaw) != "" {
		if !filter.From.IsZero() {
			log.Fatalf("use either -from or -recent, not both")
		}
		window, err := time.ParseDuration(strings.TrimSpace(*recentRaw))
		if err != nil {
			log.Fatalf("invalid -recent: %v", err)
		}
		filter.From = time.Now().UTC().Add(-window)
	}

	notificationDB, err := sqlx.Connect("postgres", notificationDSNFromEnv())
	if err != nil {
		log.Fatalf("connect notification db: %v", err)
	}
	defer notificationDB.Close()

	gigDB, err := sqlx.Connect("postgres", gigSourceDSNFromEnv())
	if err != nil {
		log.Fatalf("connect gig source db: %v", err)
	}
	defer gigDB.Close()

	threadRepo := notificationsrepo.NewThreadRepository(notificationDB)
	feedSvc := feedservice.NewFeedService(threadRepo, nil)
	var userSvc *userclient.Client
	if userURL := strings.TrimSpace(os.Getenv("USER_SERVICE_URL")); userURL != "" {
		userSvc = userclient.NewClient(userURL, envDuration("USER_SERVICE_TIMEOUT", 5*time.Second))
	}

	reconciler := consumer.NewProjectionReconciler(
		consumer.NewGigProjectionSQLSource(gigDB),
		feedSvc,
		userSvc,
	)
	smartFilter := consumer.ChatSmartProjectionFilter{
		GigID:              filter.GigID,
		ConversationID:     filter.ConversationID,
		WorkflowInstanceID: mustParseOptionalUUID("workflow-id", *workflowIDRaw),
		ProjectionKey:      strings.TrimSpace(*projectionKeyRaw),
		From:               filter.From,
		To:                 filter.To,
		Limit:              filter.Limit,
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeoutRaw)
	defer cancel()

	result, err := reconciler.ReconcileGigQuoteThreads(ctx, filter)
	if err != nil {
		log.Fatalf("reconcile gig quote threads: %v", err)
	}
	log.Printf(
		"reconciled gig_quote_threads matched=%d upserts=%d deletes=%d",
		result.MatchedQuotes,
		result.Upserts,
		result.Deletes,
	)

	if chatSourceConfigured() {
		chatDB, err := sqlx.Connect("postgres", chatSourceDSNFromEnv())
		if err != nil {
			log.Fatalf("connect chat source db: %v", err)
		}
		defer chatDB.Close()

		chatReconciler := consumer.NewChatProjectionReconciler(
			consumer.NewChatProjectionSQLSource(chatDB),
			feedSvc,
			userSvc,
		)
		smartResult, err := chatReconciler.ReconcileSmartGigThreads(ctx, smartFilter)
		if err != nil {
			log.Fatalf("reconcile smart gig threads: %v", err)
		}
		log.Printf(
			"reconciled smart_gig_threads matched=%d upserts=%d deletes=%d",
			smartResult.MatchedQuotes,
			smartResult.Upserts,
			smartResult.Deletes,
		)
	} else if smartFilter.WorkflowInstanceID != uuid.Nil || smartFilter.ProjectionKey != "" {
		log.Fatalf("chat source database is required when reconciling workflow or smart projection targets")
	} else {
		log.Printf("chat source database not configured; skipping smart_gig thread reconciliation")
	}
}

func notificationDSNFromEnv() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		envString("DB_HOST", "localhost"),
		envInt("DB_PORT", 5432),
		envString("DB_USER", "vihi"),
		envString("DB_PASSWORD", "vihi"),
		envString("DB_NAME", "vihi_notification_db"),
		envString("DB_SSLMODE", "disable"),
	)
}

func gigSourceDSNFromEnv() string {
	if dsn := strings.TrimSpace(os.Getenv("GIG_SOURCE_DSN")); dsn != "" {
		return dsn
	}
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		requiredEnv("GIG_DB_HOST"),
		envInt("GIG_DB_PORT", 5432),
		requiredEnv("GIG_DB_USER"),
		envString("GIG_DB_PASSWORD", ""),
		requiredEnv("GIG_DB_NAME"),
		envString("GIG_DB_SSLMODE", "disable"),
	)
}

func chatSourceConfigured() bool {
	if strings.TrimSpace(os.Getenv("CHAT_SOURCE_DSN")) != "" {
		return true
	}
	return strings.TrimSpace(os.Getenv("CHAT_DB_HOST")) != "" &&
		strings.TrimSpace(os.Getenv("CHAT_DB_USER")) != "" &&
		strings.TrimSpace(os.Getenv("CHAT_DB_NAME")) != ""
}

func chatSourceDSNFromEnv() string {
	if dsn := strings.TrimSpace(os.Getenv("CHAT_SOURCE_DSN")); dsn != "" {
		return dsn
	}
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		requiredEnv("CHAT_DB_HOST"),
		envInt("CHAT_DB_PORT", 5432),
		requiredEnv("CHAT_DB_USER"),
		envString("CHAT_DB_PASSWORD", ""),
		requiredEnv("CHAT_DB_NAME"),
		envString("CHAT_DB_SSLMODE", "disable"),
	)
}

func requiredEnv(key string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		log.Fatalf("%s is required", key)
	}
	return value
}

func envString(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}
	return parsed
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		log.Fatalf("invalid %s: %v", key, err)
	}
	return parsed
}

func mustParseOptionalUUID(name, raw string) uuid.UUID {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return uuid.Nil
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		log.Fatalf("invalid %s: %v", name, err)
	}
	return parsed
}

func mustParseOptionalTime(name, raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		log.Fatalf("invalid %s: %v", name, err)
	}
	return parsed.UTC()
}
