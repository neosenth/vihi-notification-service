package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all service configuration
type Config struct {
	Service  ServiceConfig
	Database DatabaseConfig
	Redis    RedisConfig
	NATS     NATSConfig
	FCM      FCMConfig
	User     UserServiceConfig
	Feed     FeedServiceConfig
	Gig      GigServiceConfig
	Features FeatureFlags
}

// ServiceConfig holds server settings
type ServiceConfig struct {
	Name              string
	Host              string
	Port              int
	Environment       string
	LogLevel          string
	ServiceName       string
	PublicEndpoints   map[string]bool // No auth required (e.g. health is HTTP, not Connect)
	InternalEndpoints map[string]bool // Service-to-service only RPCs
	EnableReflection  bool
	// PushWorkerCount is the number of goroutines that send FCM push notifications (default 10)
	PushWorkerCount int
	// PushQueueSize is the buffer size of the push gig queue (default 256)
	PushQueueSize int
}

// DatabaseConfig holds PostgreSQL/TimescaleDB settings
type DatabaseConfig struct {
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	SSLMode         string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

// RedisConfig holds Redis settings (standalone or sentinel)
type RedisConfig struct {
	Mode             string // "standalone" or "sentinel"
	Host             string
	Port             int
	addr             string // REDIS_ADDR for standalone (host:port), used by Addr()
	Password         string
	SentinelPassword string
	SentinelAddrs    []string
	MasterName       string
	KeyPrefix        string
	DB               int
	PoolSize         int
	MinIdleConns     int
}

// NATSConfig holds NATS settings
type NATSConfig struct {
	Servers   []string
	AuthToken string
	Durable   string
	Subjects  NATSSubjects
}

// NATSSubjects defines the NATS subjects to consume
type NATSSubjects struct {
	InteractionEvents  string // Like/comment/share (CloudEvents)
	UserEvents         string // User events: follow, etc.
	VideoEvents        string // Video lifecycle: processed, etc.
	ChatEvents         string // Chat events: message, reactions, etc.
	GigEvents          string // Gig/gig events: quote placed, accepted, hired, etc.
	ContentEvents      string // Content lifecycle: published, updated, etc.
	VerificationEvents string // Verification status events
}

// UserServiceConfig holds InternalUserService connection settings.
type UserServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type FeedServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type GigServiceConfig struct {
	URL     string
	Timeout time.Duration
}

type FeatureFlags struct {
	NewPostNotificationsEnabled            bool
	NewPostNotificationsEnableInterestLane bool
}

// FCMConfig holds Firebase Cloud Messaging settings
type FCMConfig struct {
	ProjectID   string
	Credentials string // Path to service account JSON
	Enabled     bool
}

// Load loads configuration from environment variables
func Load() (*Config, error) {
	cfg := &Config{
		Service: ServiceConfig{
			Name:              getEnvOrDefault("SERVICE_NAME", "vihi-notification-service"),
			Host:              getEnvOrDefault("SERVICE_HOST", "0.0.0.0"),
			Port:              getEnvAsIntOrDefault("SERVICE_PORT", 8008),
			Environment:       getEnvOrDefault("ENVIRONMENT", "development"),
			LogLevel:          getEnvOrDefault("LOG_LEVEL", "info"),
			ServiceName:       getEnvOrDefault("SERVICE_NAME", "notification-service"),
			PublicEndpoints:   make(map[string]bool), // No public Connect RPCs; /health, /ready are HTTP
			InternalEndpoints: make(map[string]bool),
			EnableReflection:  getEnvAsBoolOrDefault("SERVICE_ENABLE_REFLECTION", true),
			PushWorkerCount:   getEnvAsIntOrDefault("PUSH_WORKER_COUNT", 10),
			PushQueueSize:     getEnvAsIntOrDefault("PUSH_QUEUE_SIZE", 256),
		},
		Database: DatabaseConfig{
			Host:            getEnvOrDefault("DB_HOST", "localhost"),
			Port:            getEnvAsIntOrDefault("DB_PORT", 5432),
			User:            getEnvOrDefault("DB_USER", "vihi"),
			Password:        getEnvOrDefault("DB_PASSWORD", "vihi"),
			Database:        getEnvOrDefault("DB_NAME", "vihi_notification_db"),
			SSLMode:         getEnvOrDefault("DB_SSLMODE", "disable"),
			MaxOpenConns:    getEnvAsIntOrDefault("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvAsIntOrDefault("DB_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvAsDurationOrDefault("DB_CONN_MAX_LIFETIME", 5*time.Minute),
		},
		Redis: loadRedisConfig(),
		NATS: NATSConfig{
			Servers:   getEnvAsSlice("NATS_SERVERS", []string{"nats://localhost:4222"}, ","),
			AuthToken: getEnvOrDefault("NATS_AUTH_TOKEN", ""),
			Durable:   getEnvOrDefault("NATS_DURABLE", "notification-service"),
			Subjects: NATSSubjects{
				InteractionEvents:  getEnvOrDefault("NATS_SUBJECT_INTERACTION_EVENTS", "vihi.interaction.engagement.events.v1"),
				UserEvents:         getEnvOrDefault("NATS_SUBJECT_USER_EVENTS", "vihi.user.events.v1"),
				VideoEvents:        getEnvOrDefault("NATS_SUBJECT_VIDEO_EVENTS", "vihi.video.processing.events.v1"),
				ChatEvents:         getEnvOrDefault("NATS_SUBJECT_CHAT_EVENTS", "vihi.chat.events.v1"),
				GigEvents:          getEnvOrDefault("NATS_SUBJECT_GIG_EVENTS", "vihi.gig.events.v1"),
				ContentEvents:      getEnvOrDefault("NATS_SUBJECT_CONTENT_EVENTS", "vihi.content.events.v1"),
				VerificationEvents: getEnvOrDefault("NATS_SUBJECT_VERIFICATION_EVENTS", "vihi.verification.events.v1"),
			},
		},
		FCM: FCMConfig{
			Credentials: getEnvOrDefault("FCM_CREDENTIALS", ""),
			Enabled:     getEnvAsBoolOrDefault("FCM_ENABLED", false),
		},
		User: UserServiceConfig{
			URL:     getEnvOrDefault("USER_SERVICE_URL", "http://localhost:8001"),
			Timeout: getEnvAsDurationOrDefault("USER_SERVICE_TIMEOUT", 5*time.Second),
		},
		Feed: FeedServiceConfig{
			URL:     getEnvOrDefault("FEED_SERVICE_URL", "http://localhost:8003"),
			Timeout: getEnvAsDurationOrDefault("FEED_SERVICE_TIMEOUT", 5*time.Second),
		},
		Gig: GigServiceConfig{
			URL:     getEnvOrDefault("GIG_SERVICE_URL", "http://localhost:8004"),
			Timeout: getEnvAsDurationOrDefault("GIG_SERVICE_TIMEOUT", 5*time.Second),
		},
		Features: FeatureFlags{
			NewPostNotificationsEnabled:            getEnvAsBoolOrDefault("NEW_POST_NOTIFICATIONS_ENABLED", false),
			NewPostNotificationsEnableInterestLane: getEnvAsBoolOrDefault("NEW_POST_NOTIFICATIONS_ENABLE_INTEREST_LANE", false),
		},
	}

	// Project ID is always read from the credentials JSON file (no FCM_PROJECT_ID env)
	if cfg.FCM.Credentials != "" {
		projectID, err := readProjectIDFromCredentialsFile(cfg.FCM.Credentials)
		if err != nil {
			return nil, fmt.Errorf("FCM: reading project_id from credentials file: %w", err)
		}
		cfg.FCM.ProjectID = projectID
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Database.Host == "" {
		return fmt.Errorf("database host is required")
	}
	if c.Database.Database == "" {
		return fmt.Errorf("database name is required")
	}
	if c.FCM.Enabled && c.FCM.ProjectID == "" {
		return fmt.Errorf("FCM project ID is required when FCM is enabled")
	}
	if c.Redis.Mode == "sentinel" && len(c.Redis.SentinelAddrs) == 0 {
		return fmt.Errorf("REDIS_SENTINEL_ADDRS is required when REDIS_MODE=sentinel")
	}
	if len(c.NATS.Servers) == 0 {
		return fmt.Errorf("NATS_SERVERS is required")
	}
	if strings.TrimSpace(c.NATS.AuthToken) == "" {
		return fmt.Errorf("NATS_AUTH_TOKEN is required")
	}
	for i, b := range c.NATS.Servers {
		if strings.TrimSpace(b) == "" {
			return fmt.Errorf("NATS_SERVERS contains empty broker at index %d", i)
		}
	}
	if c.Service.PushWorkerCount < 1 || c.Service.PushWorkerCount > 100 {
		return fmt.Errorf("PUSH_WORKER_COUNT must be between 1 and 100, got %d", c.Service.PushWorkerCount)
	}
	if c.Service.PushQueueSize < 1 || c.Service.PushQueueSize > 10000 {
		return fmt.Errorf("PUSH_QUEUE_SIZE must be between 1 and 10000, got %d", c.Service.PushQueueSize)
	}
	if err := validateUpstreamServiceURL("USER_SERVICE_URL", c.User.URL); err != nil {
		return err
	}
	if c.User.Timeout <= 0 {
		return fmt.Errorf("USER_SERVICE_TIMEOUT must be positive")
	}
	if err := validateUpstreamServiceURL("FEED_SERVICE_URL", c.Feed.URL); err != nil {
		return err
	}
	if c.Feed.Timeout <= 0 {
		return fmt.Errorf("FEED_SERVICE_TIMEOUT must be positive")
	}
	if err := validateUpstreamServiceURL("GIG_SERVICE_URL", c.Gig.URL); err != nil {
		return err
	}
	if c.Gig.Timeout <= 0 {
		return fmt.Errorf("GIG_SERVICE_TIMEOUT must be positive")
	}
	return nil
}

func validateUpstreamServiceURL(envKey, raw string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("%s is required", envKey)
	}
	parsed, err := url.ParseRequestURI(raw)
	if err != nil {
		return fmt.Errorf("%s must be a valid URL: %w", envKey, err)
	}
	if _, inCluster := os.LookupEnv("KUBERNETES_SERVICE_HOST"); inCluster {
		if explicit, set := os.LookupEnv(envKey); !set || strings.TrimSpace(explicit) == "" {
			return fmt.Errorf("%s must be explicitly set when running in Kubernetes", envKey)
		}
		if isLoopbackHost(parsed.Hostname()) {
			return fmt.Errorf("%s cannot use a loopback host when running in Kubernetes", envKey)
		}
	}
	return nil
}

func isLoopbackHost(host string) bool {
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "localhost") {
		return true
	}
	ip := net.ParseIP(trimmed)
	return ip != nil && ip.IsLoopback()
}

// DatabaseDSN returns the PostgreSQL connection string
func (c *DatabaseConfig) DSN() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		c.Host, c.Port, c.User, c.Password, c.Database, c.SSLMode,
	)
}

// Addr returns the Redis address (host:port for standalone)
func (c *RedisConfig) Addr() string {
	if c.addr != "" {
		return c.addr
	}
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

// loadRedisConfig loads Redis config with support for standalone and sentinel
func loadRedisConfig() RedisConfig {
	mode := getEnvOrDefault("REDIS_MODE", "standalone")
	addr := getEnvOrDefault("REDIS_ADDR", "")
	host := getEnvOrDefault("REDIS_HOST", "localhost")
	port := getEnvAsIntOrDefault("REDIS_PORT", 6379)
	if addr == "" {
		addr = fmt.Sprintf("%s:%d", host, port)
	}
	sentinelAddrsStr := getEnvOrDefault("REDIS_SENTINEL_ADDRS", "")
	var sentinelAddrs []string
	if sentinelAddrsStr != "" {
		for _, a := range strings.Split(sentinelAddrsStr, ",") {
			if t := strings.TrimSpace(a); t != "" {
				sentinelAddrs = append(sentinelAddrs, t)
			}
		}
	}
	return RedisConfig{
		Mode:             mode,
		Host:             host,
		Port:             port,
		addr:             addr,
		Password:         getEnvOrDefault("REDIS_PASSWORD", ""),
		SentinelPassword: getEnvOrDefault("REDIS_SENTINEL_PASSWORD", ""),
		SentinelAddrs:    sentinelAddrs,
		MasterName:       getEnvOrDefault("REDIS_MASTER_NAME", "mymaster"),
		KeyPrefix:        getEnvOrDefault("REDIS_KEY_PREFIX", "notification-service"),
		DB:               getEnvAsIntOrDefault("REDIS_DB", 0),
		PoolSize:         getEnvAsIntOrDefault("REDIS_POOL_SIZE", 10),
		MinIdleConns:     getEnvAsIntOrDefault("REDIS_MIN_IDLE_CONNS", 2),
	}
}

// Helper functions

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func getEnvAsIntOrDefault(key string, defaultValue int) int {
	if value := os.Getenv(key); value != "" {
		if intValue, err := strconv.Atoi(value); err == nil {
			return intValue
		}
	}
	return defaultValue
}

func getEnvAsBoolOrDefault(key string, defaultValue bool) bool {
	if value := os.Getenv(key); value != "" {
		if boolValue, err := strconv.ParseBool(value); err == nil {
			return boolValue
		}
	}
	return defaultValue
}

func getEnvAsDurationOrDefault(key string, defaultValue time.Duration) time.Duration {
	if value := os.Getenv(key); value != "" {
		if duration, err := time.ParseDuration(value); err == nil {
			return duration
		}
	}
	return defaultValue
}

// getEnvAsSlice returns a slice from env split by sep; trims and drops empty entries. Uses default when env is empty.
func getEnvAsSlice(key string, defaultSlice []string, sep string) []string {
	value := os.Getenv(key)
	if value == "" {
		return defaultSlice
	}
	var out []string
	for _, s := range strings.Split(value, sep) {
		if t := strings.TrimSpace(s); t != "" {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return defaultSlice
	}
	return out
}

// fcmCredentialsShape is used only to read project_id from the service account JSON (do not log).
type fcmCredentialsShape struct {
	ProjectID string `json:"project_id"`
}

// readProjectIDFromCredentialsFile reads the Google service account JSON file and returns project_id.
func readProjectIDFromCredentialsFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var shape fcmCredentialsShape
	if err := json.Unmarshal(data, &shape); err != nil {
		return "", fmt.Errorf("invalid JSON: %w", err)
	}
	if shape.ProjectID == "" {
		return "", fmt.Errorf("missing project_id in credentials file")
	}
	return shape.ProjectID, nil
}
