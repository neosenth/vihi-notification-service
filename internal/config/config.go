package config

import (
	"fmt"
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
	Kafka    KafkaConfig
	FCM      FCMConfig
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

// RedisConfig holds Redis settings
type RedisConfig struct {
	Host         string
	Port         int
	Password     string
	DB           int
	PoolSize     int
	MinIdleConns int
}

// KafkaConfig holds Kafka settings
type KafkaConfig struct {
	Brokers       []string
	ConsumerGroup string
	Topics        KafkaTopics
}

// KafkaTopics defines the topics to consume
type KafkaTopics struct {
	InteractionEvents string // Like/comment/share (CloudEvents)
	UserEvents       string // User events: follow, etc.
	VideoEvents      string // Video lifecycle: processed, etc.
	ChatEvents       string // Chat events: message, reactions, etc.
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
		},
		Database: DatabaseConfig{
			Host:            getEnvOrDefault("DB_HOST", "localhost"),
			Port:            getEnvAsIntOrDefault("DB_PORT", 5432),
			User:            getEnvOrDefault("DB_USER", "vihi"),
			Password:        getEnvOrDefault("DB_PASSWORD", "vihi"),
			Database:        getEnvOrDefault("DB_NAME", "vihi_notification"),
			SSLMode:         getEnvOrDefault("DB_SSLMODE", "disable"),
			MaxOpenConns:    getEnvAsIntOrDefault("DB_MAX_OPEN_CONNS", 25),
			MaxIdleConns:    getEnvAsIntOrDefault("DB_MAX_IDLE_CONNS", 5),
			ConnMaxLifetime: getEnvAsDurationOrDefault("DB_CONN_MAX_LIFETIME", 5*time.Minute),
		},
		Redis: RedisConfig{
			Host:         getEnvOrDefault("REDIS_HOST", "localhost"),
			Port:         getEnvAsIntOrDefault("REDIS_PORT", 6379),
			Password:     getEnvOrDefault("REDIS_PASSWORD", ""),
			DB:           getEnvAsIntOrDefault("REDIS_DB", 0),
			PoolSize:     getEnvAsIntOrDefault("REDIS_POOL_SIZE", 10),
			MinIdleConns: getEnvAsIntOrDefault("REDIS_MIN_IDLE_CONNS", 2),
		},
		Kafka: KafkaConfig{
			Brokers:       strings.Split(getEnvOrDefault("KAFKA_BROKERS", "localhost:9092"), ","),
			ConsumerGroup: getEnvOrDefault("KAFKA_CONSUMER_GROUP", "notification-service"),
			Topics: KafkaTopics{
				InteractionEvents: getEnvOrDefault("KAFKA_TOPIC_INTERACTION_EVENTS", "vihi.interaction.engagement.events.v1"),
				UserEvents:       getEnvOrDefault("KAFKA_TOPIC_USER_EVENTS", "vihi.user.events.v1"),
				VideoEvents:      getEnvOrDefault("KAFKA_TOPIC_VIDEO_EVENTS", "vihi.video.processing.events.v1"),
				ChatEvents:       getEnvOrDefault("KAFKA_TOPIC_CHAT_EVENTS", "vihi.chat.events.v1"),
			},
		},
		FCM: FCMConfig{
			ProjectID:   getEnvOrDefault("FCM_PROJECT_ID", ""),
			Credentials: getEnvOrDefault("FCM_CREDENTIALS", ""),
			Enabled:     getEnvAsBoolOrDefault("FCM_ENABLED", false),
		},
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
	return nil
}

// DatabaseDSN returns the PostgreSQL connection string
func (c *DatabaseConfig) DSN() string {
	return fmt.Sprintf(
		"host=%s port=%d user=%s password=%s dbname=%s sslmode=%s",
		c.Host, c.Port, c.User, c.Password, c.Database, c.SSLMode,
	)
}

// RedisAddr returns the Redis address
func (c *RedisConfig) Addr() string {
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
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
