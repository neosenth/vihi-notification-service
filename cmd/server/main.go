package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/neosenth/vihi-gen-go/notification/v1/notificationv1connect"
	"github.com/neosenth/vihi-notification-service/internal/accountdeletion"
	"github.com/neosenth/vihi-notification-service/internal/config"
	"github.com/neosenth/vihi-notification-service/internal/consumer"
	"github.com/neosenth/vihi-notification-service/internal/feedclient"
	"github.com/neosenth/vihi-notification-service/internal/middleware"
	notificationhandler "github.com/neosenth/vihi-notification-service/internal/notifications/handler"
	"github.com/neosenth/vihi-notification-service/internal/repository"
	"github.com/neosenth/vihi-notification-service/internal/service"
	"github.com/neosenth/vihi-notification-service/internal/userclient"
	"github.com/neosenth/vihi-notification-service/pkg/fcm"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

func main() {
	log.Println("Starting vihi-notification-service...")

	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Failed to load configuration: %v", err)
	}

	log.Printf("Environment: %s", cfg.Service.Environment)

	// Connect to PostgreSQL/TimescaleDB
	db, err := connectDB(cfg.Database)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()
	log.Println("Connected to PostgreSQL/TimescaleDB")

	// Connect to Redis
	redisClient := connectRedis(cfg.Redis)
	defer redisClient.Close()

	// Verify Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	log.Println("Connected to Redis")

	// Initialize FCM client
	var fcmClient *fcm.Client
	if cfg.FCM.Enabled {
		fcmClient, err = fcm.NewClient(&cfg.FCM)
		if err != nil {
			log.Printf("Warning: Failed to initialize FCM client: %v", err)
		} else {
			log.Println("FCM client initialized")
		}
	}

	// Initialize repositories
	notifRepo := repository.NewNotificationRepository(db)
	feedRepo := repository.NewNotificationFeedRepository(db)
	deviceRepo := repository.NewDeviceRepository(db)
	prefsRepo := repository.NewPreferencesRepository(db)

	// Initialize service
	notifService := service.NewNotificationService(
		notifRepo,
		feedRepo,
		deviceRepo,
		prefsRepo,
		fcmClient,
		redisClient,
		cfg,
	)
	userSvc := userclient.NewClient(cfg.User.URL, cfg.User.Timeout)
	feedSvc := feedclient.NewClient(cfg.Feed.URL, cfg.Feed.Timeout)

	// Initialize NATS consumer
	eventConsumer := consumer.NewEventConsumer(&cfg.NATS, notifService, userSvc, feedSvc, redisClient, cfg.Features)
	consumerCtx, consumerCancel := context.WithCancel(context.Background())

	// Start NATS consumer
	go func() {
		if err := eventConsumer.Start(consumerCtx); err != nil && consumerCtx.Err() == nil {
			log.Printf("NATS consumer error: %v", err)
		}
	}()
	defer consumerCancel()
	defer eventConsumer.Stop()
	deletionWorkerCtx, deletionWorkerCancel := context.WithCancel(context.Background())
	defer deletionWorkerCancel()
	deletionWorker := accountdeletion.NewWorker(db, cfg.NATS.Servers, cfg.NATS.AuthToken, cfg.NATS.Subjects.UserEvents)
	if err := deletionWorker.Start(deletionWorkerCtx); err != nil {
		log.Printf("Account deletion worker disabled: %v", err)
	} else {
		defer deletionWorker.Stop()
		log.Println("Account deletion worker started")
	}

	// Initialize handler
	notifHandler := notificationhandler.NewNotificationHandler(notifService)

	// Create interceptors
	interceptors := connect.WithInterceptors(
		middleware.AuthInterceptor(cfg),
	)

	// Create Connect-RPC service path and handler
	path, connectHandler := notificationv1connect.NewNotificationServiceHandler(notifHandler, interceptors)

	// Create HTTP mux
	mux := http.NewServeMux()
	mux.Handle(path, connectHandler)

	// gRPC reflection for gateway discovery (optional, enabled by default)
	if cfg.Service.EnableReflection {
		reflector := grpcreflect.NewStaticReflector(
			notificationv1connect.NotificationServiceName,
		)
		mux.Handle(grpcreflect.NewHandlerV1(reflector))
		mux.Handle(grpcreflect.NewHandlerV1Alpha(reflector))
		log.Println("gRPC reflection enabled for", notificationv1connect.NotificationServiceName)
	}

	// Health check endpoint
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	// Ready check endpoint
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		checks := []readinessCheck{
			readyCheck("database", pingReady(r.Context(), db.PingContext)),
			readyCheck("redis", func() error {
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				defer cancel()
				return redisClient.Ping(ctx).Err()
			}),
		}
		writeReadiness(w, checks)
	})

	// Create server.
	// ReadHeaderTimeout protects against slowloris-style header drips.
	// ReadTimeout/WriteTimeout must stay disabled for long-lived streaming RPCs
	// such as StreamNotifications, otherwise the server will terminate the
	// stream around the timeout boundary and the gateway will surface it as 502.
	addr := fmt.Sprintf("%s:%d", cfg.Service.Host, cfg.Service.Port)
	server := &http.Server{
		Addr:              addr,
		Handler:           h2c.NewHandler(mux, &http2.Server{}),
		ReadHeaderTimeout: 30 * time.Second,
		ReadTimeout:       0,
		WriteTimeout:      0,
		IdleTimeout:       30 * time.Minute,
	}

	// Start server in goroutine
	go func() {
		log.Printf("Server listening on %s", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")
	consumerCancel()

	// Graceful shutdown with timeout
	ctx, cancel = context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	notifService.Shutdown()
	log.Println("Server stopped")
}

func connectDB(cfg config.DatabaseConfig) (*sqlx.DB, error) {
	// Open, not Connect: sqlx.Connect dials immediately, and on scale-to-zero that
	// means every bot that cold-starts the container wakes Postgres before anyone
	// has asked for data. database/sql pools lazily, so the first real query
	// dials. Connectivity is still proven before traffic shifts -- the
	// vihi-migrate job runs against this same database on every deploy.
	// See LAZY_DB_PLAN.md.
	db, err := sqlx.Open("postgres", cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	return db, nil
}

type readinessCheck struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail,omitempty"`
}

type readinessResponse struct {
	Status string           `json:"status"`
	Checks []readinessCheck `json:"checks"`
}

func readyCheck(name string, fn func() error) readinessCheck {
	if err := fn(); err != nil {
		return readinessCheck{Name: name, Status: "fail", Detail: err.Error()}
	}
	return readinessCheck{Name: name, Status: "ok"}
}

func pingReady(ctx context.Context, fn func(context.Context) error) func() error {
	return func() error {
		readyCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return fn(readyCtx)
	}
}

func checkHTTPDependency(ctx context.Context, baseURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/health", nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}

func writeReadiness(w http.ResponseWriter, checks []readinessCheck) {
	status := http.StatusOK
	body := readinessResponse{Status: "ok", Checks: checks}
	for _, check := range checks {
		if check.Status != "ok" {
			status = http.StatusServiceUnavailable
			body.Status = "fail"
			break
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func connectRedis(cfg config.RedisConfig) *redis.Client {
	if cfg.Mode == "sentinel" {
		opts := &redis.FailoverOptions{
			MasterName:    cfg.MasterName,
			SentinelAddrs: cfg.SentinelAddrs,
			Password:      cfg.Password,
			DB:            cfg.DB,
			PoolSize:      cfg.PoolSize,
			MinIdleConns:  cfg.MinIdleConns,
		}
		if cfg.SentinelPassword != "" {
			opts.SentinelPassword = cfg.SentinelPassword
		}
		return redis.NewFailoverClient(opts)
	}
	return redis.NewClient(&redis.Options{
		Addr:         cfg.Addr(),
		Password:     cfg.Password,
		DB:           cfg.DB,
		PoolSize:     cfg.PoolSize,
		MinIdleConns: cfg.MinIdleConns,
	})
}
