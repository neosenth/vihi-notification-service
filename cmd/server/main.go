package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/grpcreflect"
	"git.xsenth.com/neosenth/vihi-gen-go/notification/v1/notificationv1connect"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/config"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/consumer"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/middleware"
	notificationhandler "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/handler"
	notificationsrepo "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/repository"
	feedservice "git.xsenth.com/neosenth/vihi-notification-service/internal/notifications/service"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/repository"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/service"
	"git.xsenth.com/neosenth/vihi-notification-service/internal/userclient"
	"git.xsenth.com/neosenth/vihi-notification-service/pkg/fcm"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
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
	deviceRepo := repository.NewDeviceRepository(db)
	prefsRepo := repository.NewPreferencesRepository(db)
	threadRepo := notificationsrepo.NewThreadRepository(db)

	// Initialize service
	notifService := service.NewNotificationService(
		notifRepo,
		deviceRepo,
		prefsRepo,
		fcmClient,
		redisClient,
		cfg,
	)
	feedSvc := feedservice.NewFeedService(threadRepo, redisClient)
	userSvc := userclient.NewClient(cfg.User.URL, cfg.User.Timeout)

	// Initialize NATS consumer
	eventConsumer := consumer.NewEventConsumer(&cfg.NATS, notifService, feedSvc, userSvc)
	consumerCtx, consumerCancel := context.WithCancel(context.Background())

	// Start NATS consumer
	go func() {
		if err := eventConsumer.Start(consumerCtx); err != nil && consumerCtx.Err() == nil {
			log.Printf("NATS consumer error: %v", err)
		}
	}()
	defer consumerCancel()
	defer eventConsumer.Stop()

	// Initialize handler
	notifHandler := notificationhandler.NewNotificationHandler(notifService, feedSvc)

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
		// Check database
		if err := db.Ping(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("Database not ready"))
			return
		}
		// Check Redis
		if err := redisClient.Ping(context.Background()).Err(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte("Redis not ready"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Ready"))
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
	db, err := sqlx.Connect("postgres", cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	// Verify connection
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	return db, nil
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
