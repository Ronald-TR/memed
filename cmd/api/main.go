package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"csv-kafka-emitter/internal/infrastructure/cache"
	"csv-kafka-emitter/internal/infrastructure/database"
	"csv-kafka-emitter/internal/infrastructure/http"
	"csv-kafka-emitter/internal/infrastructure/telemetry"
	"csv-kafka-emitter/pkg/config"
)

func main() {
	var (
		port = flag.String("port", "8080", "HTTP server port")
	)
	flag.Parse()

	// API doesn't need full config, just database and port from flags/env

	log.Printf("Starting API server...")
	cfg, err := config.NewConfig()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize OpenTelemetry
	otelShutdown, err := telemetry.InitOpenTelemetry("csv-kafka-api", "1.0.0")
	if err != nil {
		log.Printf("Failed to initialize OpenTelemetry: %v", err)
	} else {
		defer otelShutdown()
	}

	// Connect to database
	log.Printf("Connecting to database: %s", cfg.Database.DSN)

	db, err := database.Connect(ctx, cfg.Database.DSN)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer database.Close(db)
	log.Printf("Database connected successfully")

	// Initialize Redis cache
	redisCache, err := cache.NewRedisCache(cache.CacheConfig{
		Host:     cfg.Redis.Host,
		Port:     cfg.Redis.Port,
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})
	if err != nil {
		log.Printf("Failed to initialize Redis cache: %v", err)
		log.Printf("Continuing without cache...")
		redisCache = nil
	} else {
		log.Printf("Redis cache connected successfully")
		defer redisCache.Close()
	}

	// Initialize API handler with repository and cache
	repo := database.NewRepository(db)
	apiHandler := http.NewAPIHandlerWithCache(repo, redisCache)
	log.Printf("API handler created")

	// Create API server
	apiServer := http.NewAPIServer(apiHandler, *port)
	log.Printf("API server created on port %s", *port)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	log.Printf("Starting API server...")
	if err := apiServer.Start(); err != nil {
		log.Fatalf("API server error: %v", err)
	}
}
