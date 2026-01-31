package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"csv-kafka-emitter/internal/application"
	"csv-kafka-emitter/internal/infrastructure/database"
	"csv-kafka-emitter/internal/infrastructure/kafka"
	"csv-kafka-emitter/internal/infrastructure/telemetry"
	"csv-kafka-emitter/pkg/config"
)

func main() {
	cfg, err := config.NewConfig()
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Initialize telemetry logger
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize OpenTelemetry
	otelShutdown, err := telemetry.InitOpenTelemetry("csv-kafka-consumer", "1.0.0")
	if err != nil {
		log.Fatalf("Failed to initialize OpenTelemetry: %v", err)
	}
	defer otelShutdown()

	telemetryLogger := telemetry.NewLogger(telemetry.Config{
		ServiceName:    "csv-kafka-consumer",
		ServiceVersion: "1.0.0",
		Environment:    os.Getenv("ENV"),
	})
	defer telemetryLogger.Close()

	// Log application startup
	telemetryLogger.LogApplicationEvent("consumer.starting", map[string]interface{}{
		"kafka.topic":    cfg.Kafka.Topic,
		"kafka.group_id": cfg.Kafka.GroupID,
		"kafka.brokers":  cfg.Kafka.Brokers,
	})

	// Initialize database connection
	db, err := database.Connect(ctx, cfg.Database.DSN)
	if err != nil {
		telemetryLogger.Error("Failed to connect to database", err, map[string]interface{}{
			"database.dsn": cfg.Database.DSN,
		})
		os.Exit(1)
	}
	defer database.Close(db)

	telemetryLogger.LogApplicationEvent("database.connected", nil)

	// Initialize metrics
	metrics, err := telemetry.NewMetrics(ctx, telemetry.MetricsConfig{
		ServiceName:    "csv-kafka-consumer",
		ServiceVersion: "1.0.0",
	})
	if err != nil {
		telemetryLogger.Error("Failed to initialize metrics", err, nil)
		os.Exit(1)
	}

	// Initialize processing duration histogram
	if err := metrics.InitProcessingDuration(ctx, "csv-kafka-consumer"); err != nil {
		telemetryLogger.Error("Failed to initialize processing duration metrics", err, nil)
		os.Exit(1)
	}

	// Initialize repository and service
	repo := database.NewRepository(db)
	consumerService := application.NewConsumerServiceWithMetrics(repo, telemetryLogger.WithService("consumer-service"), metrics)

	// Initialize Kafka consumer
	kafkaConsumer := kafka.NewKafkaConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, telemetryLogger.WithService("kafka-consumer"))
	defer kafkaConsumer.Close()

	telemetryLogger.Info("Kafka consumer initialized", map[string]interface{}{
		"kafka.topic":    cfg.Kafka.Topic,
		"kafka.group_id": cfg.Kafka.GroupID,
		"kafka.brokers":  cfg.Kafka.Brokers,
	})

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := kafkaConsumer.Consume(ctx, consumerService.ProcessAndSaveRecord); err != nil {
			telemetryLogger.Error("Kafka consumer error", err, map[string]interface{}{
				"kafka.topic":    cfg.Kafka.Topic,
				"kafka.group_id": cfg.Kafka.GroupID,
			})
			cancel()
		}
	}()

	telemetryLogger.LogApplicationEvent("consumer.started", nil)
	log.Println("Kafka consumer started. Waiting for signals...")
	<-sigChan

	telemetryLogger.LogApplicationEvent("consumer.shutting_down", nil)
	log.Println("Received termination signal. Shutting down...")
	cancel()
}

func splitBrokers(brokers string) []string {
	var result []string
	for _, broker := range strings.Split(brokers, ",") {
		result = append(result, strings.TrimSpace(broker))
	}
	return result
}
