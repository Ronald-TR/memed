package main

import (
	"context"
	"flag"
	"log"

	"csv-kafka-emitter/internal/application"
	"csv-kafka-emitter/internal/infrastructure/csv"
	"csv-kafka-emitter/internal/infrastructure/kafka"
	"csv-kafka-emitter/internal/infrastructure/telemetry"
	"csv-kafka-emitter/pkg/config"
)

func main() {
	var (
		csvFilePath = flag.String("csv", "", "Path to CSV file")
	)
	flag.Parse()

	if *csvFilePath == "" {
		log.Fatal("CSV file path is required. Use -csv flag")
	}

	cfg, err := config.NewConfig()
	if err != nil {
		log.Fatalf("Failed to load config from environment: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Initialize OpenTelemetry
	otelShutdown, err := telemetry.InitOpenTelemetry("csv-kafka-producer", "1.0.0")
	if err != nil {
		log.Fatalf("Failed to initialize OpenTelemetry: %v", err)
	}
	defer otelShutdown()

	// Initialize metrics
	metrics, err := telemetry.NewMetrics(ctx, telemetry.MetricsConfig{
		ServiceName:    "csv-kafka-producer",
		ServiceVersion: "1.0.0",
	})
	if err != nil {
		log.Fatalf("Failed to initialize metrics: %v", err)
	}

	// Initialize processing duration histogram
	if err := metrics.InitProcessingDuration(ctx, "csv-kafka-producer"); err != nil {
		log.Fatalf("Failed to initialize processing duration metrics: %v", err)
	}

	kafkaPublisher := kafka.NewKafkaPublisher(cfg.Kafka.Brokers, cfg.Kafka.Topic)
	defer kafkaPublisher.Close()

	csvReader := csv.NewCSVReader(*csvFilePath)

	segmentationService := application.NewSegmentationServiceWithMetrics(kafkaPublisher, csvReader, cfg.Worker.Count, metrics)

	log.Printf("Starting CSV to Kafka producer with %d workers", cfg.Worker.Count)
	if err := segmentationService.ProcessRecordsFromFile(ctx); err != nil {
		log.Printf("Error processing records: %v", err)
	}

	log.Println("CSV to Kafka producer finished")
}
