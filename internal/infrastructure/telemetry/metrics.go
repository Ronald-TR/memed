package telemetry

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics provides OpenTelemetry metrics functionality
type Metrics struct {
	producedMessages   metric.Float64Counter
	consumedMessages   metric.Float64Counter
	processingDuration metric.Float64Histogram
}

// MetricsConfig holds metrics configuration
type MetricsConfig struct {
	ServiceName    string
	ServiceVersion string
}

// NewMetrics initializes OpenTelemetry metrics
func NewMetrics(ctx context.Context, cfg MetricsConfig) (*Metrics, error) {
	meter := otel.Meter(cfg.ServiceName)

	producedMessages, err := meter.Float64Counter(
		"produced_messages",
		metric.WithDescription("Total number of messages produced to Kafka"),
		metric.WithUnit("{messages}"),
	)
	if err != nil {
		return nil, err
	}

	consumedMessages, err := meter.Float64Counter(
		"consumed_messages",
		metric.WithDescription("Total number of messages consumed from Kafka"),
		metric.WithUnit("{messages}"),
	)
	if err != nil {
		return nil, err
	}

	return &Metrics{
		producedMessages: producedMessages,
		consumedMessages: consumedMessages,
	}, nil
}

// RecordProducedMessage records a message production event with labels
func (m *Metrics) RecordProducedMessage(userID string, segmentationType string, segmentationName string) {
	attrs := []attribute.KeyValue{
		attribute.String("user.id", userID),
		attribute.String("segmentation.type", segmentationType),
		attribute.String("segmentation.name", segmentationName),
	}

	m.producedMessages.Add(context.Background(), 1, metric.WithAttributes(attrs...))
}

// RecordConsumedMessage records a message consumption event with labels
func (m *Metrics) RecordConsumedMessage(userID string, segmentationType string, segmentationName string) {
	attrs := []attribute.KeyValue{
		attribute.String("user.id", userID),
		attribute.String("segmentation.type", segmentationType),
		attribute.String("segmentation.name", segmentationName),
	}

	m.consumedMessages.Add(context.Background(), 1, metric.WithAttributes(attrs...))
}

// RecordProducedMessagesBatch records multiple message production events
func (m *Metrics) RecordProducedMessagesBatch(records []MessageMetricData) {
	for _, record := range records {
		m.RecordProducedMessage(record.UserID, record.SegmentationType, record.SegmentationName)
	}
}

// RecordConsumedMessagesBatch records multiple message consumption events
func (m *Metrics) RecordConsumedMessagesBatch(records []MessageMetricData) {
	for _, record := range records {
		m.RecordConsumedMessage(record.UserID, record.SegmentationType, record.SegmentationName)
	}
}

// RecordProcessingDuration records the duration of message processing
func (m *Metrics) RecordProcessingDuration(duration time.Duration, operation string) {
	attrs := []attribute.KeyValue{
		attribute.String("operation", operation),
		attribute.String("duration_unit", "ms"),
	}

	m.processingDuration.Record(context.Background(), duration.Seconds()*1000, metric.WithAttributes(attrs...))
}

// InitProcessingDuration initializes the processing duration histogram
func (m *Metrics) InitProcessingDuration(ctx context.Context, serviceName string) error {
	meter := otel.Meter(serviceName)

	var err error
	m.processingDuration, err = meter.Float64Histogram(
		"message_processing_duration_ms",
		metric.WithDescription("Time taken to process messages"),
		metric.WithUnit("ms"),
	)

	return err
}

// MessageMetricData represents metric data for a message
type MessageMetricData struct {
	UserID           string
	SegmentationType string
	SegmentationName string
}

// BatchMetric represents a batch processing metric
type BatchMetric struct {
	BatchSize int           `json:"batch_size"`
	StartTime time.Time     `json:"start_time"`
	EndTime   time.Time     `json:"end_time"`
	Duration  time.Duration `json:"duration"`
}

// Global metrics instance
var (
	globalMetrics *Metrics
	once          sync.Once
)

// GetGlobalMetrics returns the singleton metrics instance
func GetGlobalMetrics() *Metrics {
	once.Do(func() {
		ctx := context.Background()
		cfg := MetricsConfig{
			ServiceName:    "csv-kafka-emitter",
			ServiceVersion: "1.0.0",
		}
		metrics, _ := NewMetrics(ctx, cfg)
		globalMetrics = metrics
	})
	return globalMetrics
}
