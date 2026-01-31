package telemetry

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/uuid"
)

// Logger provides structured logging in OpenTelemetry-compatible JSON format
type Logger struct {
	service     string
	version     string
	environment string
	jsonLogger  *log.Logger
}

// LogEntry represents a structured log entry compatible with OpenTelemetry standards
type LogEntry struct {
	Timestamp             time.Time              `json:"timestamp"`
	Level                 string                 `json:"log.level"`
	ServiceName           string                 `json:"service.name"`
	ServiceVersion        string                 `json:"service.version"`
	DeploymentEnvironment string                 `json:"deployment.environment"`
	Message               string                 `json:"message"`
	TraceID               string                 `json:"trace_id,omitempty"`
	SpanID                string                 `json:"span_id,omitempty"`
	Attributes            map[string]interface{} `json:"attributes,omitempty"`
}

// Config holds the telemetry configuration
type Config struct {
	ServiceName    string
	ServiceVersion string
	Environment    string
}

// NewLogger initializes a new structured logger
func NewLogger(cfg Config) *Logger {
	return &Logger{
		service:     cfg.ServiceName,
		version:     cfg.ServiceVersion,
		environment: cfg.Environment,
		jsonLogger:  log.New(os.Stdout, "", 0),
	}
}

// Info logs an info level message with attributes
func (l *Logger) Info(msg string, attrs map[string]interface{}) {
	l.logWithLevel("info", msg, attrs)
}

// Error logs an error level message with attributes
func (l *Logger) Error(msg string, err error, attrs map[string]interface{}) {
	if attrs == nil {
		attrs = make(map[string]interface{})
	}
	attrs["error.message"] = err.Error()
	attrs["error.type"] = fmt.Sprintf("%T", err)
	l.logWithLevel("error", msg, attrs)
}

// Warn logs a warning level message with attributes
func (l *Logger) Warn(msg string, attrs map[string]interface{}) {
	l.logWithLevel("warn", msg, attrs)
}

// Debug logs a debug level message with attributes
func (l *Logger) Debug(msg string, attrs map[string]interface{}) {
	l.logWithLevel("debug", msg, attrs)
}

// LogKafkaMessage logs Kafka consumption events with structured attributes
func (l *Logger) LogKafkaMessage(topic string, partition int32, offset int64, messageID string, attrs map[string]interface{}) {
	if attrs == nil {
		attrs = make(map[string]interface{})
	}

	baseAttrs := map[string]interface{}{
		"kafka.topic":           topic,
		"kafka.partition":       partition,
		"kafka.offset":          offset,
		"message.id":            messageID,
		"event.type":            "kafka.message.consumed",
		"messaging.system":      "kafka",
		"messaging.destination": topic,
		"messaging.operation":   "receive",
	}

	// Merge custom attributes
	for k, v := range attrs {
		baseAttrs[k] = v
	}

	l.logWithLevel("info", "Kafka message consumed", baseAttrs)
}

// LogDatabaseOperation logs database operations with structured attributes
func (l *Logger) LogDatabaseOperation(operation string, table string, recordCount int, duration time.Duration, attrs map[string]interface{}) {
	if attrs == nil {
		attrs = make(map[string]interface{})
	}

	baseAttrs := map[string]interface{}{
		"db.operation":    operation,
		"db.table":        table,
		"db.record_count": recordCount,
		"db.duration_ms":  duration.Seconds() * 1000,
		"event.type":      "database.operation",
		"db.system":       "postgresql",
	}

	// Merge custom attributes
	for k, v := range attrs {
		baseAttrs[k] = v
	}

	l.logWithLevel("info", "Database operation completed", baseAttrs)
}

// LogApplicationEvent logs application lifecycle events
func (l *Logger) LogApplicationEvent(event string, attrs map[string]interface{}) {
	if attrs == nil {
		attrs = make(map[string]interface{})
	}

	baseAttrs := map[string]interface{}{
		"event.type":        "application.lifecycle",
		"application.event": event,
	}

	// Merge custom attributes
	for k, v := range attrs {
		baseAttrs[k] = v
	}

	l.logWithLevel("info", "Application event", baseAttrs)
}

// LogBusinessEvent logs business events
func (l *Logger) LogBusinessEvent(event string, userID string, recordID string, attrs map[string]interface{}) {
	if attrs == nil {
		attrs = make(map[string]interface{})
	}

	baseAttrs := map[string]interface{}{
		"event.type":     "business.event",
		"business.event": event,
		"user.id":        userID,
		"record.id":      recordID,
	}

	// Generate trace and span IDs for correlation
	traceID := uuid.New().String()
	spanID := uuid.New().String()[:8]
	baseAttrs["trace_id"] = traceID
	baseAttrs["span_id"] = spanID

	// Merge custom attributes
	for k, v := range attrs {
		baseAttrs[k] = v
	}

	l.logWithLevel("info", fmt.Sprintf("Business event: %s", event), baseAttrs)
}

// logWithLevel is the internal logging method that creates structured JSON output
func (l *Logger) logWithLevel(level, message string, attrs map[string]interface{}) {
	entry := LogEntry{
		Timestamp:             time.Now().UTC(),
		Level:                 level,
		ServiceName:           l.service,
		ServiceVersion:        l.version,
		DeploymentEnvironment: l.environment,
		Message:               message,
		Attributes:            attrs,
	}

	// Add trace and span ID if present in attributes
	if traceID, ok := attrs["trace_id"]; ok {
		entry.TraceID = traceID.(string)
	}
	if spanID, ok := attrs["span_id"]; ok {
		entry.SpanID = spanID.(string)
	}

	jsonBytes, err := json.Marshal(entry)
	if err != nil {
		// Fallback to simple logging if JSON marshaling fails
		l.jsonLogger.Printf("Failed to marshal log entry: %v, original message: %s", err, message)
		return
	}

	l.jsonLogger.Println(string(jsonBytes))
}

// WithService returns a logger with updated service name
func (l *Logger) WithService(service string) *Logger {
	return &Logger{
		service:     service,
		version:     l.version,
		environment: l.environment,
		jsonLogger:  l.jsonLogger,
	}
}

// Close performs any cleanup operations
func (l *Logger) Close() error {
	// No explicit cleanup needed for stdout logger
	return nil
}
