package kafka

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"csv-kafka-emitter/internal/domain"

	"github.com/segmentio/kafka-go"
)

type KafkaPublisher struct {
	writer *kafka.Writer
	topic  string
}

func NewKafkaPublisher(brokers []string, topic string) *KafkaPublisher {
	config := kafka.WriterConfig{
		Brokers:   brokers,
		Topic:     topic,
		BatchSize: 1000,
		Async:     true,
	}

	return &KafkaPublisher{
		writer: kafka.NewWriter(config),
		topic:  topic,
	}
}

func (kp *KafkaPublisher) Publish(ctx context.Context, record domain.SegmentationRecord) error {
	jsonData, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("failed to marshal record: %w", err)
	}

	message := kafka.Message{
		Key:   randomKey(16),
		Value: jsonData,
	}

	// Retry logic with exponential backoff
	maxRetries := 5
	baseDelay := 100 * time.Millisecond

	for attempt := 0; attempt < maxRetries; attempt++ {
		if err := kp.writer.WriteMessages(ctx, message); err != nil {
			if attempt == maxRetries-1 {
				return fmt.Errorf("failed to write message to Kafka %v after %d attempts: %w", kp.writer.Addr, maxRetries, err)
			}

			delay := baseDelay * time.Duration(1<<uint(attempt))
			log.Printf("Kafka write attempt %d failed, retrying in %v: %v", attempt+1, delay, err)

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
				continue
			}
		}
		break
	}

	log.Printf("Emitted record for user %s to topic %s", record.UserID, kp.topic)
	return nil
}

func (kp *KafkaPublisher) Close() error {
	return kp.writer.Close()
}

func randomKey(size int) []byte {
	buf := make([]byte, size)
	_, _ = rand.Read(buf)
	return buf
}
