package kafka

import (
	"context"
	"encoding/json"
	"time"

	"csv-kafka-emitter/internal/domain"
	"csv-kafka-emitter/internal/infrastructure/telemetry"

	"github.com/segmentio/kafka-go"
)

type KafkaConsumer struct {
	reader *kafka.Reader
	logger *telemetry.Logger
}

func NewKafkaConsumer(brokers []string, topic string, groupID string, logger *telemetry.Logger) *KafkaConsumer {
	config := kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topic:          topic,
		MinBytes:       10e3,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafka.FirstOffset,
	}

	return &KafkaConsumer{
		reader: kafka.NewReader(config),
		logger: logger,
	}
}

func (kc *KafkaConsumer) Consume(ctx context.Context, handler func(context.Context, domain.SegmentationRecord) error) error {
	for {
		select {
		case <-ctx.Done():
			kc.logger.Info("Kafka consumer stopping", map[string]interface{}{
				"reason": "context.cancelled",
			})
			return ctx.Err()
		default:
			msg, err := kc.reader.ReadMessage(ctx)
			if err != nil {
				kc.logger.Error("Error reading message from Kafka", err, map[string]interface{}{
					"error.context": "message.read",
				})
				continue
			}

			var record domain.SegmentationRecord
			if err := json.Unmarshal(msg.Value, &record); err != nil {
				kc.logger.Error("Error unmarshaling message", err, map[string]interface{}{
					"error.context":     "json.unmarshal",
					"message.topic":     msg.Topic,
					"message.partition": msg.Partition,
					"message.offset":    msg.Offset,
				})
				continue
			}

			// Log message receipt
			kc.logger.LogKafkaMessage(
				msg.Topic,
				int32(msg.Partition),
				msg.Offset,
				record.UserID,
				map[string]interface{}{
					"record.user_id":           record.UserID,
					"record.segmentation_type": record.SegmentationType,
					"record.segmentation_name": record.SegmentationName,
					"message.size":             len(msg.Value),
				},
			)

			if err := handler(ctx, record); err != nil {
				kc.logger.Error("Error processing message", err, map[string]interface{}{
					"user.id":           record.UserID,
					"segmentation.type": record.SegmentationType,
					"segmentation.name": record.SegmentationName,
					"kafka.topic":       msg.Topic,
					"kafka.partition":   msg.Partition,
					"kafka.offset":      msg.Offset,
				})
				continue
			}
		}
	}
}

func (kc *KafkaConsumer) Close() error {
	return kc.reader.Close()
}
