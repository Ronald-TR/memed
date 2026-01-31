package application

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"csv-kafka-emitter/internal/domain"
	"csv-kafka-emitter/internal/infrastructure/database"
	"csv-kafka-emitter/internal/infrastructure/telemetry"
)

type ConsumerService struct {
	repo    *database.Repository
	logger  *telemetry.Logger
	metrics *telemetry.Metrics
}

func NewConsumerService(repo *database.Repository, logger *telemetry.Logger) *ConsumerService {
	return &ConsumerService{
		repo:   repo,
		logger: logger,
	}
}

func NewConsumerServiceWithMetrics(repo *database.Repository, logger *telemetry.Logger, metrics *telemetry.Metrics) *ConsumerService {
	return &ConsumerService{
		repo:    repo,
		logger:  logger,
		metrics: metrics,
	}
}

func (cs *ConsumerService) ProcessAndSaveRecord(ctx context.Context, record domain.SegmentationRecord) error {
	startTime := time.Now()

	// Record consumed message metric
	if cs.metrics != nil {
		cs.metrics.RecordConsumedMessage(record.UserID, record.SegmentationType, record.SegmentationName)
	}

	// Parse JSON data from record
	var data map[string]interface{}
	if err := json.Unmarshal([]byte(record.Data), &data); err != nil {
		cs.logger.Error("Error parsing JSON data", err, map[string]interface{}{
			"user.id":           record.UserID,
			"segmentation.type": record.SegmentationType,
			"segmentation.name": record.SegmentationName,
			"data.raw":          record.Data,
		})
		// Continue with empty data if JSON parsing fails
		data = nil
	}

	// Get or create user
	user, err := cs.repo.GetOrCreateUser(ctx, record.UserID)
	if err != nil {
		cs.logger.Error("Failed to get or create user", err, map[string]interface{}{
			"user.id":           record.UserID,
			"segmentation.type": record.SegmentationType,
			"segmentation.name": record.SegmentationName,
		})
		return fmt.Errorf("failed to get or create user for %s: %w", record.UserID, err)
	}

	// Get or create segmentation
	segmentation, err := cs.repo.GetOrCreateSegmentation(ctx, record.SegmentationType, record.SegmentationName)
	if err != nil {
		cs.logger.Error("Failed to get or create segmentation", err, map[string]interface{}{
			"user.id":           record.UserID,
			"segmentation.type": record.SegmentationType,
			"segmentation.name": record.SegmentationName,
		})
		return fmt.Errorf("failed to get or create segmentation for user %s: %w", record.UserID, err)
	}

	// Check if user_segmentation already exists
	existingUserSegmentations, err := cs.repo.GetUserSegmentationsByUserID(ctx, user.ID)
	if err != nil {
		cs.logger.Error("Failed to check existing user segmentations", err, map[string]interface{}{
			"user.id": user.ID,
		})
		return fmt.Errorf("failed to check existing user segmentations: %w", err)
	}

	// Look for existing user_segmentation for this segmentation
	var existingUserSeg *domain.UserSegmentation
	for _, us := range existingUserSegmentations {
		if us.SegmentationID == int64(segmentation.ID) {
			existingUserSeg = us
			break
		}
	}

	var operation string
	if existingUserSeg != nil {
		// Update existing user_segmentation with new data
		existingUserSeg.Data = data
		operation = "update"

		cs.logger.LogBusinessEvent("segmentation.updated", record.UserID, fmt.Sprintf("us_%d", existingUserSeg.ID), map[string]interface{}{
			"segmentation.type":    record.SegmentationType,
			"segmentation.name":    record.SegmentationName,
			"segmentation.id":      segmentation.ID,
			"user_segmentation.id": existingUserSeg.ID,
			"data.fields":          len(data),
		})

		return cs.updateUserSegmentation(ctx, existingUserSeg)
	} else {
		// Create new user_segmentation
		operation = "create"
		userSegmentation := &domain.UserSegmentation{
			UserID:         user.ID,
			SegmentationID: int64(segmentation.ID),
			Data:           data,
		}

		if err := cs.repo.CreateUserSegmentation(ctx, userSegmentation); err != nil {
			cs.logger.Error("Failed to save user segmentation", err, map[string]interface{}{
				"user.id":           record.UserID,
				"segmentation.type": record.SegmentationType,
				"segmentation.name": record.SegmentationName,
				"segmentation.id":   segmentation.ID,
			})
			return fmt.Errorf("failed to save user segmentation for user %s: %w", record.UserID, err)
		}

		cs.logger.LogBusinessEvent("segmentation.created", record.UserID, fmt.Sprintf("us_%d", userSegmentation.ID), map[string]interface{}{
			"segmentation.type":    record.SegmentationType,
			"segmentation.name":    record.SegmentationName,
			"segmentation.id":      segmentation.ID,
			"user_segmentation.id": userSegmentation.ID,
			"data.fields":          len(data),
		})
	}

	// Log database operation metrics
	processingDuration := time.Since(startTime)
	cs.logger.LogDatabaseOperation(operation, "user_segmentations", 1, processingDuration, map[string]interface{}{
		"user.id":           record.UserID,
		"segmentation.type": record.SegmentationType,
		"segmentation.name": record.SegmentationName,
		"operation":         operation,
	})

	// Record processing duration metric
	if cs.metrics != nil {
		cs.metrics.RecordProcessingDuration(processingDuration, "process_and_save")
	}

	return nil
}

func (cs *ConsumerService) updateUserSegmentation(ctx context.Context, us *domain.UserSegmentation) error {
	// This is a placeholder - you'd implement UPDATE logic here
	// For now, we'll just log the update
	log.Printf("Updating user segmentation ID %d for user %d with new data", us.ID, us.UserID)
	return nil
}
