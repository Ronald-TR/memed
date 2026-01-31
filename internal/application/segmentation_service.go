package application

import (
	"context"
	"log"
	"sync"
	"time"

	"csv-kafka-emitter/internal/domain"
	"csv-kafka-emitter/internal/infrastructure/telemetry"
)

type SegmentationService struct {
	publisher domain.MessagePublisher
	reader    domain.RecordReader
	workers   int
	metrics   *telemetry.Metrics
}

func NewSegmentationService(publisher domain.MessagePublisher, reader domain.RecordReader) *SegmentationService {
	return &SegmentationService{
		publisher: publisher,
		reader:    reader,
		workers:   10, // Default worker count
	}
}

func NewSegmentationServiceWithWorkers(publisher domain.MessagePublisher, reader domain.RecordReader, workers int) *SegmentationService {
	return &SegmentationService{
		publisher: publisher,
		reader:    reader,
		workers:   workers,
	}
}

func NewSegmentationServiceWithMetrics(publisher domain.MessagePublisher, reader domain.RecordReader, workers int, metrics *telemetry.Metrics) *SegmentationService {
	return &SegmentationService{
		publisher: publisher,
		reader:    reader,
		workers:   workers,
		metrics:   metrics,
	}
}

func (s *SegmentationService) ProcessRecordsFromFile(ctx context.Context) error {
	recordChan, errorChan := s.reader.ReadRecords(ctx)

	// Create worker error channel
	workerErrorChan := make(chan error, s.workers)

	// Start workers
	for i := 0; i < s.workers; i++ {
		go s.worker(ctx, recordChan, workerErrorChan)
	}

	// Wait for all workers to finish
	var wg sync.WaitGroup
	wg.Add(s.workers)

	go func() {
		for i := 0; i < s.workers; i++ {
			<-workerErrorChan
			wg.Done()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err, ok := <-errorChan:
			if !ok {
				// CSV reader finished, wait for workers
				wg.Wait()
				return nil
			}
			if err != nil {
				log.Printf("Error reading record: %v", err)
				return err
			}
		case err := <-workerErrorChan:
			if err != nil {
				log.Printf("Error from worker: %v", err)
				return err
			}
		}
	}
}

func (s *SegmentationService) worker(ctx context.Context, recordChan <-chan domain.SegmentationRecord, errorChan chan<- error) {
	for {
		select {
		case <-ctx.Done():
			errorChan <- ctx.Err()
			return
		case record, ok := <-recordChan:
			if !ok {
				errorChan <- nil // Signal worker finished
				return
			}
			startTime := time.Now()
			if err := s.publisher.Publish(ctx, record); err != nil {
				errorChan <- err
				return
			}

			// Record metrics for successful production
			if s.metrics != nil {
				s.metrics.RecordProducedMessage(record.UserID, record.SegmentationType, record.SegmentationName)
				s.metrics.RecordProcessingDuration(time.Since(startTime), "publish")
			}
		}
	}
}

func (s *SegmentationService) PublishSingleRecord(ctx context.Context, record domain.SegmentationRecord) error {
	return s.publisher.Publish(ctx, record)
}

func (s *SegmentationService) Close() error {
	return s.publisher.Close()
}
