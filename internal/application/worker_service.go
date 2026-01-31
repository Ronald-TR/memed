package application

import (
	"context"
	"log"

	"csv-kafka-emitter/internal/domain"
)

type WorkerService struct {
	processor domain.RecordProcessor
	workers   int
}

func NewWorkerService(processor domain.RecordProcessor, workers int) *WorkerService {
	return &WorkerService{
		processor: processor,
		workers:   workers,
	}
}

func (ws *WorkerService) ProcessRecordsWithWorkers(ctx context.Context, recordChan <-chan domain.SegmentationRecord, errorChan chan<- error) {
	for i := 0; i < ws.workers; i++ {
		go ws.worker(ctx, recordChan, errorChan)
	}
}

func (ws *WorkerService) worker(ctx context.Context, recordChan <-chan domain.SegmentationRecord, errorChan chan<- error) {
	for {
		select {
		case <-ctx.Done():
			return
		case record, ok := <-recordChan:
			if !ok {
				return
			}
			if err := ws.processor.ProcessRecord(ctx, record); err != nil {
				log.Printf("Error processing record for user %s: %v", record.UserID, err)
				errorChan <- err
				return
			}
		}
	}
}
