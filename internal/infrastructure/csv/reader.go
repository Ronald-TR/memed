package csv

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os"

	"csv-kafka-emitter/internal/domain"
)

type CSVReader struct {
	filePath string
}

func NewCSVReader(filePath string) *CSVReader {
	return &CSVReader{
		filePath: filePath,
	}
}

func (cr *CSVReader) ReadRecords(ctx context.Context) (<-chan domain.SegmentationRecord, <-chan error) {
	recordChan := make(chan domain.SegmentationRecord, 1000)
	errorChan := make(chan error, 100)

	go func() {
		defer close(recordChan)
		defer close(errorChan)

		file, err := os.Open(cr.filePath)
		if err != nil {
			errorChan <- fmt.Errorf("failed to open CSV file: %w", err)
			return
		}
		defer file.Close()

		reader := csv.NewReader(file)

		headers, err := reader.Read()
		if err != nil {
			errorChan <- fmt.Errorf("failed to read CSV headers: %w", err)
			return
		}

		headerMap := make(map[string]int)
		for i, header := range headers {
			headerMap[header] = i
		}

		requiredHeaders := []string{"user_id", "segmentation_type", "segmentation_name", "data"}
		for _, required := range requiredHeaders {
			if _, exists := headerMap[required]; !exists {
				errorChan <- fmt.Errorf("missing required header: %s", required)
				return
			}
		}

		rowNum := 2
		for {
			select {
			case <-ctx.Done():
				errorChan <- ctx.Err()
				return
			default:
			}
			record, err := reader.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				errorChan <- fmt.Errorf("error reading row %d: %w", rowNum, err)
				return
			}

			segmentation := domain.SegmentationRecord{
				UserID:           record[headerMap["user_id"]],
				SegmentationType: record[headerMap["segmentation_type"]],
				SegmentationName: record[headerMap["segmentation_name"]],
				Data:             record[headerMap["data"]],
			}

			select {
			case recordChan <- segmentation:
			case <-ctx.Done():
				errorChan <- ctx.Err()
				return
			}
			rowNum++

		}
	}()

	return recordChan, errorChan
}
