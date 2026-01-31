package domain

import "context"

type MessagePublisher interface {
	Publish(ctx context.Context, record SegmentationRecord) error
	Close() error
}

type RecordReader interface {
	ReadRecords(ctx context.Context) (<-chan SegmentationRecord, <-chan error)
}

type RecordProcessor interface {
	ProcessRecord(ctx context.Context, record SegmentationRecord) error
}
