package domain

import "errors"

var (
	ErrInvalidRecord    = errors.New("invalid segmentation record")
	ErrProcessingFailed = errors.New("record processing failed")
	ErrPublishingFailed = errors.New("message publishing failed")
)
