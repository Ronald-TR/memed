package domain

import "time"

// User represents the users table
type User struct {
	ID        int64     `json:"id"`
	CreatedAt time.Time `json:"created_at"`
}

// SegmentationType represents the segmentation_types table
type SegmentationType struct {
	ID   int32  `json:"id"`
	Name string `json:"name"`
}

// Segmentation represents the segmentations table
type Segmentation struct {
	ID                 int32  `json:"id"`
	SegmentationTypeID int32  `json:"segmentation_type_id"`
	Name               string `json:"name"`

	// Optional join field for convenience
	SegmentationType *SegmentationType `json:"segmentation_type,omitempty"`
}

// UserSegmentation represents the user_segmentations table (junction table)
type UserSegmentation struct {
	ID             int64                  `json:"id"`
	UserID         int64                  `json:"user_id"`
	SegmentationID int64                  `json:"segmentation_id"`
	Data           map[string]interface{} `json:"data"`
	CreatedAt      time.Time              `json:"created_at"`

	// Optional join fields for convenience
	User         *User         `json:"user,omitempty"`
	Segmentation *Segmentation `json:"segmentation,omitempty"`
}

// SegmentationRecord represents the incoming CSV record structure
type SegmentationRecord struct {
	UserID           string `json:"user_id"`
	SegmentationType string `json:"segmentation_type"`
	SegmentationName string `json:"segmentation_name"`
	Data             string `json:"data"`
}
