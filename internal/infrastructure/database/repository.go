package database

import (
	"context"
	"csv-kafka-emitter/internal/domain"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
)

type Repository struct {
	db *pgx.Conn
}

func NewRepository(db *pgx.Conn) *Repository {
	return &Repository{db: db}
}

// User operations
func (r *Repository) GetUserByID(ctx context.Context, id int64) (*domain.User, error) {
	query := `SELECT id, created_at FROM users WHERE id = $1`

	var user domain.User
	err := r.db.QueryRow(ctx, query, id).Scan(&user.ID, &user.CreatedAt)

	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("user not found")
		}
		return nil, fmt.Errorf("failed to query user: %w", err)
	}

	return &user, nil
}

// SegmentationType operations
func (r *Repository) GetSegmentationTypeByID(ctx context.Context, id int32) (*domain.SegmentationType, error) {
	query := `SELECT id, name FROM segmentation_types WHERE id = $1`

	var segType domain.SegmentationType
	err := r.db.QueryRow(ctx, query, id).Scan(&segType.ID, &segType.Name)

	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("segmentation type not found")
		}
		return nil, fmt.Errorf("failed to query segmentation type: %w", err)
	}

	return &segType, nil
}

func (r *Repository) GetSegmentationTypeByName(ctx context.Context, name string) (*domain.SegmentationType, error) {
	query := `SELECT id, name FROM segmentation_types WHERE name = $1`

	var segType domain.SegmentationType
	err := r.db.QueryRow(ctx, query, name).Scan(&segType.ID, &segType.Name)

	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("segmentation type not found")
		}
		return nil, fmt.Errorf("failed to query segmentation type: %w", err)
	}

	return &segType, nil
}

func (r *Repository) GetAllSegmentationTypes(ctx context.Context) ([]*domain.SegmentationType, error) {
	query := `SELECT id, name FROM segmentation_types ORDER BY name`

	rows, err := r.db.Query(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to query segmentation types: %w", err)
	}
	defer rows.Close()

	var segTypes []*domain.SegmentationType
	for rows.Next() {
		var segType domain.SegmentationType
		err := rows.Scan(&segType.ID, &segType.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to scan segmentation type row: %w", err)
		}
		segTypes = append(segTypes, &segType)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating segmentation type rows: %w", err)
	}

	return segTypes, nil
}

func (r *Repository) CreateSegmentationType(ctx context.Context, segType *domain.SegmentationType) error {
	query := `INSERT INTO segmentation_types (name) VALUES ($1) RETURNING id`

	return r.db.QueryRow(ctx, query, segType.Name).Scan(&segType.ID)
}

// Segmentation operations
func (r *Repository) GetSegmentationByID(ctx context.Context, id int64) (*domain.Segmentation, error) {
	query := `
		SELECT s.id, s.segmentation_type_id, s.name,
		       st.id, st.name
		FROM segmentations s
		LEFT JOIN segmentation_types st ON s.segmentation_type_id = st.id
		WHERE s.id = $1
	`

	var seg domain.Segmentation
	var segTypeID *int32
	var segTypeName *string

	err := r.db.QueryRow(ctx, query, id).Scan(
		&seg.ID,
		&seg.SegmentationTypeID,
		&seg.Name,
		&segTypeID,
		&segTypeName,
	)

	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, fmt.Errorf("segmentation not found")
		}
		return nil, fmt.Errorf("failed to query segmentation: %w", err)
	}

	if segTypeID != nil && segTypeName != nil {
		seg.SegmentationType = &domain.SegmentationType{
			ID:   *segTypeID,
			Name: *segTypeName,
		}
	}

	return &seg, nil
}

func (r *Repository) GetSegmentationsByType(ctx context.Context, segmentationTypeID int32) ([]*domain.Segmentation, error) {
	query := `SELECT id, segmentation_type_id, name FROM segmentations WHERE segmentation_type_id = $1 ORDER BY name`

	rows, err := r.db.Query(ctx, query, segmentationTypeID)
	if err != nil {
		return nil, fmt.Errorf("failed to query segmentations: %w", err)
	}
	defer rows.Close()

	var segmentations []*domain.Segmentation
	for rows.Next() {
		var seg domain.Segmentation
		err := rows.Scan(&seg.ID, &seg.SegmentationTypeID, &seg.Name)
		if err != nil {
			return nil, fmt.Errorf("failed to scan segmentation row: %w", err)
		}
		segmentations = append(segmentations, &seg)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating segmentation rows: %w", err)
	}

	return segmentations, nil
}

func (r *Repository) CreateSegmentation(ctx context.Context, seg *domain.Segmentation) error {
	query := `INSERT INTO segmentations (segmentation_type_id, name) VALUES ($1, $2) RETURNING id`

	return r.db.QueryRow(ctx, query, seg.SegmentationTypeID, seg.Name).Scan(&seg.ID)
}

// UserSegmentation operations
func (r *Repository) GetUserSegmentationsByUserID(ctx context.Context, userID int64) ([]*domain.UserSegmentation, error) {
	query := `
		SELECT us.id, us.user_id, us.segmentation_id, us.data, us.created_at,
		       s.id, s.segmentation_type_id, s.name, st.name
		FROM user_segmentations us
		LEFT JOIN segmentations s ON us.segmentation_id = s.id
		LEFT JOIN segmentation_types st ON s.segmentation_type_id = st.id
		WHERE us.user_id = $1
		ORDER BY us.created_at DESC
	`

	rows, err := r.db.Query(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("failed to query user segmentations: %w", err)
	}
	defer rows.Close()

	var userSegmentations []*domain.UserSegmentation
	for rows.Next() {
		var us domain.UserSegmentation
		var segID *int64
		var segTypeID *int32
		var segName *string
		var segTypeName *string
		var data []byte

		err := rows.Scan(
			&us.ID,
			&us.UserID,
			&us.SegmentationID,
			&data,
			&us.CreatedAt,
			&segID,
			&segTypeID,
			&segName,
			&segTypeName,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan user segmentation row: %w", err)
		}

		if len(data) > 0 {
			if err := json.Unmarshal(data, &us.Data); err != nil {
				us.Data = nil
			}
		}

		if segID != nil && segTypeID != nil && segName != nil {
			us.Segmentation = &domain.Segmentation{
				ID:                 int32(*segID),
				SegmentationTypeID: *segTypeID,
				Name:               *segName,
			}

			if segTypeName != nil {
				us.Segmentation.SegmentationType = &domain.SegmentationType{
					ID:   *segTypeID,
					Name: *segTypeName,
				}
			}
		}

		if segTypeName != nil {
			us.Segmentation.SegmentationType = &domain.SegmentationType{
				ID:   *segTypeID,
				Name: *segTypeName,
			}
		}

		userSegmentations = append(userSegmentations, &us)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating user segmentation rows: %w", err)
	}
	return userSegmentations, nil
}

func (r *Repository) CreateUserSegmentation(ctx context.Context, us *domain.UserSegmentation) error {
	query := `INSERT INTO user_segmentations (user_id, segmentation_id, data) VALUES ($1, $2, $3) RETURNING id, created_at`

	jsonData, err := json.Marshal(us.Data)
	if err != nil {
		return fmt.Errorf("failed to marshal user segmentation data: %w", err)
	}

	return r.db.QueryRow(ctx, query, us.UserID, us.SegmentationID, jsonData).Scan(&us.ID, &us.CreatedAt)
}

// Helper methods for consumer service
func (r *Repository) GetOrCreateUser(ctx context.Context, userID string) (*domain.User, error) {
	// Convert string userID to int64
	userIDInt, err := strconv.ParseInt(userID, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid user ID format: %w", err)
	}

	user, err := r.GetUserByID(ctx, userIDInt)
	if err != nil && err.Error() == "user not found" {
		// User doesn't exist, create new one
		if err := r.CreateUser(ctx, userIDInt); err != nil {
			return nil, fmt.Errorf("failed to create user: %w", err)
		}
		// Fetch the created user
		return r.GetUserByID(ctx, userIDInt)
	}
	return user, err
}

func (r *Repository) CreateUser(ctx context.Context, userID int64) error {
	query := `INSERT INTO users (id) VALUES ($1)`
	_, err := r.db.Exec(ctx, query, userID)
	return err
}

func (r *Repository) GetOrCreateSegmentation(ctx context.Context, segTypeName string, segName string) (*domain.Segmentation, error) {
	// First get or create segmentation type
	segType, err := r.GetSegmentationTypeByName(ctx, segTypeName)
	if err != nil && err.Error() == "segmentation type not found" {
		// Create new segmentation type
		segType = &domain.SegmentationType{Name: segTypeName}
		if err := r.CreateSegmentationType(ctx, segType); err != nil {
			return nil, fmt.Errorf("failed to create segmentation type: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("failed to get segmentation type: %w", err)
	}

	// Now get or create segmentation
	segmentations, err := r.GetSegmentationsByType(ctx, segType.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to query segmentations: %w", err)
	}

	// Look for existing segmentation by name
	for _, seg := range segmentations {
		if seg.Name == segName {
			return seg, nil
		}
	}

	// Create new segmentation
	segmentation := &domain.Segmentation{
		SegmentationTypeID: segType.ID,
		Name:               segName,
	}

	if err := r.CreateSegmentation(ctx, segmentation); err != nil {
		return nil, fmt.Errorf("failed to create segmentation: %w", err)
	}

	return segmentation, nil
}
