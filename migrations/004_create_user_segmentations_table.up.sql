-- Create user_segmentations junction table
CREATE TABLE user_segmentations (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES users(id),
    segmentation_id BIGINT NOT NULL REFERENCES segmentations(id),
    data JSONB NOT NULL,
    created_at TIMESTAMP DEFAULT now()
);