-- Create indexes for performance optimization
CREATE INDEX idx_user_segmentations_user
    ON user_segmentations(user_id);

CREATE INDEX idx_segmentations_type
    ON segmentations(segmentation_type_id);

-- Optimization for querying JSONB data
CREATE INDEX idx_user_segmentations_data
    ON user_segmentations USING GIN (data);