-- Create segmentations table
CREATE TABLE segmentations (
    id BIGSERIAL PRIMARY KEY,
    segmentation_type_id INT NOT NULL REFERENCES segmentation_types(id),
    name VARCHAR(255) NOT NULL,
    UNIQUE (segmentation_type_id, name)
);