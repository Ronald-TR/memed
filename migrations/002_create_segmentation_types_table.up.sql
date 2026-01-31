-- Create segmentation_types table
CREATE TABLE segmentation_types (
    id SERIAL PRIMARY KEY,
    name VARCHAR(50) NOT NULL UNIQUE
);