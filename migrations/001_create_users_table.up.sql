-- Create users table
CREATE TABLE users (
    id BIGINT PRIMARY KEY,
    created_at TIMESTAMP DEFAULT now()
);