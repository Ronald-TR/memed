# Database Migrations

This directory contains SQL migration files for the memed application database schema.

## Setup

### Install golang-migrate CLI

```bash
# macOS
brew install golang-migrate

# Linux
curl -L https://packagecloud.io/golang-migrate/migrate/gpgkey | sudo apt-key add -
echo "deb https://packagecloud.io/golang-migrate/migrate/ubuntu/ $(lsb_release -cs) main" | sudo tee /etc/apt/sources.list.d/migrate.list
sudo apt-get update
sudo apt-get install -y migrate

# Or build from source
go install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate@latest
```

### Database Setup

Create a PostgreSQL database and set the connection string:

```bash
export DATABASE_URL="postgres://username:password@localhost:5432/dbname?sslmode=disable"
```

## Running Migrations

### Apply all migrations (up)
```bash
migrate -path migrations -database "$DATABASE_URL" up
```

### Apply one migration
```bash
migrate -path migrations -database "$DATABASE_URL" up 1
```

### Rollback all migrations (down)
```bash
migrate -path migrations -database "$DATABASE_URL" down
```

### Rollback one migration
```bash
migrate -path migrations -database "$DATABASE_URL" down 1
```

### Force a specific version
```bash
migrate -path migrations -database "$DATABASE_URL" force 1
```

### Check migration status
```bash
migrate -path migrations -database "$DATABASE_URL" version
```

## Migration Files

### 000001_create_segmentations_table.up.sql
Creates the `segmentations` table with:
- `id` (SERIAL PRIMARY KEY)
- `name` (VARCHAR(255))
- `data` (JSONB)
- `created_at` and `updated_at` timestamps
- GIN index on JSONB data for performance
- Index on name field
- Trigger for automatic `updated_at` updates

### 000002_create_doctors_table.up.sql
Creates the `doctors` table with:
- `user_id` (VARCHAR(255) PRIMARY KEY)
- `fk_segmentations` (INTEGER FOREIGN KEY referencing segmentations.id)
- `created_at` and `updated_at` timestamps
- Index on foreign key for performance
- Trigger for automatic `updated_at` updates
- Constraint to ensure user_id is not empty

## Creating New Migrations

To create a new migration:

```bash
migrate create -ext sql -dir migrations -seq create_new_table
```

This will create both up and down migration files with timestamps.

## Best Practices

1. **Always create both up and down migrations**
2. **Use transactions for complex migrations**
3. **Test migrations on a development database first**
4. **Add indexes for frequently queried columns**
5. **Use appropriate data types (JSONB for flexible data)**
6. **Add constraints for data integrity**
7. **Include created_at and updated_at timestamps**

## Database Schema

### Segmentations Table
| Column | Type | Constraints |
|--------|------|-------------|
| id | SERIAL | PRIMARY KEY |
| name | VARCHAR(255) | NOT NULL |
| data | JSONB | NOT NULL |
| created_at | TIMESTAMPTZ | DEFAULT CURRENT_TIMESTAMP |
| updated_at | TIMESTAMPTZ | DEFAULT CURRENT_TIMESTAMP |

### Doctors Table
| Column | Type | Constraints |
|--------|------|-------------|
| user_id | VARCHAR(255) | PRIMARY KEY |
| fk_segmentations | INTEGER | FOREIGN KEY → segmentations(id) ON DELETE SET NULL |
| created_at | TIMESTAMPTZ | DEFAULT CURRENT_TIMESTAMP |
| updated_at | TIMESTAMPTZ | DEFAULT CURRENT_TIMESTAMP |

## Environment Variables

```bash
# Development
export DATABASE_URL="postgres://user:password@localhost:5432/csv_kafka_emitter_dev?sslmode=disable"

# Production
export DATABASE_URL="postgres://user:password@db-host:5432/csv_kafka_emitter_prod?sslmode=require"
```