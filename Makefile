POSTGRES_USER=postgres
POSTGRES_PASSWORD=password
POSTGRES_DB=appdb
DATABASE_URL="postgres://${POSTGRES_USER}:${POSTGRES_PASSWORD}@localhost:5432/${POSTGRES_DB}?sslmode=disable"

migrate-apply:
	migrate -path migrations -database "${DATABASE_URL}" up
migrate-rollback:
	migrate -path migrations -database "${DATABASE_URL}" down

create-topic:
		docker-compose -f docker-compose-infra.yaml exec kafka \
		kafka-topics \
		--create \
		--topic segmentations \
		--bootstrap-server kafka:9092 \
		--partitions 10 \
		--replication-factor 1
	
up-infra:
	docker-compose --profile infra up -d

up-ms:
	docker-compose --profile app --profile infra up -d