package config

import (
	"errors"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	Kafka    KafkaConfig
	HTTP     HTTPConfig
	Worker   WorkerConfig
	Database DatabaseConfig
	Redis    RedisConfig
}

type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

type HTTPConfig struct {
	Port string
}

type WorkerConfig struct {
	Count int
}

type DatabaseConfig struct {
	DSN string
}

type RedisConfig struct {
	Host     string
	Port     string
	Password string
	DB       int
}

func NewConfig() (*Config, error) {
	environment := os.Getenv("ENV")
	switch environment {
	case "prod":
		return NewConfigFromEnv()
	default:
		return NewConfigDefault(), nil
	}
}

func NewConfigFromEnv() (*Config, error) {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		return nil, errors.New("env KAFKA_BROKERS must be set")
	}

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		return nil, errors.New("env KAFKA_TOPIC must be set")
	}
	consumer_group := os.Getenv("KAFKA_CONSUMER_GROUP")
	if consumer_group == "" {
		return nil, errors.New("KAFKA_CONSUMER_GROUP must be set")
	}

	port := os.Getenv("HTTP_PORT")
	if port == "" {
		port = "8080"
	}

	worker_count, err := strconv.Atoi(os.Getenv("WORKER_COUNT"))
	if err != nil {
		worker_count = 10
	}

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://postgres:password@localhost:5432/appdb"
	}

	redisHost := os.Getenv("REDIS_HOST")
	if redisHost == "" {
		redisHost = "localhost"
	}

	redisPort := os.Getenv("REDIS_PORT")
	if redisPort == "" {
		redisPort = "6379"
	}

	redisPassword := os.Getenv("REDIS_PASSWORD")

	redisDB, err := strconv.Atoi(os.Getenv("REDIS_DB"))
	if err != nil {
		redisDB = 0
	}

	return &Config{
		Kafka: KafkaConfig{
			Brokers: strings.Split(brokers, ","),
			Topic:   topic,
			GroupID: consumer_group,
		},
		HTTP: HTTPConfig{
			Port: port,
		},
		Worker: WorkerConfig{
			Count: worker_count,
		},
		Database: DatabaseConfig{
			DSN: dsn,
		},
		Redis: RedisConfig{
			Host:     redisHost,
			Port:     redisPort,
			Password: redisPassword,
			DB:       redisDB,
		},
	}, nil
}

func NewConfigDefault() *Config {
	return &Config{
		Kafka: KafkaConfig{
			Brokers: []string{"localhost:9092"},
			Topic:   "segmentations",
			GroupID: "segmentation-consumer",
		},
		HTTP: HTTPConfig{
			Port: "8080",
		},
		Worker: WorkerConfig{
			Count: 10,
		},
		Database: DatabaseConfig{
			DSN: "postgres://postgres:password@localhost:5432/appdb",
		},
		Redis: RedisConfig{
			Host:     "localhost",
			Port:     "6379",
			Password: "",
			DB:       0,
		},
	}
}
