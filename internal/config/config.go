package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	ServiceName string
	HTTPPort    string
	GRPCPort    string
	MetricsPort string

	PostgresDSN string
	RedisAddr   string
	RedisDB     int

	KafkaBrokers []string
	KafkaTopic   string
	KafkaGroupID string

	OTLPEndpoint string

	WorkerPoolSize int
	RateLimitRPS   int
	RateLimitBurst int

	ShutdownTimeout time.Duration
}

func Load(serviceName string) Config {
	return Config{
		ServiceName: serviceName,
		HTTPPort:    getEnv("HTTP_PORT", "8080"),
		GRPCPort:    getEnv("GRPC_PORT", "9090"),
		MetricsPort: getEnv("METRICS_PORT", "2112"),

		PostgresDSN: getEnv("POSTGRES_DSN", "host=localhost user=postgres password=postgres dbname=transactions port=5432 sslmode=disable"),
		RedisAddr:   getEnv("REDIS_ADDR", "localhost:6379"),
		RedisDB:     getEnvInt("REDIS_DB", 0),

		KafkaBrokers: []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
		KafkaTopic:   getEnv("KAFKA_TOPIC", "transactions"),
		KafkaGroupID: getEnv("KAFKA_GROUP_ID", "transaction-workers"),

		OTLPEndpoint: getEnv("OTEL_EXPORTER_OTLP_ENDPOINT", "localhost:4317"),

		WorkerPoolSize: getEnvInt("WORKER_POOL_SIZE", 10),
		RateLimitRPS:   getEnvInt("RATE_LIMIT_RPS", 1000),
		RateLimitBurst: getEnvInt("RATE_LIMIT_BURST", 2000),

		ShutdownTimeout: getEnvDuration("SHUTDOWN_TIMEOUT", 30*time.Second),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
