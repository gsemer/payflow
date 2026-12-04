package config

import (
	"os"
	"github.com/joho/godotenv"
)

type Config struct {
	Port          string
	DATABASE_URL  string
	REDIS_ADDR    string
	KAFKA_BROKERS string
}

func Load() Config {

	_ = godotenv.Load()

	port := os.Getenv("PORT")
	databaseURL := os.Getenv("DATABASE_URL")
	redisAddr := os.Getenv("REDIS_ADDR")
	kafkaBrokers := os.Getenv("KAFKA_BROKERS")

	if port == "" {
		port = "8080"
	}

	if databaseURL == "" {
		databaseURL = "postgres://postgres:postgres@localhost:5432/payflow?sslmode=disable"
	}

	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	if kafkaBrokers == "" {
		kafkaBrokers = "localhost:9092"
	}

	return Config{
		Port:          port,
		DATABASE_URL:  databaseURL,
		REDIS_ADDR:    redisAddr,
		KAFKA_BROKERS: kafkaBrokers,
	}
}
