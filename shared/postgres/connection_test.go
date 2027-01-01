package postgres

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/joho/godotenv"
)

func TestPostgresConnection(t *testing.T) {
	// The test runs from shared/postgres, so the root .env is two levels up.
	// Ignore the error because CI or developers may provide environment variables directly.
	_ = godotenv.Load("../../.env")

	port, err := strconv.Atoi(os.Getenv("POSTGRES_PORT"))
	if err != nil {
		t.Fatalf("Invalid POSTGRES_PORT: %v", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	pool, err := NewConnection(ctx, Connection{
		Host:     os.Getenv("POSTGRES_HOST"),
		Port:     port,
		Database: os.Getenv("WALLET_DB_NAME"),
		User:     os.Getenv("WALLET_DB_USER"),
		Password: os.Getenv("WALLET_DB_PASSWORD"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	t.Log("Wallet PostgreSQL connection successful")
}
