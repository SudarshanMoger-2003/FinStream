package postgres

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestPostgresConnection(t *testing.T) {
	port, err := strconv.Atoi(os.Getenv("POSTGRES_PORT"))
	if err != nil {
		t.Fatal("Invalid POSTGRES_PORT")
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
