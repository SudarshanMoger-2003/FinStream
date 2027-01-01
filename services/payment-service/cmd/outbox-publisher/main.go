package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	kafkaClient "github.com/SudarshanMoger-2003/FinStream/shared/kafka"
	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

type OutboxEvent struct {
	ID          string
	AggregateID string
	Payload     []byte
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env found; using environment variables")
	}

	ctx, stop := signal.NotifyContext(
		context.Background(), os.Interrupt, syscall.SIGTERM,
	)
	defer stop()

	port, err := strconv.Atoi(os.Getenv("POSTGRES_PORT"))
	if err != nil {
		log.Fatal("Invalid POSTGRES_PORT:", err)
	}

	db, err := postgres.NewConnection(ctx, postgres.Connection{
		Host:     os.Getenv("POSTGRES_HOST"),
		Port:     port,
		Database: os.Getenv("PAYMENT_DB_NAME"),
		User:     os.Getenv("PAYMENT_DB_USER"),
		Password: os.Getenv("PAYMENT_DB_PASSWORD"),
	})
	if err != nil {
		log.Fatal("Database connection failed:", err)
	}
	defer db.Close()

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	topic := os.Getenv("KAFKA_PAYMENT_TOPIC")
	if len(brokers) == 0 || brokers[0] == "" || topic == "" {
		log.Fatal("Kafka configuration missing")
	}

	producer := kafkaClient.NewProducer(brokers, topic)
	defer producer.Close()

	batchSize := envInt("OUTBOX_BATCH_SIZE", 10)
	pollInterval := time.Duration(envInt("OUTBOX_POLL_INTERVAL", 2)) * time.Second
	leaseDuration := time.Duration(envInt("OUTBOX_LEASE_DURATION", 30)) * time.Second

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	log.Println("Payment outbox publisher started")

	for {
		if err := publishBatch(ctx, db, producer, batchSize, leaseDuration); err != nil {
			log.Println("Outbox publishing error:", err)
		}

		select {
		case <-ctx.Done():
			log.Println("Payment outbox publisher shutting down")
			return
		case <-ticker.C:
		}
	}
}

func publishBatch(
	ctx context.Context,
	db *pgxpool.Pool,
	producer *kafkaClient.Producer,
	batchSize int,
	leaseDuration time.Duration,
) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
        WITH selected AS (
            SELECT id
            FROM outbox_events
            WHERE status = 'PENDING'
              AND (locked_until IS NULL OR locked_until < NOW())
            ORDER BY created_at
            LIMIT $1
            FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_events o
        SET locked_until = NOW() + $2::interval,
            attempts = attempts + 1
        FROM selected
        WHERE o.id = selected.id
        RETURNING o.id, o.aggregate_id, o.payload
    `, batchSize, leaseDuration.String())
	if err != nil {
		return err
	}

	var events []OutboxEvent
	for rows.Next() {
		var e OutboxEvent
		if err := rows.Scan(&e.ID, &e.AggregateID, &e.Payload); err != nil {
			rows.Close()
			return err
		}
		events = append(events, e)
	}
	rows.Close()

	if err := rows.Err(); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	for _, e := range events {
		publishCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := producer.Publish(publishCtx, e.AggregateID, e.Payload)
		cancel()

		if err != nil {
			log.Println("Kafka publish failed:", e.ID, err)
			if _, releaseErr := db.Exec(ctx, `
                UPDATE outbox_events
                SET locked_until = NULL
                WHERE id = $1 AND status = 'PENDING'
            `, e.ID); releaseErr != nil {
				log.Println("Could not release outbox claim:", releaseErr)
			}
			continue
		}

		_, err = db.Exec(ctx, `
            UPDATE outbox_events
            SET status = 'PUBLISHED',
                published_at = NOW(),
                locked_until = NULL
            WHERE id = $1
        `, e.ID)
		if err != nil {
			log.Println("Could not mark event published:", e.ID, err)
			continue
		}

		log.Println("Payment event published:", e.ID)
	}

	return nil
}

func envInt(name string, fallback int) int {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}

	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}
