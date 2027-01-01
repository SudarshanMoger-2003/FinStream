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

	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/repository"
	kafkaClient "github.com/SudarshanMoger-2003/FinStream/shared/kafka"
	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env found; using environment variables")
	}

	batchSize, err := strconv.Atoi(os.Getenv("OUTBOX_BATCH_SIZE"))
	if err != nil || batchSize <= 0 {
		batchSize = 10
	}

	pollInterval, err := time.ParseDuration(os.Getenv("OUTBOX_POLL_INTERVAL"))
	if err != nil || pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}

	leaseDuration, err := time.ParseDuration(os.Getenv("OUTBOX_LEASE_DURATION"))
	if err != nil || leaseDuration <= 0 {
		leaseDuration = 30 * time.Second
	}

	port, err := strconv.Atoi(os.Getenv("POSTGRES_PORT"))
	if err != nil {
		log.Fatal("Invalid POSTGRES_PORT:", err)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	db, err := postgres.NewConnection(ctx, postgres.Connection{
		Host:     os.Getenv("POSTGRES_HOST"),
		Port:     port,
		Database: os.Getenv("WALLET_DB_NAME"),
		User:     os.Getenv("WALLET_DB_USER"),
		Password: os.Getenv("WALLET_DB_PASSWORD"),
	})
	if err != nil {
		log.Fatal("PostgreSQL connection failed:", err)
	}
	defer db.Close()

	repo := repository.NewOutboxRepository(db)

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	topic := os.Getenv("KAFKA_WALLET_TOPIC")

	if len(brokers) == 0 || brokers[0] == "" || topic == "" {
		log.Fatal("Kafka configuration missing")
	}

	producer := kafkaClient.NewProducer(brokers, topic)
	defer producer.Close()

	log.Println("===================================")
	log.Println("Outbox Publisher started")
	log.Println("Kafka topic:", topic)
	log.Println("Batch size:", batchSize)
	log.Println("Poll interval:", pollInterval)
	log.Println("===================================")

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		if err := publishPendingEvents(
			ctx,
			repo,
			producer,
			batchSize,
			leaseDuration,
		); err != nil {
			if ctx.Err() != nil {
				log.Println("Outbox publisher shutting down")
				return
			}
			log.Println("Outbox publishing error:", err)
		}

		select {
		case <-ctx.Done():
			log.Println("Outbox publisher shutting down")
			return
		case <-ticker.C:
		}
	}
}

func publishPendingEvents(
	ctx context.Context,
	repo *repository.OutboxRepository,
	producer *kafkaClient.Producer,
	batchSize int,
	leaseDuration time.Duration,
) error {

	events, err := repo.ClaimPendingEvents(
		ctx,
		batchSize,
		leaseDuration,
	)
	if err != nil {
		return err
	}

	for _, event := range events {
		err := producer.Publish(
			ctx,
			event.AggregateID.String(),
			event.Payload,
		)

		if err != nil {
			log.Printf(
				"Failed to publish event %s: %v",
				event.ID,
				err,
			)

			if releaseErr := repo.ReleaseClaim(ctx, event.ID); releaseErr != nil {
				log.Printf(
					"Failed to release event %s: %v",
					event.ID,
					releaseErr,
				)
			}

			continue
		}

		if err := repo.MarkPublished(ctx, event.ID); err != nil {
			log.Printf(
				"Event published but database update failed: %s: %v",
				event.ID,
				err,
			)
			continue
		}

		log.Println("OUTBOX EVENT PUBLISHED")
		log.Println("Event ID:", event.ID)
		log.Println("Event Type:", event.EventType)
		log.Println("Aggregate ID:", event.AggregateID)
	}

	return nil
}
