package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/services/notification-service/internal/repository"
	notificationService "github.com/SudarshanMoger-2003/FinStream/services/notification-service/internal/service"
	"github.com/SudarshanMoger-2003/FinStream/shared/event"
	kafkaClient "github.com/SudarshanMoger-2003/FinStream/shared/kafka"
	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env found; using environment variables")
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	dbPort, err := getPostgresPort()
	if err != nil {
		log.Fatal(err)
	}

	db, err := postgres.NewConnection(ctx, postgres.Connection{
		Host:     os.Getenv("POSTGRES_HOST"),
		Port:     dbPort,
		Database: os.Getenv("NOTIFICATION_DB_NAME"),
		User:     os.Getenv("NOTIFICATION_DB_USER"),
		Password: os.Getenv("NOTIFICATION_DB_PASSWORD"),
	})
	if err != nil {
		log.Fatal("Notification database connection failed:", err)
	}
	defer db.Close()

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	if len(brokers) == 0 || brokers[0] == "" {
		log.Fatal("KAFKA_BROKERS is not configured")
	}

	topic := os.Getenv("KAFKA_WALLET_TOPIC")
	if topic == "" {
		log.Fatal("KAFKA_WALLET_TOPIC is not configured")
	}

	repo := repository.NewNotificationRepository(db)
	appService := notificationService.NewNotificationService(repo)

	log.Println("Starting Notification Service Kafka consumer")

	if err := consumeEvents(ctx, brokers, topic, appService); err != nil {
		log.Fatal("Notification consumer stopped:", err)
	}
}

func consumeEvents(
	ctx context.Context,
	brokers []string,
	topic string,
	appService *notificationService.NotificationService,
) error {
	consumer := kafkaClient.NewConsumer(
		brokers,
		topic,
		"notification-service-group",
	)
	defer consumer.Close()

	log.Println("Listening to Kafka topic:", topic)

	for {
		message, err := consumer.Read(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				log.Println("Notification consumer shutting down")
				return nil
			}

			return fmt.Errorf("read Kafka message: %w", err)
		}

		var envelope event.Envelope

		if err := json.Unmarshal(message.Value, &envelope); err != nil {
			return fmt.Errorf("decode Kafka event: %w", err)
		}

		if err := appService.ProcessEvent(ctx, envelope); err != nil {
			// Stop instead of committing later messages past this failure.
			// Restarting will allow this message to be processed again.
			return fmt.Errorf(
				"process event %s (%s): %w",
				envelope.EventType,
				envelope.EventID,
				err,
			)
		}

		if err := consumer.Commit(ctx, message); err != nil {
			return fmt.Errorf("commit Kafka message: %w", err)
		}

		log.Printf(
			"Processed event: type=%s event_id=%s",
			envelope.EventType,
			envelope.EventID,
		)
	}
}

func getPostgresPort() (int, error) {
	port := 5432

	if value := os.Getenv("POSTGRES_PORT"); value != "" {
		if _, err := fmt.Sscanf(value, "%d", &port); err != nil {
			return 0, fmt.Errorf("invalid POSTGRES_PORT: %w", err)
		}
	}

	return port, nil
}
