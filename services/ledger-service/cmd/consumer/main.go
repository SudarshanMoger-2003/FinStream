package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	kafkaGo "github.com/segmentio/kafka-go"

	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

type WalletEvent struct {
	EventID   string          `json:"event_id"`
	EventType string          `json:"event_type"`
	Data      json.RawMessage `json:"data"`
}

type WalletEventData struct {
	PaymentID string `json:"payment_id"`
	WalletID  string `json:"wallet_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
}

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

	port := 5432
	if value := os.Getenv("POSTGRES_PORT"); value != "" {
		if _, err := fmt.Sscanf(value, "%d", &port); err != nil {
			log.Fatal("Invalid POSTGRES_PORT:", err)
		}
	}

	db, err := postgres.NewConnection(ctx, postgres.Connection{
		Host:     os.Getenv("POSTGRES_HOST"),
		Port:     port,
		Database: os.Getenv("LEDGER_DB_NAME"),
		User:     os.Getenv("LEDGER_DB_USER"),
		Password: os.Getenv("LEDGER_DB_PASSWORD"),
	})
	if err != nil {
		log.Fatal("Ledger database connection failed:", err)
	}
	defer db.Close()

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")

	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
		if brokers[i] == "" {
			log.Fatal("Invalid Kafka broker configuration")
		}
	}

	topic := os.Getenv("KAFKA_WALLET_TOPIC")
	if topic == "" {
		topic = "wallet.events"
	}

	reader := kafkaGo.NewReader(kafkaGo.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        "ledger-service",
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0,
	})
	defer reader.Close()

	log.Println("===================================")
	log.Println("Ledger Service Consumer started")
	log.Println("Kafka topic:", topic)
	log.Println("Consumer group: ledger-service")
	log.Println("===================================")

	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("Ledger consumer shutting down")
				return
			}

			log.Println("Kafka fetch error:", err)
			time.Sleep(time.Second)
			continue
		}

		var event WalletEvent

		if err := json.Unmarshal(message.Value, &event); err != nil {
			log.Printf("Invalid Kafka event JSON at offset %d: %v", message.Offset, err)
			return
		}

		if event.EventType != "wallet.debited" &&
			event.EventType != "wallet.credited" {
			log.Println("Ignoring unsupported event:", event.EventType)

			if err := reader.CommitMessages(ctx, message); err != nil {
				log.Fatal("Kafka offset commit failed:", err)
			}
			continue
		}

		if err := processWalletEvent(ctx, db, event); err != nil {
			log.Printf("Ledger event processing failed: %v", err)
			return
		}

		if err := reader.CommitMessages(ctx, message); err != nil {
			log.Printf("Kafka offset commit failed: %v", err)
			return
		}

		log.Println(
			"LEDGER ENTRY RECORDED",
			"Event:", event.EventID,
			"Type:", event.EventType,
		)
	}
}

func processWalletEvent(
	ctx context.Context,
	db *pgxpool.Pool,
	event WalletEvent,
) error {

	eventID, err := uuid.Parse(event.EventID)
	if err != nil {
		return fmt.Errorf("invalid event ID: %w", err)
	}

	var data WalletEventData

	if err := json.Unmarshal(event.Data, &data); err != nil {
		return fmt.Errorf("invalid wallet event data: %w", err)
	}

	walletID, err := uuid.Parse(data.WalletID)
	if err != nil {
		return fmt.Errorf("invalid wallet ID: %w", err)
	}

	paymentID, err := uuid.Parse(data.PaymentID)
	if err != nil {
		return fmt.Errorf("invalid payment ID: %w", err)
	}

	if data.Amount <= 0 || len(data.Currency) != 3 {
		return fmt.Errorf("invalid wallet event amount or currency")
	}

	entryType := ""

	switch event.EventType {
	case "wallet.debited":
		entryType = "DEBIT"

	case "wallet.credited":
		entryType = "CREDIT"

	default:
		return fmt.Errorf("unsupported event type: %s", event.EventType)
	}

	_, err = db.Exec(ctx, `
		INSERT INTO ledger_entries (
			id,
			event_id,
			wallet_id,
			payment_id,
			entry_type,
			amount,
			currency
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO NOTHING
	`,
		uuid.New(),
		eventID,
		walletID,
		paymentID,
		entryType,
		data.Amount,
		strings.ToUpper(data.Currency),
	)

	if err != nil {
		return fmt.Errorf("insert ledger entry: %w", err)
	}

	return nil
}
