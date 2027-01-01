package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/services/payment-service/internal/repository"
	"github.com/SudarshanMoger-2003/FinStream/shared/event"
	kafkaClient "github.com/SudarshanMoger-2003/FinStream/shared/kafka"
	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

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
		log.Fatal("Payment database connection failed:", err)
	}
	defer db.Close()

	repo := repository.NewPaymentRepository(db)

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	topic := os.Getenv("KAFKA_WALLET_TOPIC")

	if len(brokers) == 0 || brokers[0] == "" || topic == "" {
		log.Fatal("Kafka configuration missing")
	}

	consumer := kafkaClient.NewConsumer(
		brokers, topic, "payment-service-group",
	)
	defer consumer.Close()

	log.Println("Payment status worker started")
	log.Println("Listening to:", topic)

	for {
		message, err := consumer.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("Payment worker shutting down")
				return
			}
			log.Println("Kafka read error:", err)
			time.Sleep(time.Second)
			continue
		}

		var envelope event.Envelope
		if err := json.Unmarshal(message.Value, &envelope); err != nil {
			log.Println("Invalid event envelope; skipping:", err)
			if commitErr := consumer.Commit(ctx, message); commitErr != nil {
				log.Println("Offset commit failed:", commitErr)
			}
			continue
		}

		var paymentID string
		var status string

		switch envelope.EventType {
		case event.WalletDebited:
			var data event.WalletDebitedData
			if err := json.Unmarshal(envelope.Data, &data); err != nil {
				log.Println("Invalid wallet.debited payload:", err)
				continue
			}
			paymentID = data.PaymentID
			status = "PROCESSING"

		case event.WalletCredited:
			var data event.WalletCreditedData
			if err := json.Unmarshal(envelope.Data, &data); err != nil {
				log.Println("Invalid wallet.credited payload:", err)
				continue
			}

			paymentID = data.PaymentID

			payment, err := repo.Get(ctx, paymentID)
			if err != nil {
				// This event might be unrelated to a payment known to this service.
				log.Println("Could not find payment for wallet event:", paymentID, err)
				if commitErr := consumer.Commit(ctx, message); commitErr != nil {
					log.Println("Offset commit failed:", commitErr)
				}
				continue
			}

			// A credit to the receiver means the transfer has completed.
			// A credit to the sender may instead be a reservation release.
			if data.WalletID == payment.ReceiverWalletID {
				status = "COMPLETED"
			}

		case event.PaymentFailed:
			var data event.PaymentFailedData

			if err := json.Unmarshal(envelope.Data, &data); err != nil {
				log.Println("Invalid payment.failed payload:", err)
				continue
			}

			paymentID = data.PaymentID
			status = "FAILED"

			log.Println(
				"Payment failed:",
				paymentID,
				"Reason:",
				data.Reason,
			)

		default:
			if err := consumer.Commit(ctx, message); err != nil {
				log.Println("Offset commit failed:", err)
			}
			continue
		}

		if status != "" {
			if err := repo.UpdateStatus(ctx, paymentID, status); err != nil {
				log.Println("Payment status update failed:", paymentID, err)
				continue
			}

			log.Println("Payment status updated:", paymentID, status)
		}

		if err := consumer.Commit(ctx, message); err != nil {
			log.Println("Offset commit failed:", err)
		}
	}
}
