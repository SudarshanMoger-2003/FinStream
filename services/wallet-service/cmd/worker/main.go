package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/joho/godotenv"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/repository"
	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/service"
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

	port, err := strconv.Atoi(os.Getenv("POSTGRES_PORT"))
	if err != nil {
		log.Fatal("Invalid POSTGRES_PORT:", err)
	}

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

	repo := repository.NewWalletRepository(db)
	queryRepo := repository.NewWalletQueryRepository(db)

	walletService := service.NewWalletService(
		repo,
		queryRepo,
	)

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	topic := os.Getenv("KAFKA_PAYMENT_TOPIC")

	if len(brokers) == 0 || brokers[0] == "" || topic == "" {
		log.Fatal("Kafka configuration missing")
	}

	consumer := kafkaClient.NewConsumer(
		brokers,
		topic,
		"wallet-service-group",
	)
	defer consumer.Close()

	log.Println("Wallet Service worker started")
	log.Println("Listening to:", topic)

	for {
		message, err := consumer.Read(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("Wallet worker shutting down")
				return
			}

			log.Println("Kafka read error:", err)
			time.Sleep(time.Second)
			continue
		}

		var envelope event.Envelope

		if err := json.Unmarshal(message.Value, &envelope); err != nil {
			log.Println("Invalid event envelope:", err)
			continue
		}

		if envelope.EventType != "payment.initiated" {
			if err := consumer.Commit(ctx, message); err != nil {
				log.Println("Offset commit failed:", err)
			}
			continue
		}

		var payment event.PaymentInitiatedData

		if err := json.Unmarshal(envelope.Data, &payment); err != nil {
			log.Println("Invalid payment payload:", err)
			continue
		}

		log.Println("Processing payment:", payment.PaymentID)

		err = walletService.ReserveFunds(
			ctx,
			payment.PaymentID,
			payment.SenderWalletID,
			payment.Amount,
			payment.Currency,
		)

		if err != nil {
			if errors.Is(err, repository.ErrInsufficientFunds) {
				log.Println("Payment rejected: insufficient funds:", payment.PaymentID)

				if failureErr := walletService.RecordPaymentFailed(
					ctx,
					payment.PaymentID,
					payment.SenderWalletID,
					payment.Amount,
					payment.Currency,
				); failureErr != nil {
					log.Println("Failed to record payment failure:", failureErr)
					continue
				}

				if commitErr := consumer.Commit(ctx, message); commitErr != nil {
					log.Println("Failed to commit rejected payment:", commitErr)
					continue
				}

				log.Println("PAYMENT FAILED - INSUFFICIENT FUNDS:", payment.PaymentID)
				continue
			}

			log.Println("Wallet reservation failed; message will be retried:", err)
			continue
		}

		if err := walletService.CompleteTransfer(
			ctx,
			payment.PaymentID,
			payment.ReceiverWalletID,
		); err != nil {
			log.Println("Failed to complete transfer:", err)
			continue
		}

		if err := consumer.Commit(ctx, message); err != nil {
			log.Println("Offset commit failed:", err)
			continue
		}

		log.Println("WALLET FUNDS RESERVED SUCCESSFULLY")
		log.Println("Payment ID:", payment.PaymentID)
		log.Println("Amount:", payment.Amount)
	}
}
