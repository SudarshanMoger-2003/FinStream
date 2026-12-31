
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/shared/event"
	kafkaClient "github.com/SudarshanMoger-2003/FinStream/shared/kafka"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env found; using environment variables")
	}

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	topic := os.Getenv("KAFKA_PAYMENT_TOPIC")

	groupID := "wallet-service-group"

	if brokers[0] == "" || topic == "" {
		log.Fatal("Kafka configuration missing")
	}

	consumer := kafkaClient.NewConsumer(
		brokers,
		topic,
		groupID,
	)
	defer consumer.Close()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	log.Println("Wallet Service worker started")
	log.Println("Listening to:", topic)
	log.Println("Consumer group:", groupID)

	for {
		message, err := consumer.Read(ctx)

		if err != nil {
			if ctx.Err() != nil {
				log.Println("Wallet worker shutting down")
				return
			}

			log.Println("Kafka read error:", err)
			continue
		}

		var envelope event.Envelope

		if err := json.Unmarshal(message.Value, &envelope); err != nil {
			log.Println("Invalid event envelope:", err)
			continue
		}

		if envelope.EventType != "payment.initiated" {
			log.Println("Ignoring event:", envelope.EventType)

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

		log.Println("===================================")
		log.Println("PAYMENT EVENT RECEIVED")
		log.Println("Event ID:", envelope.EventID)
		log.Println("Payment ID:", payment.PaymentID)
		log.Println("Sender:", payment.SenderWalletID)
		log.Println("Receiver:", payment.ReceiverWalletID)
		log.Println("Amount:", payment.Amount)
		log.Println("Currency:", payment.Currency)
		log.Println("===================================")

		if err := consumer.Commit(ctx, message); err != nil {
			log.Println("Offset commit failed:", err)
		}
	}
}
