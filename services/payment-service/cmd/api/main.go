
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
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

	if brokers[0] == "" || topic == "" {
		log.Fatal("Kafka configuration missing")
	}

	producer := kafkaClient.NewProducer(brokers, topic)
	defer producer.Close()

	paymentID := uuid.NewString()

	paymentData := event.PaymentInitiatedData{
		PaymentID:        paymentID,
    	SenderWalletID:   "11111111-1111-4111-8111-111111111111",
    	ReceiverWalletID: "22222222-2222-4222-8222-222222222222",
    	Amount:           200000,
    	Currency:         "INR",
	}

	data, err := json.Marshal(paymentData)
	if err != nil {
		log.Fatal("Failed to marshal payment data:", err)
	}

	message := event.Envelope{
		EventID:       uuid.NewString(),
		EventType:     "payment.initiated",
		EventVersion:  1,
		OccurredAt:    time.Now().UTC(),
		Producer:      "payment-service",
		CorrelationID: paymentID,
		AggregateID:   paymentID,
		Data:          data,
	}

	payload, err := json.Marshal(message)
	if err != nil {
		log.Fatal("Failed to marshal event:", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := producer.Publish(ctx, paymentID, payload); err != nil {
		log.Fatal("Failed to publish event:", err)
	}

	log.Println("Payment event published successfully")
	log.Println("Payment ID:", paymentID)
	log.Println("Event Type:", message.EventType)
}
