package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/services/payment-service/internal/repository"
	"github.com/SudarshanMoger-2003/FinStream/shared/event"
	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

type Server struct {
	payments *repository.PaymentRepository
}

type CreatePaymentRequest struct {
	SenderWalletID   string `json:"sender_wallet_id"`
	ReceiverWalletID string `json:"receiver_wallet_id"`
	Amount           int64  `json:"amount"`
	Currency         string `json:"currency"`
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
	app := &Server{payments: repo}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", app.health)
	mux.HandleFunc("POST /api/v1/payments", app.createPayment)
	mux.HandleFunc("GET /api/v1/payments/{payment_id}", app.getPayment)

	apiPort := os.Getenv("PAYMENT_API_PORT")
	if apiPort == "" {
		apiPort = "8082"
	}

	server := &http.Server{
		Addr:              ":" + apiPort,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Println("Payment API listening on port", apiPort)
		if err := server.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Fatal("Payment API failed:", err)
		}
	}()

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Println("Payment API shutdown error:", err)
	}
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"service": "payment-service",
		"status":  "healthy",
	})
}

func (s *Server) createPayment(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 255 {
		writeError(w, http.StatusBadRequest,
			"Idempotency-Key header is required (maximum 255 characters)")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	var req CreatePaymentRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid request body")
		return
	}

	if !validUUID(req.SenderWalletID) ||
		!validUUID(req.ReceiverWalletID) {
		writeError(w, http.StatusBadRequest, "Invalid wallet ID")
		return
	}

	if req.SenderWalletID == req.ReceiverWalletID {
		writeError(w, http.StatusBadRequest,
			"Sender and receiver wallets must be different")
		return
	}

	if req.Amount <= 0 {
		writeError(w, http.StatusBadRequest,
			"Amount must be greater than zero")
		return
	}

	req.Currency = strings.ToUpper(strings.TrimSpace(req.Currency))
	if len(req.Currency) != 3 {
		writeError(w, http.StatusBadRequest,
			"Currency must be a three-character code")
		return
	}

	paymentID := uuid.NewString()

	paymentData := event.PaymentInitiatedData{
		PaymentID:        paymentID,
		SenderWalletID:   req.SenderWalletID,
		ReceiverWalletID: req.ReceiverWalletID,
		Amount:           req.Amount,
		Currency:         req.Currency,
	}

	data, err := json.Marshal(paymentData)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Could not encode payment")
		return
	}

	envelope := event.Envelope{
		EventID:       uuid.NewString(),
		EventType:     event.PaymentInitiated,
		EventVersion:  1,
		OccurredAt:    time.Now().UTC(),
		Producer:      "payment-service",
		CorrelationID: paymentID,
		AggregateID:   paymentID,
		Data:          data,
	}

	payload, err := json.Marshal(envelope)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Could not encode event")
		return
	}

	payment, created, err := s.payments.Create(
		r.Context(),
		paymentID,
		key,
		req.SenderWalletID,
		req.ReceiverWalletID,
		req.Amount,
		req.Currency,
		envelope.EventID,
		payload,
	)

	if errors.Is(err, repository.ErrIdempotencyConflict) {
		writeError(w, http.StatusConflict,
			"Idempotency key was already used with different payment details")
		return
	}

	if err != nil {
		log.Println("Create payment failed:", err)
		writeError(w, http.StatusInternalServerError, "Could not create payment")
		return
	}

	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}

	writeJSON(w, status, map[string]interface{}{
		"message": "Payment accepted",
		"created": created,
		"payment": payment,
	})
}

func (s *Server) getPayment(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("payment_id")
	if !validUUID(id) {
		writeError(w, http.StatusBadRequest, "Invalid payment ID")
		return
	}

	payment, err := s.payments.Get(r.Context(), id)
	if errors.Is(err, repository.ErrPaymentNotFound) {
		writeError(w, http.StatusNotFound, "Payment not found")
		return
	}
	if err != nil {
		log.Println("Get payment failed:", err)
		writeError(w, http.StatusInternalServerError, "Could not retrieve payment")
		return
	}

	writeJSON(w, http.StatusOK, payment)
}

func validUUID(value string) bool {
	_, err := uuid.Parse(value)
	return err == nil
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Println("JSON response error:", err)
	}
}
