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
	"syscall"
	"time"

	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/services/notification-service/internal/repository"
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

	dbPort := 5432
	if value := os.Getenv("POSTGRES_PORT"); value != "" {
		var err error
		dbPort, err = strconv.Atoi(value)
		if err != nil {
			log.Fatal("Invalid POSTGRES_PORT:", err)
		}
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

	notificationRepo := repository.NewNotificationRepository(db)

	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status": "unhealthy",
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]string{
			"status":   "healthy",
			"service":  "notification-service",
			"database": "connected",
		})
	})

	mux.HandleFunc("GET /api/v1/notifications", func(w http.ResponseWriter, r *http.Request) {
		walletID := r.URL.Query().Get("wallet_id")
		if walletID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "wallet_id query parameter is required",
			})
			return
		}

		limit := 50

		if value := r.URL.Query().Get("limit"); value != "" {
			parsedLimit, err := strconv.Atoi(value)
			if err != nil || parsedLimit < 1 || parsedLimit > 100 {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "limit must be between 1 and 100",
				})
				return
			}
			limit = parsedLimit
		}

		notifications, err := notificationRepo.GetByWalletID(
			r.Context(),
			walletID,
			limit,
		)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]any{
			"wallet_id":     walletID,
			"count":         len(notifications),
			"notifications": notifications,
		})
	})

	apiPort := os.Getenv("NOTIFICATION_API_PORT")
	if apiPort == "" {
		apiPort = "8084"
	}

	server := &http.Server{
		Addr:              ":" + apiPort,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Println("Notification API starting on port", apiPort)

		if err := server.ListenAndServe(); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			log.Fatal("Notification API failed:", err)
		}
	}()

	<-ctx.Done()

	log.Println("Shutting down Notification API...")

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Println("Shutdown error:", err)
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Println("JSON encoding error:", err)
	}
}
