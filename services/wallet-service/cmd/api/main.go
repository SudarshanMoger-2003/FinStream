package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/joho/godotenv"

	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/repository"
	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/service"
	"github.com/SudarshanMoger-2003/FinStream/shared/postgres"
)

type CreateWalletRequest struct {
	CustomerID string `json:"customer_id"`
	Currency   string `json:"currency"`
}

type FundWalletRequest struct {
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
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
	if err != nil || port <= 0 || port > 65535 {
		log.Fatal("Invalid POSTGRES_PORT")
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

	// Initialize repositories.
	walletRepo := repository.NewWalletRepository(db)
	walletQueryRepo := repository.NewWalletQueryRepository(db)

	// Initialize service.
	walletService := service.NewWalletService(
		walletRepo,
		walletQueryRepo,
	)

	mux := http.NewServeMux()

	// Health check.
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Ping(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status":   "unhealthy",
				"database": "disconnected",
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]string{
			"status":   "healthy",
			"service":  "wallet-service",
			"database": "connected",
		})
	})

	// Get wallet by ID.
	mux.HandleFunc("GET /api/v1/wallets/{id}", func(w http.ResponseWriter, r *http.Request) {
		wallet, err := walletService.GetWalletByID(
			r.Context(),
			r.PathValue("id"),
		)

		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				writeJSON(w, http.StatusNotFound, map[string]string{
					"error": "wallet not found",
				})
				return
			}

			if strings.Contains(strings.ToLower(err.Error()), "invalid wallet id") {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "invalid wallet ID",
				})
				return
			}

			log.Println("Get wallet error:", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"error": "failed to fetch wallet",
			})
			return
		}

		writeJSON(w, http.StatusOK, wallet)
	})

	// Get wallet balance.
	mux.HandleFunc("GET /api/v1/wallets/{id}/balance", func(w http.ResponseWriter, r *http.Request) {
		balance, err := walletService.GetWalletBalance(
			r.Context(),
			r.PathValue("id"),
		)

		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				writeJSON(w, http.StatusNotFound, map[string]string{
					"error": "wallet not found",
				})
				return
			}

			if strings.Contains(strings.ToLower(err.Error()), "invalid wallet id") {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "invalid wallet ID",
				})
				return
			}

			log.Println("Get wallet balance error:", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{
				"error": "failed to fetch wallet balance",
			})
			return
		}

		writeJSON(w, http.StatusOK, balance)
	})

	// Create wallet.
	mux.HandleFunc("POST /api/v1/wallets", func(w http.ResponseWriter, r *http.Request) {
		var req CreateWalletRequest

		if err := decodeJSON(w, r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
			return
		}

		if strings.TrimSpace(req.CustomerID) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "customer_id is required",
			})
			return
		}

		wallet, err := walletService.CreateWallet(
			r.Context(),
			req.CustomerID,
			req.Currency,
		)

		if err != nil {
			if errors.Is(err, repository.ErrWalletAlreadyExists) {
				writeJSON(w, http.StatusConflict, map[string]string{
					"error": err.Error(),
				})
				return
			}

			if strings.Contains(strings.ToLower(err.Error()), "invalid customer id") {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "invalid customer ID",
				})
				return
			}

			log.Println("Create wallet error:", err)
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusCreated, wallet)
	})

	// Fund wallet.
	mux.HandleFunc("POST /api/v1/wallets/{wallet_id}/fund", func(w http.ResponseWriter, r *http.Request) {
		var req FundWalletRequest

		if err := decodeJSON(w, r, &req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
			return
		}

		if req.Amount <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "amount must be positive",
			})
			return
		}

		if strings.TrimSpace(req.Currency) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "currency is required",
			})
			return
		}

		idempotencyKey := strings.TrimSpace(
			r.Header.Get("Idempotency-Key"),
		)

		if idempotencyKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "Idempotency-Key header is required",
			})
			return
		}

		result, err := walletService.FundWallet(
			r.Context(),
			r.PathValue("wallet_id"),
			req.Amount,
			req.Currency,
			idempotencyKey,
		)

		if err != nil {
			if errors.Is(err, repository.ErrIdempotencyConflict) {
				writeJSON(w, http.StatusConflict, map[string]string{
					"error": err.Error(),
				})
				return
			}

			if errors.Is(err, pgx.ErrNoRows) {
				writeJSON(w, http.StatusNotFound, map[string]string{
					"error": "wallet not found",
				})
				return
			}

			if strings.Contains(strings.ToLower(err.Error()), "invalid wallet id") {
				writeJSON(w, http.StatusBadRequest, map[string]string{
					"error": "invalid wallet ID",
				})
				return
			}

			log.Println("Fund wallet error:", err)
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusOK, result)
	})


mux.HandleFunc(
    "POST /api/v1/wallets/{wallet_id}/reserve",
    func(w http.ResponseWriter, r *http.Request) {

        r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

        var req struct {
            PaymentID string `json:"payment_id"`
            Amount    int64  `json:"amount"`
            Currency  string `json:"currency"`
        }

        decoder := json.NewDecoder(r.Body)
        decoder.DisallowUnknownFields()

        if err := decoder.Decode(&req); err != nil {
            writeJSON(w, http.StatusBadRequest, map[string]string{
                "error": "invalid request body",
            })
            return
        }

        if req.PaymentID == "" {
            writeJSON(w, http.StatusBadRequest, map[string]string{
                "error": "payment_id is required",
            })
            return
        }

        if req.Amount <= 0 {
            writeJSON(w, http.StatusBadRequest, map[string]string{
                "error": "amount must be positive",
            })
            return
        }

        if req.Currency == "" {
            writeJSON(w, http.StatusBadRequest, map[string]string{
                "error": "currency is required",
            })
            return
        }

        err := walletService.ReserveFunds(
            r.Context(),
            req.PaymentID,
            r.PathValue("wallet_id"),
            req.Amount,
            req.Currency,
        )

        if err != nil {
            switch {
            case errors.Is(err, pgx.ErrNoRows):
                writeJSON(w, http.StatusNotFound, map[string]string{
                    "error": "wallet not found",
                })

            case strings.Contains(err.Error(), "insufficient funds"):
                writeJSON(w, http.StatusUnprocessableEntity, map[string]string{
                    "error": err.Error(),
                })

            default:
                writeJSON(w, http.StatusBadRequest, map[string]string{
                    "error": err.Error(),
                })
            }
            return
        }

        writeJSON(w, http.StatusOK, map[string]string{
            "payment_id": req.PaymentID,
            "wallet_id":  r.PathValue("wallet_id"),
            "status":     "RESERVED",
        })
    },
)


mux.HandleFunc(
	"POST /api/v1/wallets/{wallet_id}/release",
	func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			PaymentID string `json:"payment_id"`
		}

		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "invalid request body",
			})
			return
		}

		if req.PaymentID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "payment_id is required",
			})
			return
		}

		err := walletService.ReleaseFunds(
			r.Context(),
			req.PaymentID,
			r.PathValue("wallet_id"),
		)

		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": err.Error(),
			})
			return
		}

		writeJSON(w, http.StatusOK, map[string]string{
			"payment_id": req.PaymentID,
			"wallet_id":  r.PathValue("wallet_id"),
			"status":     "RELEASED",
		})
	},
)



	apiPort := os.Getenv("WALLET_API_PORT")
	if apiPort == "" {
		apiPort = "8081"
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
		log.Println("Wallet Service API starting on port", apiPort)

		if err := server.ListenAndServe(); err != nil &&
			err != http.ErrServerClosed {
			log.Fatal("HTTP server failed:", err)
		}
	}()

	<-ctx.Done()

	log.Println("Shutting down Wallet Service API...")

	shutdownCtx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Println("HTTP shutdown error:", err)
	}
}

// decodeJSON decodes exactly one JSON object with a 1 MB size limit.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(dst); err != nil {
		return errors.New("invalid request body")
	}

	var extra json.RawMessage
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("request must contain only one JSON object")
	}

	return nil
}

// writeJSON writes a JSON HTTP response.
func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Println("Failed to encode response:", err)
	}
}
