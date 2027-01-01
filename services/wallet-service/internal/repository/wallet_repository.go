package repository

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type WalletRepository struct {
	db *pgxpool.Pool
}

func NewWalletRepository(db *pgxpool.Pool) *WalletRepository {
	return &WalletRepository{db: db}
}

// ReserveFunds atomically deducts available funds and creates a reservation.
// Repeated payment IDs cannot create another reservation.
func (r *WalletRepository) ReserveFunds(
	ctx context.Context,
	paymentID string,
	walletID string,
	amount int64,
	currency string,
) error {
	paymentUUID, err := uuid.Parse(paymentID)
	if err != nil {
		return fmt.Errorf("invalid payment ID: %w", err)
	}

	walletUUID, err := uuid.Parse(walletID)
	if err != nil {
		return fmt.Errorf("invalid wallet ID: %w", err)
	}

	if amount <= 0 {
		return fmt.Errorf("amount must be positive")
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Lock the wallet to prevent concurrent spending.
	var balance int64
	var walletCurrency string
	var status string

	err = tx.QueryRow(ctx, `
		SELECT balance, currency, status
		FROM wallets
		WHERE id = $1
		FOR UPDATE
	`, walletUUID).Scan(&balance, &walletCurrency, &status)

	if err != nil {
		return fmt.Errorf("fetch wallet: %w", err)
	}

	if status != "ACTIVE" {
		return fmt.Errorf("wallet is not active")
	}

	if walletCurrency != currency {
		return fmt.Errorf("currency mismatch")
	}

	if balance < amount {
		return fmt.Errorf("insufficient funds")
	}

	// Insert reservation first. The unique payment_id protects
	// against duplicate processing.
	reservationID := uuid.New()

	_, err = tx.Exec(ctx, `
		INSERT INTO wallet_reservations (
			id, payment_id, wallet_id, amount, currency, status
		)
		VALUES ($1, $2, $3, $4, $5, 'RESERVED')
	`, reservationID, paymentUUID, walletUUID, amount, currency)

	if err != nil {
		if pgErr, ok := err.(*pgconn.PgError); ok && pgErr.Code == "23505" {
			return fmt.Errorf("payment already reserved")
		}
		return fmt.Errorf("create reservation: %w", err)
	}

	_, err = tx.Exec(ctx, `
		UPDATE wallets
		SET balance = balance - $1,
		    updated_at = NOW()
		WHERE id = $2
	`, amount, walletUUID)

	if err != nil {
		return fmt.Errorf("deduct wallet balance: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}
