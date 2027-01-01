package repository

import (
	"context"
	"fmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"
)

type LedgerEntry struct {
	ID        uuid.UUID `json:"id"`
	EventID   uuid.UUID `json:"event_id"`
	WalletID  uuid.UUID `json:"wallet_id"`
	PaymentID uuid.UUID `json:"payment_id"`
	EntryType string    `json:"entry_type"`
	Amount    int64     `json:"amount"`
	Currency  string    `json:"currency"`
	CreatedAt time.Time `json:"created_at"`
}

type LedgerRepository struct {
	db *pgxpool.Pool
}

func NewLedgerRepository(db *pgxpool.Pool) *LedgerRepository {
	return &LedgerRepository{db: db}
}

func (r *LedgerRepository) GetByWalletID(
	ctx context.Context,
	walletID uuid.UUID,
) ([]LedgerEntry, error) {

	rows, err := r.db.Query(ctx, `
		SELECT id, event_id, wallet_id, payment_id,
		       entry_type, amount, currency, created_at
		FROM ledger_entries
		WHERE wallet_id = $1
		ORDER BY created_at DESC
	`, walletID)

	if err != nil {
		return nil, fmt.Errorf("query wallet ledger: %w", err)
	}
	defer rows.Close()

	entries := make([]LedgerEntry, 0)

	for rows.Next() {
		var entry LedgerEntry

		err := rows.Scan(
			&entry.ID,
			&entry.EventID,
			&entry.WalletID,
			&entry.PaymentID,
			&entry.EntryType,
			&entry.Amount,
			&entry.Currency,
			&entry.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan ledger entry: %w", err)
		}

		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate wallet ledger: %w", err)
	}

	return entries, nil
}

func (r *LedgerRepository) GetByPaymentID(
	ctx context.Context,
	paymentID uuid.UUID,
) ([]LedgerEntry, error) {

	rows, err := r.db.Query(ctx, `
		SELECT id, event_id, wallet_id, payment_id,
		       entry_type, amount, currency, created_at
		FROM ledger_entries
		WHERE payment_id = $1
		ORDER BY created_at DESC
	`, paymentID)

	if err != nil {
		return nil, fmt.Errorf("query payment ledger: %w", err)
	}
	defer rows.Close()

	entries := make([]LedgerEntry, 0)

	for rows.Next() {
		var entry LedgerEntry

		err := rows.Scan(
			&entry.ID,
			&entry.EventID,
			&entry.WalletID,
			&entry.PaymentID,
			&entry.EntryType,
			&entry.Amount,
			&entry.Currency,
			&entry.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan ledger entry: %w", err)
		}

		entries = append(entries, entry)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate payment ledger: %w", err)
	}

	return entries, nil
}
