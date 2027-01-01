package repository

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type WalletDetails struct {
	ID         uuid.UUID `json:"id"`
	CustomerID uuid.UUID `json:"customer_id"`
	Balance    int64     `json:"balance"`
	Currency   string    `json:"currency"`
	Status     string    `json:"status"`
	CreatedAt  string    `json:"created_at"`
	UpdatedAt  string    `json:"updated_at"`
}

type WalletBalance struct {
	WalletID uuid.UUID `json:"wallet_id"`
	Balance  int64     `json:"balance"`
	Currency string    `json:"currency"`
}

type WalletQueryRepository struct {
	db *pgxpool.Pool
}

func NewWalletQueryRepository(db *pgxpool.Pool) *WalletQueryRepository {
	return &WalletQueryRepository{db: db}
}

func (r *WalletQueryRepository) GetWalletByID(
	ctx context.Context,
	walletID string,
) (*WalletDetails, error) {

	id, err := uuid.Parse(walletID)
	if err != nil {
		return nil, fmt.Errorf("invalid wallet ID: %w", err)
	}

	var wallet WalletDetails

	err = r.db.QueryRow(ctx, `
		SELECT
			id,
			customer_id,
			balance,
			currency,
			status,
			created_at::text,
			updated_at::text
		FROM wallets
		WHERE id = $1
	`, id).Scan(
		&wallet.ID,
		&wallet.CustomerID,
		&wallet.Balance,
		&wallet.Currency,
		&wallet.Status,
		&wallet.CreatedAt,
		&wallet.UpdatedAt,
	)

	if err != nil {
		return nil, fmt.Errorf("fetch wallet: %w", err)
	}

	return &wallet, nil
}

func (r *WalletQueryRepository) GetWalletBalance(
	ctx context.Context,
	walletID string,
) (*WalletBalance, error) {

	id, err := uuid.Parse(walletID)
	if err != nil {
		return nil, fmt.Errorf("invalid wallet ID: %w", err)
	}

	var balance WalletBalance

	err = r.db.QueryRow(ctx, `
        SELECT id, balance, currency
        FROM wallets
        WHERE id = $1
    `, id).Scan(
		&balance.WalletID,
		&balance.Balance,
		&balance.Currency,
	)

	if err != nil {
		return nil, fmt.Errorf("fetch wallet balance: %w", err)
	}

	return &balance, nil
}
