
package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrIdempotencyConflict = errors.New("idempotency key already used with different payment details")
var ErrPaymentNotFound = errors.New("payment not found")

type Payment struct {
	ID               string    `json:"payment_id"`
	SenderWalletID   string    `json:"sender_wallet_id"`
	ReceiverWalletID string    `json:"receiver_wallet_id"`
	Amount           int64     `json:"amount"`
	Currency         string    `json:"currency"`
	Status           string    `json:"status"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type PaymentRepository struct {
	db *pgxpool.Pool
}

func NewPaymentRepository(db *pgxpool.Pool) *PaymentRepository {
	return &PaymentRepository{db: db}
}

func (r *PaymentRepository) Create(
	ctx context.Context,
	paymentID string,
	idempotencyKey string,
	senderID string,
	receiverID string,
	amount int64,
	currency string,
	eventID string,
	payload []byte,
) (*Payment, bool, error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `
		INSERT INTO payments (
			id, idempotency_key, sender_wallet_id,
			receiver_wallet_id, amount, currency, status
		)
		VALUES ($1, $2, $3, $4, $5, $6, 'INITIATED')
		ON CONFLICT (idempotency_key) DO NOTHING
	`,
		paymentID, idempotencyKey, senderID,
		receiverID, amount, currency,
	)
	if err != nil {
		return nil, false, fmt.Errorf("insert payment: %w", err)
	}

	if tag.RowsAffected() == 0 {
		existing, err := scanPayment(tx.QueryRow(ctx, `
			SELECT id, sender_wallet_id, receiver_wallet_id,
			       amount, currency, status, created_at, updated_at
			FROM payments
			WHERE idempotency_key = $1
		`, idempotencyKey))
		if err != nil {
			return nil, false, err
		}

		if existing.SenderWalletID != senderID ||
			existing.ReceiverWalletID != receiverID ||
			existing.Amount != amount ||
			existing.Currency != currency {
			return nil, false, ErrIdempotencyConflict
		}

		if err := tx.Commit(ctx); err != nil {
			return nil, false, err
		}

		return existing, false, nil
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (
			id, aggregate_id, event_type,
			event_version, payload
		)
		VALUES ($1, $2, 'payment.initiated', 1, $3::jsonb)
	`, eventID, paymentID, json.RawMessage(payload))
	if err != nil {
		return nil, false, fmt.Errorf("insert payment outbox event: %w", err)
	}

	payment, err := scanPayment(tx.QueryRow(ctx, `
		SELECT id, sender_wallet_id, receiver_wallet_id,
		       amount, currency, status, created_at, updated_at
		FROM payments
		WHERE id = $1
	`, paymentID))
	if err != nil {
		return nil, false, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}

	return payment, true, nil
}

func (r *PaymentRepository) Get(
	ctx context.Context,
	id string,
) (*Payment, error) {
	payment, err := scanPayment(r.db.QueryRow(ctx, `
		SELECT id, sender_wallet_id, receiver_wallet_id,
		       amount, currency, status, created_at, updated_at
		FROM payments
		WHERE id = $1
	`, id))

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPaymentNotFound
	}

	return payment, err
}

func (r *PaymentRepository) UpdateStatus(
	ctx context.Context,
	paymentID string,
	status string,
) error {
	tag, err := r.db.Exec(ctx, `
		UPDATE payments
		SET status = CASE
			WHEN status = 'COMPLETED' THEN status
			WHEN $2 = 'PROCESSING' AND status = 'INITIATED'
				THEN 'PROCESSING'
			WHEN $2 IN ('COMPLETED', 'FAILED') THEN $2
			ELSE status
		END,
		updated_at = NOW()
		WHERE id = $1
	`, paymentID, status)
	if err != nil {
		return err
	}

	if tag.RowsAffected() == 0 {
		return ErrPaymentNotFound
	}

	return nil
}

func scanPayment(row pgx.Row) (*Payment, error) {
	var p Payment

	err := row.Scan(
		&p.ID,
		&p.SenderWalletID,
		&p.ReceiverWalletID,
		&p.Amount,
		&p.Currency,
		&p.Status,
		&p.CreatedAt,
		&p.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	return &p, nil
}
