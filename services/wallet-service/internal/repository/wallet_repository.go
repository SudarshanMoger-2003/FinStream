package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/SudarshanMoger-2003/FinStream/shared/event"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"strings"
	"time"
)

type WalletRepository struct {
	db *pgxpool.Pool
}

var ErrWalletAlreadyExists = errors.New(
	"wallet already exists for this customer",
)
var ErrIdempotencyConflict = errors.New(
	"idempotency key already used with different request",
)
var ErrInsufficientFunds = errors.New("insufficient funds")

func NewWalletRepository(db *pgxpool.Pool) *WalletRepository {
	return &WalletRepository{db: db}
}

// ReserveFunds atomically deducts funds, creates a reservation,
// and inserts a wallet.debited event into the transactional outbox.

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

	currency = strings.ToUpper(strings.TrimSpace(currency))
	if len(currency) != 3 {
		return fmt.Errorf("invalid currency")
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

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

	// Check existing reservation.
	var existingWalletID uuid.UUID
	var existingAmount int64
	var existingCurrency string

	err = tx.QueryRow(ctx, `
        SELECT wallet_id, amount, currency
        FROM wallet_reservations
        WHERE payment_id = $1
    `, paymentUUID).Scan(
		&existingWalletID,
		&existingAmount,
		&existingCurrency,
	)

	if err == nil {
		if existingWalletID != walletUUID ||
			existingAmount != amount ||
			existingCurrency != currency {
			return fmt.Errorf("payment ID already used with different request")
		}

		return tx.Commit(ctx)
	}

	if err != pgx.ErrNoRows {
		return fmt.Errorf("check reservation: %w", err)
	}

	if status != "ACTIVE" {
		return fmt.Errorf("wallet is not active")
	}

	if walletCurrency != currency {
		return fmt.Errorf("currency mismatch")
	}

	if balance < amount {
		return ErrInsufficientFunds
	}

	reservationID := uuid.New()

	_, err = tx.Exec(ctx, `
        INSERT INTO wallet_reservations (
            id, payment_id, wallet_id, amount, currency, status
        )
        VALUES ($1, $2, $3, $4, $5, 'RESERVED')
    `, reservationID, paymentUUID, walletUUID, amount, currency)

	if err != nil {
		return fmt.Errorf("create reservation: %w", err)
	}

	var newBalance int64

	err = tx.QueryRow(ctx, `
        UPDATE wallets
        SET balance = balance - $1,
            updated_at = NOW()
        WHERE id = $2
        RETURNING balance
    `, amount, walletUUID).Scan(&newBalance)

	if err != nil {
		return fmt.Errorf("deduct wallet balance: %w", err)
	}

	eventID := uuid.New()

	eventData := event.WalletDebitedData{
		PaymentID: paymentUUID.String(),
		WalletID:  walletUUID.String(),
		Amount:    amount,
		Currency:  currency,
	}

	data, err := json.Marshal(eventData)
	if err != nil {
		return fmt.Errorf("marshal event data: %w", err)
	}

	outboxEvent := event.Envelope{
		EventID:       eventID.String(),
		EventType:     event.WalletDebited,
		EventVersion:  1,
		OccurredAt:    time.Now().UTC(),
		Producer:      "wallet-service",
		CorrelationID: paymentUUID.String(),
		AggregateID:   walletUUID.String(),
		Data:          data,
	}

	payload, err := json.Marshal(outboxEvent)
	if err != nil {
		return fmt.Errorf("marshal event envelope: %w", err)
	}

	_, err = tx.Exec(ctx, `
        INSERT INTO outbox_events (
            id, aggregate_id, event_type,
            event_version, payload, status
        )
        VALUES ($1, $2, $3, 1, $4, 'PENDING')
    `, eventID, walletUUID, event.WalletDebited, payload)

	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	return tx.Commit(ctx)
}

type Wallet struct {
	ID         string    `json:"id"`
	CustomerID string    `json:"customer_id"`
	Balance    int64     `json:"balance"`
	Currency   string    `json:"currency"`
	Status     string    `json:"status"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

func (r *WalletRepository) GetWallet(
	ctx context.Context,
	walletID string,
) (*Wallet, error) {
	id, err := uuid.Parse(walletID)
	if err != nil {
		return nil, fmt.Errorf("invalid wallet ID: %w", err)
	}

	var wallet Wallet

	err = r.db.QueryRow(ctx, `
        SELECT id, customer_id, balance, currency, status,
               created_at, updated_at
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
		return nil, fmt.Errorf("get wallet: %w", err)
	}

	return &wallet, nil
}

func (r *WalletRepository) CreateWallet(
	ctx context.Context,
	customerID string,
	currency string,
) (*WalletDetails, error) {

	customerUUID, err := uuid.Parse(customerID)
	if err != nil {
		return nil, fmt.Errorf("invalid customer ID: %w", err)
	}

	if currency == "" {
		currency = "INR"
	}

	currency = strings.ToUpper(currency)

	if len(currency) != 3 {
		return nil, fmt.Errorf("currency must be a 3-letter code")
	}

	walletID := uuid.New()

	var wallet WalletDetails

	err = r.db.QueryRow(ctx, `
        INSERT INTO wallets (
            id, customer_id, balance, currency, status
        )
        VALUES ($1, $2, 0, $3, 'ACTIVE')
        RETURNING
            id, customer_id, balance, currency, status,
            created_at::text, updated_at::text
    `, walletID, customerUUID, currency).Scan(
		&wallet.ID,
		&wallet.CustomerID,
		&wallet.Balance,
		&wallet.Currency,
		&wallet.Status,
		&wallet.CreatedAt,
		&wallet.UpdatedAt,
	)

	if err != nil {
		var pgErr *pgconn.PgError

		if errors.As(err, &pgErr) &&
			pgErr.Code == "23505" &&
			pgErr.ConstraintName == "wallets_customer_id_key" {
			return nil, ErrWalletAlreadyExists
		}

		return nil, fmt.Errorf("create wallet: %w", err)
	}

	return &wallet, nil
}

func (r *WalletRepository) CreditWallet(
	ctx context.Context,
	walletID string,
	amount int64,
	currency string,
	idempotencyKey string,
) (*WalletBalance, error) {

	id, err := uuid.Parse(walletID)
	if err != nil {
		return nil, fmt.Errorf("invalid wallet ID: %w", err)
	}

	if amount <= 0 {
		return nil, fmt.Errorf("amount must be positive")
	}

	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if idempotencyKey == "" {
		return nil, fmt.Errorf("idempotency key is required")
	}

	currency = strings.ToUpper(strings.TrimSpace(currency))
	if len(currency) != 3 {
		return nil, fmt.Errorf("currency must be a 3-letter code")
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Claim the idempotency key first.
	// A concurrent request with the same key waits for this transaction.
	var fundingID uuid.UUID

	err = tx.QueryRow(ctx, `
		INSERT INTO wallet_fundings (
			id, idempotency_key, wallet_id, amount, currency
		)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id
	`, uuid.New(), idempotencyKey, id, amount, currency).Scan(&fundingID)

	if err == pgx.ErrNoRows {
		// This idempotency key was already processed.
		var existingWalletID uuid.UUID
		var existingAmount int64
		var existingCurrency string
		var previousBalance *int64

		err = tx.QueryRow(ctx, `
			SELECT wallet_id, amount, currency, balance_after
			FROM wallet_fundings
			WHERE idempotency_key = $1
		`, idempotencyKey).Scan(
			&existingWalletID,
			&existingAmount,
			&existingCurrency,
			&previousBalance,
		)

		if err != nil {
			return nil, fmt.Errorf("fetch existing funding: %w", err)
		}

		if existingWalletID != id ||
			existingAmount != amount ||
			existingCurrency != currency {
			return nil, ErrIdempotencyConflict
		}

		// Return the original result, not a new credit.
		var resultBalance int64

		if previousBalance != nil {
			resultBalance = *previousBalance
		} else {
			// Compatibility with older funding records.
			err = tx.QueryRow(ctx, `
				SELECT balance
				FROM wallets
				WHERE id = $1
			`, id).Scan(&resultBalance)

			if err != nil {
				return nil, fmt.Errorf("fetch wallet balance: %w", err)
			}
		}

		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit transaction: %w", err)
		}

		return &WalletBalance{
			WalletID: id,
			Balance:  resultBalance,
			Currency: currency,
		}, nil
	}

	if err != nil {
		return nil, fmt.Errorf("create funding record: %w", err)
	}

	// Lock wallet before modifying its balance.
	var walletCurrency string
	var status string

	err = tx.QueryRow(ctx, `
		SELECT currency, status
		FROM wallets
		WHERE id = $1
		FOR UPDATE
	`, id).Scan(&walletCurrency, &status)

	if err != nil {
		return nil, fmt.Errorf("fetch wallet: %w", err)
	}

	if status != "ACTIVE" {
		return nil, fmt.Errorf("wallet is not active")
	}

	if walletCurrency != currency {
		return nil, fmt.Errorf("currency mismatch")
	}

	// Credit wallet and retrieve the resulting balance.
	var newBalance int64

	err = tx.QueryRow(ctx, `
		UPDATE wallets
		SET balance = balance + $1,
		    updated_at = NOW()
		WHERE id = $2
		RETURNING balance
	`, amount, id).Scan(&newBalance)

	if err != nil {
		return nil, fmt.Errorf("credit wallet: %w", err)
	}

	// Store the original result for future retries.
	_, err = tx.Exec(ctx, `
		UPDATE wallet_fundings
		SET balance_after = $1
		WHERE id = $2
	`, newBalance, fundingID)

	if err != nil {
		return nil, fmt.Errorf("update funding result: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return &WalletBalance{
		WalletID: id,
		Balance:  newBalance,
		Currency: currency,
	}, nil
}

func (r *WalletRepository) ReleaseFunds(
	ctx context.Context,
	paymentID string,
	walletID string,
) error {
	paymentUUID, err := uuid.Parse(paymentID)
	if err != nil {
		return fmt.Errorf("invalid payment ID: %w", err)
	}

	walletUUID, err := uuid.Parse(walletID)
	if err != nil {
		return fmt.Errorf("invalid wallet ID: %w", err)
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var amount int64
	var currency string
	var status string

	err = tx.QueryRow(ctx, `
		SELECT amount, currency, status
		FROM wallet_reservations
		WHERE payment_id = $1 AND wallet_id = $2
		FOR UPDATE
	`, paymentUUID, walletUUID).Scan(
		&amount,
		&currency,
		&status,
	)

	if err != nil {
		return fmt.Errorf("fetch reservation: %w", err)
	}

	// Idempotent retry: never refund twice.
	if status == "RELEASED" {
		return tx.Commit(ctx)
	}

	if status != "RESERVED" {
		return fmt.Errorf("reservation cannot be released: %s", status)
	}

	var balance int64

	err = tx.QueryRow(ctx, `
		UPDATE wallets
		SET balance = balance + $1,
		    updated_at = NOW()
		WHERE id = $2
		RETURNING balance
	`, amount, walletUUID).Scan(&balance)

	if err != nil {
		return fmt.Errorf("refund wallet: %w", err)
	}

	_, err = tx.Exec(ctx, `
		UPDATE wallet_reservations
		SET status = 'RELEASED',
		    updated_at = NOW()
		WHERE payment_id = $1
	`, paymentUUID)

	if err != nil {
		return fmt.Errorf("update reservation: %w", err)
	}

	eventID := uuid.New()

	eventData := event.WalletCreditedData{
		PaymentID: paymentUUID.String(),
		WalletID:  walletUUID.String(),
		Amount:    amount,
		Currency:  currency,
	}

	data, err := json.Marshal(eventData)
	if err != nil {
		return fmt.Errorf("marshal event data: %w", err)
	}

	outboxEvent := event.Envelope{
		EventID:       eventID.String(),
		EventType:     event.WalletCredited,
		EventVersion:  1,
		OccurredAt:    time.Now().UTC(),
		Producer:      "wallet-service",
		CorrelationID: paymentUUID.String(),
		AggregateID:   walletUUID.String(),
		Data:          data,
	}

	payload, err := json.Marshal(outboxEvent)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (
			id, aggregate_id, event_type,
			event_version, payload, status
		)
		VALUES ($1, $2, $3, 1, $4, 'PENDING')
	`, eventID, walletUUID, event.WalletCredited, payload)

	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}

	return nil
}

func (r *WalletRepository) CompleteTransfer(
	ctx context.Context,
	paymentID string,
	receiverWalletID string,
) error {
	paymentUUID, err := uuid.Parse(paymentID)
	if err != nil {
		return fmt.Errorf("invalid payment ID: %w", err)
	}

	receiverUUID, err := uuid.Parse(receiverWalletID)
	if err != nil {
		return fmt.Errorf("invalid receiver wallet ID: %w", err)
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	// Lock the sender's reservation.
	var senderWalletID uuid.UUID
	var amount int64
	var currency string
	var reservationStatus string

	err = tx.QueryRow(ctx, `
        SELECT wallet_id, amount, currency, status
        FROM wallet_reservations
        WHERE payment_id = $1
        FOR UPDATE
    `, paymentUUID).Scan(
		&senderWalletID,
		&amount,
		&currency,
		&reservationStatus,
	)

	if err != nil {
		return fmt.Errorf("fetch sender reservation: %w", err)
	}

	if senderWalletID == receiverUUID {
		return fmt.Errorf("sender and receiver wallets must be different")
	}

	// An already captured reservation must never credit again.
	if reservationStatus == "CAPTURED" {
		var existingWalletID uuid.UUID
		var existingAmount int64
		var existingCurrency string

		err = tx.QueryRow(ctx, `
            SELECT wallet_id, amount, currency
            FROM wallet_transfer_credits
            WHERE payment_id = $1
        `, paymentUUID).Scan(
			&existingWalletID,
			&existingAmount,
			&existingCurrency,
		)

		if err != nil {
			return fmt.Errorf("verify completed transfer: %w", err)
		}

		if existingWalletID != receiverUUID ||
			existingAmount != amount ||
			existingCurrency != currency {
			return fmt.Errorf("payment already completed with different transfer details")
		}

		return tx.Commit(ctx)
	}

	if reservationStatus != "RESERVED" {
		return fmt.Errorf(
			"reservation cannot be captured: %s",
			reservationStatus,
		)
	}

	// Lock and validate receiver wallet.
	var receiverCurrency string
	var receiverStatus string

	err = tx.QueryRow(ctx, `
        SELECT currency, status
        FROM wallets
        WHERE id = $1
        FOR UPDATE
    `, receiverUUID).Scan(
		&receiverCurrency,
		&receiverStatus,
	)

	if err != nil {
		return fmt.Errorf("fetch receiver wallet: %w", err)
	}

	if receiverStatus != "ACTIVE" {
		return fmt.Errorf("receiver wallet is not active")
	}

	if receiverCurrency != currency {
		return fmt.Errorf("receiver currency mismatch")
	}

	// Credit receiver.
	_, err = tx.Exec(ctx, `
        UPDATE wallets
        SET balance = balance + $1,
            updated_at = NOW()
        WHERE id = $2
    `, amount, receiverUUID)

	if err != nil {
		return fmt.Errorf("credit receiver wallet: %w", err)
	}

	// Record the unique payment credit.
	_, err = tx.Exec(ctx, `
        INSERT INTO wallet_transfer_credits (
            payment_id, wallet_id, amount, currency
        )
        VALUES ($1, $2, $3, $4)
    `, paymentUUID, receiverUUID, amount, currency)

	if err != nil {
		return fmt.Errorf("record receiver credit: %w", err)
	}

	// Capture sender reservation. No refund.
	_, err = tx.Exec(ctx, `
        UPDATE wallet_reservations
        SET status = 'CAPTURED',
            updated_at = NOW()
        WHERE payment_id = $1
    `, paymentUUID)

	if err != nil {
		return fmt.Errorf("capture sender reservation: %w", err)
	}

	// Create wallet.credited event.
	eventID := uuid.New()

	eventData := event.WalletCreditedData{
		PaymentID: paymentUUID.String(),
		WalletID:  receiverUUID.String(),
		Amount:    amount,
		Currency:  currency,
	}

	data, err := json.Marshal(eventData)
	if err != nil {
		return fmt.Errorf("marshal event data: %w", err)
	}

	outboxEvent := event.Envelope{
		EventID:       eventID.String(),
		EventType:     event.WalletCredited,
		EventVersion:  1,
		OccurredAt:    time.Now().UTC(),
		Producer:      "wallet-service",
		CorrelationID: paymentUUID.String(),
		AggregateID:   receiverUUID.String(),
		Data:          data,
	}

	payload, err := json.Marshal(outboxEvent)
	if err != nil {
		return fmt.Errorf("marshal event envelope: %w", err)
	}

	_, err = tx.Exec(ctx, `
        INSERT INTO outbox_events (
            id, aggregate_id, event_type,
            event_version, payload, status
        )
        VALUES ($1, $2, $3, 1, $4, 'PENDING')
    `, eventID, receiverUUID, event.WalletCredited, payload)

	if err != nil {
		return fmt.Errorf("insert receiver credit event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit transfer: %w", err)
	}

	return nil
}

func (r *WalletRepository) RecordPaymentFailed(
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

	currency = strings.ToUpper(strings.TrimSpace(currency))

	eventID := uuid.NewSHA1(
		uuid.NameSpaceURL,
		[]byte("payment.failed:"+paymentUUID.String()),
	)

	eventData := event.PaymentFailedData{
		PaymentID: paymentUUID.String(),
		WalletID:  walletUUID.String(),
		Amount:    amount,
		Currency:  currency,
		Reason:    ErrInsufficientFunds.Error(),
	}

	data, err := json.Marshal(eventData)
	if err != nil {
		return fmt.Errorf("marshal failure data: %w", err)
	}

	envelope := event.Envelope{
		EventID:       eventID.String(),
		EventType:     event.PaymentFailed,
		EventVersion:  1,
		OccurredAt:    time.Now().UTC(),
		Producer:      "wallet-service",
		CorrelationID: paymentUUID.String(),
		AggregateID:   walletUUID.String(),
		Data:          data,
	}

	payload, err := json.Marshal(envelope)
	if err != nil {
		return fmt.Errorf("marshal failure event: %w", err)
	}

	_, err = r.db.Exec(ctx, `
        INSERT INTO outbox_events (
            id, aggregate_id, event_type,
            event_version, payload, status
        )
        VALUES ($1, $2, $3, 1, $4, 'PENDING')
        ON CONFLICT (id) DO NOTHING
    `, eventID, walletUUID, event.PaymentFailed, payload)

	if err != nil {
		return fmt.Errorf("insert payment failure event: %w", err)
	}

	return nil
}
