package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Notification struct {
	ID               string    `json:"id"`
	EventID          string    `json:"event_id"`
	PaymentID        string    `json:"payment_id"`
	WalletID         string    `json:"wallet_id"`
	NotificationType string    `json:"notification_type"`
	Title            string    `json:"title"`
	Message          string    `json:"message"`
	IsRead           bool      `json:"is_read"`
	CreatedAt        time.Time `json:"created_at"`
}

type NotificationRepository struct {
	db *pgxpool.Pool
}

func NewNotificationRepository(db *pgxpool.Pool) *NotificationRepository {
	return &NotificationRepository{
		db: db,
	}
}

func (r *NotificationRepository) Create(
	ctx context.Context,
	eventID string,
	paymentID string,
	walletID string,
	notificationType string,
	title string,
	message string,
) error {

	eventUUID, err := uuid.Parse(eventID)
	if err != nil {
		return fmt.Errorf("invalid event ID: %w", err)
	}

	paymentUUID, err := uuid.Parse(paymentID)
	if err != nil {
		return fmt.Errorf("invalid payment ID: %w", err)
	}

	walletUUID, err := uuid.Parse(walletID)
	if err != nil {
		return fmt.Errorf("invalid wallet ID: %w", err)
	}

	notificationID := uuid.New()

	_, err = r.db.Exec(
		ctx,
		`
		INSERT INTO notifications (
			id,
			event_id,
			payment_id,
			wallet_id,
			notification_type,
			title,
			message
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (event_id) DO NOTHING
		`,
		notificationID,
		eventUUID,
		paymentUUID,
		walletUUID,
		notificationType,
		title,
		message,
	)

	if err != nil {
		return fmt.Errorf("create notification: %w", err)
	}

	return nil
}

func (r *NotificationRepository) GetByWalletID(
	ctx context.Context,
	walletID string,
	limit int,
) ([]Notification, error) {

	walletUUID, err := uuid.Parse(walletID)
	if err != nil {
		return nil, fmt.Errorf("invalid wallet ID: %w", err)
	}

	if limit <= 0 || limit > 100 {
		limit = 50
	}

	rows, err := r.db.Query(
		ctx,
		`
		SELECT
			id,
			event_id,
			payment_id,
			wallet_id,
			notification_type,
			title,
			message,
			is_read,
			created_at
		FROM notifications
		WHERE wallet_id = $1
		ORDER BY created_at DESC
		LIMIT $2
		`,
		walletUUID,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("get notifications: %w", err)
	}
	defer rows.Close()

	notifications := make([]Notification, 0)

	for rows.Next() {
		var notification Notification

		err := rows.Scan(
			&notification.ID,
			&notification.EventID,
			&notification.PaymentID,
			&notification.WalletID,
			&notification.NotificationType,
			&notification.Title,
			&notification.Message,
			&notification.IsRead,
			&notification.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan notification: %w", err)
		}

		notifications = append(notifications, notification)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate notifications: %w", err)
	}

	return notifications, nil
}
