package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OutboxEvent struct {
	ID           uuid.UUID       `json:"id"`
	AggregateID  uuid.UUID       `json:"aggregate_id"`
	EventType    string          `json:"event_type"`
	EventVersion int             `json:"event_version"`
	Payload      json.RawMessage `json:"payload"`
	CreatedAt    time.Time       `json:"created_at"`
}

type OutboxRepository struct {
	db *pgxpool.Pool
}

func NewOutboxRepository(db *pgxpool.Pool) *OutboxRepository {
	return &OutboxRepository{db: db}
}

// ClaimPendingEvents atomically claims pending events using a lease.
// Multiple publisher instances can safely call this method.
func (r *OutboxRepository) ClaimPendingEvents(
	ctx context.Context,
	batchSize int,
	leaseDuration time.Duration,
) ([]OutboxEvent, error) {

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		WITH selected AS (
			SELECT id
			FROM outbox_events
			WHERE status = 'PENDING'
			  AND (locked_until IS NULL OR locked_until < NOW())
			ORDER BY created_at
			FOR UPDATE SKIP LOCKED
			LIMIT $1
		)
		UPDATE outbox_events AS o
		SET locked_until = NOW() + $2::interval,
		    attempts = attempts + 1
		FROM selected
		WHERE o.id = selected.id
		RETURNING
			o.id,
			o.aggregate_id,
			o.event_type,
			o.event_version,
			o.payload,
			o.created_at
	`, batchSize, leaseDuration.String())

	if err != nil {
		return nil, fmt.Errorf("claim outbox events: %w", err)
	}
	defer rows.Close()

	var events []OutboxEvent

	for rows.Next() {
		var event OutboxEvent

		err := rows.Scan(
			&event.ID,
			&event.AggregateID,
			&event.EventType,
			&event.EventVersion,
			&event.Payload,
			&event.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox events: %w", err)
	}
	rows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim transaction: %w", err)
	}

	return events, nil
}

// MarkPublished marks an event as successfully published.
func (r *OutboxRepository) MarkPublished(
	ctx context.Context,
	eventID uuid.UUID,
) error {

	result, err := r.db.Exec(ctx, `
		UPDATE outbox_events
		SET status = 'PUBLISHED',
		    published_at = NOW(),
		    locked_until = NULL
		WHERE id = $1
		  AND status = 'PENDING'
	`, eventID)

	if err != nil {
		return fmt.Errorf("mark event published: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("outbox event not found or already published")
	}

	return nil
}

// ReleaseClaim makes an event available for another publishing attempt.
func (r *OutboxRepository) ReleaseClaim(
	ctx context.Context,
	eventID uuid.UUID,
) error {

	_, err := r.db.Exec(ctx, `
		UPDATE outbox_events
		SET locked_until = NULL
		WHERE id = $1
		  AND status = 'PENDING'
	`, eventID)

	if err != nil {
		return fmt.Errorf("release outbox claim: %w", err)
	}

	return nil
}
