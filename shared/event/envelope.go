package event

import (
	"encoding/json"
	"time"
)

type Envelope struct {
	EventID      string `json:"event_id"`
	EventType    string `json:"event_type"`
	EventVersion int    `json:"event_version"`

	OccurredAt time.Time `json:"occurred_at"`

	Producer string `json:"producer"`

	CorrelationID string `json:"correlation_id"`
	CausationID   string `json:"causation_id,omitempty"`

	AggregateID string `json:"aggregate_id"`

	Data json.RawMessage `json:"data"`
}

// PaymentInitiatedData represents the payment.initiated event.
type PaymentInitiatedData struct {
	PaymentID        string `json:"payment_id"`
	SenderWalletID   string `json:"sender_wallet_id"`
	ReceiverWalletID string `json:"receiver_wallet_id"`
	Amount           int64  `json:"amount"`
	Currency         string `json:"currency"`
}
