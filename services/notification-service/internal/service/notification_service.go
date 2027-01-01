package service

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/SudarshanMoger-2003/FinStream/services/notification-service/internal/repository"
	"github.com/SudarshanMoger-2003/FinStream/shared/event"
)

type NotificationService struct {
	repository *repository.NotificationRepository
}

func NewNotificationService(
	repo *repository.NotificationRepository,
) *NotificationService {
	return &NotificationService{
		repository: repo,
	}
}

func (s *NotificationService) ProcessEvent(
	ctx context.Context,
	envelope event.Envelope,
) error {
	switch envelope.EventType {
	case event.WalletCredited:
		var data event.WalletCreditedData

		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return fmt.Errorf("decode wallet credited event: %w", err)
		}

		return s.repository.Create(
			ctx,
			envelope.EventID,
			data.PaymentID,
			data.WalletID,
			"WALLET_CREDITED",
			"Wallet credited",
			fmt.Sprintf(
				"Your wallet has been credited with %s.",
				formatAmount(data.Amount, data.Currency),
			),
		)

	case event.PaymentFailed:
		var data event.PaymentFailedData

		if err := json.Unmarshal(envelope.Data, &data); err != nil {
			return fmt.Errorf("decode payment failed event: %w", err)
		}

		return s.repository.Create(
			ctx,
			envelope.EventID,
			data.PaymentID,
			data.WalletID,
			"PAYMENT_FAILED",
			"Payment failed",
			fmt.Sprintf(
				"Your payment of %s failed. Reason: %s",
				formatAmount(data.Amount, data.Currency),
				data.Reason,
			),
		)

	default:
		return nil
	}
}

func formatAmount(amount int64, currency string) string {
	switch currency {
	case "INR":
		return fmt.Sprintf("₹%.2f", float64(amount)/100)
	default:
		return fmt.Sprintf("%d %s", amount, currency)
	}
}
