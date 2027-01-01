package service

import (
	"context"
	"fmt"
	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/repository"
)

type WalletService struct {
	repository      *repository.WalletRepository
	queryRepository *repository.WalletQueryRepository
}

func NewWalletService(
	repo *repository.WalletRepository,
	queryRepo *repository.WalletQueryRepository,
) *WalletService {
	return &WalletService{
		repository:      repo,
		queryRepository: queryRepo,
	}
}

func (s *WalletService) ReserveFunds(
	ctx context.Context,
	paymentID string,
	walletID string,
	amount int64,
	currency string,
) error {
	if amount <= 0 {
		return fmt.Errorf("amount must be positive")
	}

	return s.repository.ReserveFunds(
		ctx,
		paymentID,
		walletID,
		amount,
		currency,
	)
}

func (s *WalletService) GetWalletByID(
	ctx context.Context,
	walletID string,
) (*repository.WalletDetails, error) {
	return s.queryRepository.GetWalletByID(ctx, walletID)
}

func (s *WalletService) GetWalletBalance(
	ctx context.Context,
	walletID string,
) (*repository.WalletBalance, error) {

	return s.queryRepository.GetWalletBalance(
		ctx,
		walletID,
	)
}

func (s *WalletService) CreateWallet(
	ctx context.Context,
	customerID string,
	currency string,
) (*repository.WalletDetails, error) {
	return s.repository.CreateWallet(
		ctx,
		customerID,
		currency,
	)
}

func (s *WalletService) FundWallet(
	ctx context.Context,
	walletID string,
	amount int64,
	currency string,
	idempotencyKey string,
) (*repository.WalletBalance, error) {

	return s.repository.CreditWallet(
		ctx,
		walletID,
		amount,
		currency,
		idempotencyKey,
	)
}

func (s *WalletService) ReleaseFunds(
	ctx context.Context,
	paymentID string,
	walletID string,
) error {
	return s.repository.ReleaseFunds(
		ctx,
		paymentID,
		walletID,
	)
}

func (s *WalletService) CompleteTransfer(
	ctx context.Context,
	paymentID string,
	receiverWalletID string,
) error {
	return s.repository.CompleteTransfer(
		ctx,
		paymentID,
		receiverWalletID,
	)
}

func (s *WalletService) RecordPaymentFailed(
	ctx context.Context,
	paymentID string,
	walletID string,
	amount int64,
	currency string,
) error {
	return s.repository.RecordPaymentFailed(
		ctx,
		paymentID,
		walletID,
		amount,
		currency,
	)
}
