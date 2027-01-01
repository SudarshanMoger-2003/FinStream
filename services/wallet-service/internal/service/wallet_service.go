package service

import (
	"context"

	"github.com/SudarshanMoger-2003/FinStream/services/wallet-service/internal/repository"
)

type WalletService struct {
	repository *repository.WalletRepository
}

func NewWalletService(repo *repository.WalletRepository) *WalletService {
	return &WalletService{repository: repo}
}

func (s *WalletService) ReserveFunds(
	ctx context.Context,
	paymentID string,
	walletID string,
	amount int64,
	currency string,
) error {
	return s.repository.ReserveFunds(
		ctx,
		paymentID,
		walletID,
		amount,
		currency,
	)
}
