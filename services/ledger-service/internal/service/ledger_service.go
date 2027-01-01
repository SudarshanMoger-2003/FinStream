package service

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/SudarshanMoger-2003/FinStream/services/ledger-service/internal/repository"
)

type LedgerService struct {
	repo *repository.LedgerRepository
}

func NewLedgerService(repo *repository.LedgerRepository) *LedgerService {
	return &LedgerService{repo: repo}
}

func (s *LedgerService) GetByWalletID(
	ctx context.Context,
	id string,
) ([]repository.LedgerEntry, error) {

	walletID, err := uuid.Parse(id)
	if err != nil {
		return nil, fmt.Errorf("invalid wallet ID")
	}

	return s.repo.GetByWalletID(ctx, walletID)
}

func (s *LedgerService) GetByPaymentID(
	ctx context.Context,
	id string,
) ([]repository.LedgerEntry, error) {

	paymentID, err := uuid.Parse(id)
	if err != nil {
		return nil, fmt.Errorf("invalid payment ID")
	}

	return s.repo.GetByPaymentID(ctx, paymentID)
}
