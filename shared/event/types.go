package event

const (
	PaymentCreated        = "payment.created"
	PaymentCompleted      = "payment.completed"
	WalletDebited         = "wallet.debited"
	WalletCredited        = "wallet.credited"
	LedgerEntryRecorded   = "ledger.entry.recorded"
	NotificationRequested = "notification.requested"
)

type WalletDebitedData struct {
	PaymentID string `json:"payment_id"`
	WalletID  string `json:"wallet_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
}

type WalletCreditedData struct {
	PaymentID string `json:"payment_id"`
	WalletID  string `json:"wallet_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
}
