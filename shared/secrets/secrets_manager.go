package secrets

// Manager abstracts retrieval of secrets from AWS Secrets Manager.
type Manager interface {
	GetSecret(secretName string) ([]byte, error)
}
