package kafka

// RetryConfig controls retry behavior for Kafka consumers.
type RetryConfig struct {
	MaxAttempts int
	BackoffMs   int
}
