package logger

// Logger is a shared logging abstraction for FinStream services.
type Logger interface {
	Debug(message string, fields map[string]any)
	Info(message string, fields map[string]any)
	Error(message string, fields map[string]any)
}
