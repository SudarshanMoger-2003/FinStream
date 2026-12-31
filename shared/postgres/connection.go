package postgres

// Connection holds PostgreSQL connection configuration.
type Connection struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string
}
