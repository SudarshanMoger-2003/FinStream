
#!/bin/sh
set -eu

echo "Initializing FinStream databases and users..."

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname postgres \
  -v payment_user="$PAYMENT_DB_USER" \
  -v payment_password="$PAYMENT_DB_PASSWORD" \
  -v payment_db="$PAYMENT_DB_NAME" \
  -v wallet_user="$WALLET_DB_USER" \
  -v wallet_password="$WALLET_DB_PASSWORD" \
  -v wallet_db="$WALLET_DB_NAME" \
  -v ledger_user="$LEDGER_DB_USER" \
  -v ledger_password="$LEDGER_DB_PASSWORD" \
  -v ledger_db="$LEDGER_DB_NAME" \
  -v notification_user="$NOTIFICATION_DB_USER" \
  -v notification_password="$NOTIFICATION_DB_PASSWORD" \
  -v notification_db="$NOTIFICATION_DB_NAME" <<'SQL'

-- Payment Service
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'payment_user', :'payment_password')
WHERE NOT EXISTS (
    SELECT FROM pg_roles WHERE rolname = :'payment_user'
) \gexec

SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'payment_user', :'payment_password') \gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'payment_db', :'payment_user')
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = :'payment_db'
) \gexec

SELECT format('ALTER DATABASE %I OWNER TO %I', :'payment_db', :'payment_user') \gexec


-- Wallet Service
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'wallet_user', :'wallet_password')
WHERE NOT EXISTS (
    SELECT FROM pg_roles WHERE rolname = :'wallet_user'
) \gexec

SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'wallet_user', :'wallet_password') \gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'wallet_db', :'wallet_user')
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = :'wallet_db'
) \gexec

SELECT format('ALTER DATABASE %I OWNER TO %I', :'wallet_db', :'wallet_user') \gexec


-- Ledger Service
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'ledger_user', :'ledger_password')
WHERE NOT EXISTS (
    SELECT FROM pg_roles WHERE rolname = :'ledger_user'
) \gexec

SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'ledger_user', :'ledger_password') \gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'ledger_db', :'ledger_user')
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = :'ledger_db'
) \gexec

SELECT format('ALTER DATABASE %I OWNER TO %I', :'ledger_db', :'ledger_user') \gexec


-- Notification Service
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'notification_user', :'notification_password')
WHERE NOT EXISTS (
    SELECT FROM pg_roles WHERE rolname = :'notification_user'
) \gexec

SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'notification_user', :'notification_password') \gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'notification_db', :'notification_user')
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = :'notification_db'
) \gexec

SELECT format('ALTER DATABASE %I OWNER TO %I', :'notification_db', :'notification_user') \gexec

SQL

echo "FinStream database initialization completed successfully."
