# FinStream

FinStream is a distributed payment processing platform using Go, PostgreSQL, and Kafka.

## Project structure

- `services/` — payment, wallet, ledger, and notification services
- `shared/` — event contracts, Kafka, PostgreSQL, secrets, logging, and middleware
- `infrastructure/` — Docker, Nginx, AWS, and deployment scripts
- `docs/` — architecture and operational design documentation

## Local setup

1. Copy `.env.example` to `.env`.
2. Start infrastructure with `make up`.
3. Run the wallet worker with `make run-wallet-worker` (the `.env` file is loaded by the service).

Run all module tests with `make test-services`.