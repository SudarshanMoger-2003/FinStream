.PHONY: up down test test-services run-wallet-worker

up:
	docker compose up -d

down:
	docker compose down

test:
	go test ./...

test-services:
	@set -e; for service in services/*-service; do (cd "$$service" && go test ./...); done

run-wallet-worker:
	go run ./services/wallet-service/cmd/worker
