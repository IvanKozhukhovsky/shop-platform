.PHONY: build test migrate-up migrate-down run clean lint help

# Default target
help:
	@echo "Available targets:"
	@echo "  make build        - Build all services"
	@echo "  make test         - Run tests"
	@echo "  make lint         - Run linter"
	@echo "  make migrate-up   - Apply all migrations"
	@echo "  make migrate-down - Rollback all migrations"
	@echo "  make clean        - Clean build artifacts"
	@echo ""
	@echo "Use 'task' command for more advanced operations:"
	@echo "  task infra:up     - Start infrastructure"
	@echo "  task svc:auth:run - Run auth-service"
	@echo "  task --list       - List all tasks"

build:
	@mkdir -p bin
	go build -o bin/auth-service ./cmd/auth-service
	go build -o bin/catalog-service ./cmd/catalog-service
	go build -o bin/inventory-service ./cmd/inventory-service
	go build -o bin/orders-service ./cmd/orders-service
	go build -o bin/payments-service ./cmd/payments-service
	go build -o bin/notification-service ./cmd/notification-service
	go build -o bin/reporting-service ./cmd/reporting-service
	go build -o bin/api-gateway ./cmd/api-gateway

test:
	go test -v -race -coverprofile=coverage.out ./...

lint:
	go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.11.0 run ./...

# Порты: 5433 — при запуске через Docker Compose (task infra:up); 5432 — если Postgres запущен локально на стандартном порту
migrate-up:
	migrate -path infra/sql/auth -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=auth" up
	migrate -path infra/sql/catalog -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=catalog" up
	migrate -path infra/sql/inventory -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=inventory" up
	migrate -path infra/sql/orders -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=orders" up
	migrate -path infra/sql/payments -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=payments" up
	migrate -path infra/sql/notifications -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=notifications" up
	migrate -path infra/sql/reporting -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=reporting" up

migrate-down:
	migrate -path infra/sql/auth -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=auth" down
	migrate -path infra/sql/catalog -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=catalog" down
	migrate -path infra/sql/inventory -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=inventory" down
	migrate -path infra/sql/orders -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=orders" down
	migrate -path infra/sql/payments -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=payments" down
	migrate -path infra/sql/notifications -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=notifications" down
	migrate -path infra/sql/reporting -database "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=reporting" down

run:
	go run ./cmd/auth-service

clean:
	rm -rf bin/
	rm -f coverage.out
	go clean -cache



