.PHONY: build run test lint migrate docker-up docker-down

build:
	go build -o bin/server ./cmd/server

run:
	go run ./cmd/server

test:
	go test -race -count=1 ./...

lint:
	golangci-lint run ./...

migrate:
	@echo "Run: psql $$DATABASE_URL -f migrations/001_create_user_profiles.sql"

docker-up:
	docker compose up -d

docker-down:
	docker compose down
