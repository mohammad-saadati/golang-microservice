.PHONY: build run-ingestion run-worker test proto tidy docker-up docker-down

build:
	go build -o bin/ingestion ./cmd/ingestion
	go build -o bin/worker ./cmd/worker

run-ingestion:
	go run ./cmd/ingestion

run-worker:
	go run ./cmd/worker

test:
	go test ./... -race -count=1

tidy:
	go mod tidy

proto:
	protoc --go_out=. --go_opt=paths=source_relative \
		--go-grpc_out=. --go-grpc_opt=paths=source_relative \
		api/proto/transaction/v1/transaction.proto

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down -v
