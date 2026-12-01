.PHONY: test lint build run up down stress tidy

test:
	go test ./...

lint:
	golangci-lint run

build:
	go build -o bin/like-system .

run:
	go run .

up:
	docker compose up -d --build

down:
	docker compose down

stress:
	go run ./stress -obj 100 -users 1000 -ops 200000 -workers 100

tidy:
	go mod tidy
