.PHONY: up down run-agent run-server build-linux

up:
	docker compose up -d

down:
	docker compose down

run-agent:
	go run ./cmd/agent

run-server:
	go run ./cmd/server

build-linux:
	GOOS=linux GOARCH=amd64 go build -o bin/mahealget-agent ./cmd/agent
	GOOS=linux GOARCH=amd64 go build -o bin/mahealget-server ./cmd/server
