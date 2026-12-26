.PHONY: up down run-agent run-server build-linux build-cli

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

build-cli:
	GOOS=darwin GOARCH=amd64 go build -o bin/mahealget-darwin-amd64 ./cmd/mahealget
	GOOS=windows GOARCH=amd64 go build -o bin/mahealget-windows-amd64.exe ./cmd/mahealget
