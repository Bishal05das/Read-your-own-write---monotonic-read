.PHONY: up down logs run tidy

up:
	docker compose up -d

down:
	docker compose down -v

logs:
	docker compose logs -f

run:
	go run ./cmd/app

tidy:
	go mod tidy
