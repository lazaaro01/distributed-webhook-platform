.PHONY: test integration vet build migrate run up down check smoke recovery kind-up kind-check kind-status kind-render kind-scale kind-delete
.DEFAULT_GOAL := smoke
kind-up:
	go run ./scripts/kind up
kind-check:
	go run ./scripts/kind validate
kind-status:
	go run ./scripts/kind status
kind-render:
	go run ./scripts/kind render
kind-scale:
	go run ./scripts/kind scale-workers $(WORKERS)
kind-delete:
	go run ./scripts/kind down --delete-data
smoke:
	set -a; . ./.env; set +a; go run ./scripts/smoke
recovery:
	set -a; . ./.env; set +a; go run ./scripts/check-recovery
check:
	docker compose --profile test run --rm test
test:
	go test ./...
integration:
	go test -tags=integration -count=1 ./tests/integration/...
vet:
	go vet ./...
build:
	go build ./...
migrate:
	go run ./cmd/migrate
run:
	go run ./cmd/api
up:
	docker compose up --build -d --wait
down:
	docker compose down
