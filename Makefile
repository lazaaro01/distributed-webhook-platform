.PHONY: test integration vet build migrate run up down check smoke recovery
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
