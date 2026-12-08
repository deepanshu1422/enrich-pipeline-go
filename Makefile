DC := docker compose -f deploy/docker-compose.yml

.PHONY: up down logs test integration integration-docker lint load load-chaos load-outage build-web

up:            ## build and start the whole stack
	$(DC) up -d --build

down:
	$(DC) down -v

logs:
	$(DC) logs -f api worker

test:          ## unit tests
	go test -race ./...

integration:   ## needs Postgres + Redis (make up) on localhost
	DATABASE_URL=postgres://postgres:postgres@localhost:55432/enrich?sslmode=disable REDIS_ADDR=localhost:56379 \
	  go test -tags integration -count=1 -v ./internal/integration/

lint:
	golangci-lint run

load:          ## 50k contacts, default vendor error rates
	./loadtest/run.sh baseline 0.02 0.01

load-chaos:    ## 50k contacts, 30% vendor 5xx + 5% 429 on every vendor
	./loadtest/run.sh chaos 0.30 0.05

load-outage:   ## 50k contacts, vendor A hard down (100% 5xx): breaker + fallback
	./loadtest/run.sh outage 1.0 0.0 a

build-web:
	cd web && npm ci && npm run build

integration-docker: ## run the integration test in a Go container on the compose network
	docker run --rm --network enrich_default -v $(PWD):/src -w /src \
	  -e DATABASE_URL=postgres://postgres:postgres@postgres:5432/enrich?sslmode=disable -e REDIS_ADDR=redis:6379 \
	  golang:1.26-alpine go test -tags integration -count=1 -v ./internal/integration/
