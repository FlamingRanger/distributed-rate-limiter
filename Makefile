COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: up down logs ps test smoke bench chaos

up:
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

test:
	cd upstream-mock && go vet ./... && go test -race -count=1 ./...
	cd gateway && go vet ./... && go test -race -count=1 ./...

smoke:
	@for i in 1 2 3 4; do \
		curl -s -o /dev/null -D - http://localhost:8000/v1/search | grep -i '^x-gateway-node'; \
	done

bench:
	@echo "k6 benchmarks arrive in Phase 6"

chaos:
	@echo "Redis chaos test arrives in Phase 6"
redis-up:
	docker compose -f deploy/docker-compose.yml up -d --wait redis
