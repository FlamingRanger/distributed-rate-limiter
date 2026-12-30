COMPOSE := docker compose -f deploy/docker-compose.yml

.PHONY: up down logs ps test smoke bench chaos

up:
	$(COMPOSE) up -d --build --wait
	$(COMPOSE) restart nginx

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

# [FILE: Makefile — append at the end]
limiter-test: redis-up
	cd gateway && go test -race -count=1 -v ./internal/limiter/

outage: redis-up
	cd gateway && OUTAGE_TEST=1 go test -race -count=1 -v -run TestOutage ./internal/limiter/

GATEWAY_URL ?= http://localhost:8000
ADMIN_TOKEN ?= dev-admin-token
RULES ?= deploy/rules-demo.json
ROUTE ?= /v1/search
KEY ?=

.PHONY: rules-get rules-put burst metrics

rules-get:
	@curl -s $(GATEWAY_URL)/admin/rules; echo

rules-put:
	@curl -s -X PUT -H "Authorization: Bearer $(ADMIN_TOKEN)" --data-binary @$(RULES) $(GATEWAY_URL)/admin/rules; echo

burst:
	@for i in $$(seq 1 20); do \
		curl -s -o /dev/null -D - -H "X-API-Key: $(KEY)" $(GATEWAY_URL)$(ROUTE) | tr -d '\r' | \
		awk 'NR==1 {code=$$2} {k=tolower($$1); v[k]=$$2} END {printf "%s node=%s limit=%s remaining=%s retry_after=%s\n", code, v["x-gateway-node:"], v["x-ratelimit-limit:"], v["x-ratelimit-remaining:"], v["retry-after:"]}'; \
	done

metrics:
	@for i in 1 2; do curl -s $(GATEWAY_URL)/admin/metrics; done
