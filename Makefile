COMPOSE := docker compose

# Dev-only JWT secret; must match the gateway's fallback in docker-compose.yml.
# Override both by exporting IRONWORK_JWT_SECRET.
export IRONWORK_JWT_SECRET ?= ironwork-dev-only-secret-change-me-in-prod

.PHONY: proto build lint test test-short certs dev down logs migrate clean help token admin-token console demo demo-down demo-logs

help: ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "%-12s %s\n", $$1, $$2}'

proto: ## Regenerate gen/ from proto/ (buf remote plugins; needs network on first run)
	buf lint
	buf generate

build: ## Compile all packages
	go build ./...

lint: ## golangci-lint over the module
	golangci-lint run

test: ## All tests (migration test needs Docker)
	go test ./...

test-short: ## Tests that need no Docker
	go test -short ./...

certs: certs/ca.pem ## Generate mTLS material (prerequisite — nothing connects without it)

# Regenerates whenever the SAN list in the script changes.
certs/ca.pem: scripts/gen-certs.sh
	./scripts/gen-certs.sh

dev: certs ## Boot the full cluster via compose
	$(COMPOSE) up --build -d
	@echo "cluster starting: open the console via the URL from 'make console', or curl -s localhost:8080/health"

down: ## Stop the cluster and drop volumes
	$(COMPOSE) down -v

logs: ## Tail cluster logs
	$(COMPOSE) logs -f

migrate: ## Apply migrations to localhost:5433 (outside compose)
	go run ./cmd/migrate

clean: down ## down + remove generated certs
	rm -rf certs

# Token claims; override e.g.  make -s token SUB=alice SCOPE="jobs:read" TTL=15m
SUB   ?= dev
SCOPE ?= jobs:read jobs:write
TTL   ?= 1h

token: ## Print a JWT (default jobs:read jobs:write, 1h; override SUB= SCOPE= TTL=)
	@go run ./cmd/token -sub "$(SUB)" -scope "$(SCOPE)" -ttl $(TTL)

admin-token: ## Print a 1h JWT that can also partition/heal the CRDT replicas
	@go run ./cmd/token -sub admin -scope "jobs:read jobs:write cluster:admin"

console: ## Print a URL that opens the local console with a ready-made 8h admin token
	@echo "http://localhost:8080/#token=$$(go run ./cmd/token -sub console -scope 'jobs:read jobs:write cluster:admin' -ttl 8h)"

# --- Public demo (docker-compose.demo.yml + Caddy; see DEMO.md) ---
# The Makefile exports a dev JWT secret for the targets above; unset it here
# so the demo takes IRONWORK_JWT_SECRET from deploy/demo/.env (a shell
# variable would otherwise win over --env-file).
DEMO_ENV     := deploy/demo/.env
DEMO_COMPOSE := env -u IRONWORK_JWT_SECRET $(COMPOSE) --env-file $(DEMO_ENV) -f docker-compose.yml -f docker-compose.demo.yml

demo: certs ## Boot the public demo: HTTPS via Caddy, demo mode (needs deploy/demo/.env)
	@test -f $(DEMO_ENV) || { echo "missing $(DEMO_ENV): cp deploy/demo/.env.example $(DEMO_ENV) and fill it in"; exit 1; }
	$(DEMO_COMPOSE) up --build -d --remove-orphans
	@echo "demo starting at https://$$(sed -n 's/^DEMO_SITE=//p' $(DEMO_ENV)) (first boot: allow a minute for the certificate)"

demo-down: ## Stop the public demo (keeps its data volumes)
	$(DEMO_COMPOSE) down

demo-logs: ## Tail the public demo's logs
	$(DEMO_COMPOSE) logs -f --tail=100
