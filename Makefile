SHELL := /bin/bash
COMPOSE := docker compose -f deploy/compose/docker-compose.yml

.PHONY: help proto build test vet tidy up down reset logs ps wait demo load

help:
	@echo "proto   regenerate protobuf stubs (buf)"
	@echo "build   compile all binaries into bin/"
	@echo "test    run unit tests"
	@echo "vet     run go vet"
	@echo "up      build and start the full demo stack"
	@echo "wait    block until every service reports healthy"
	@echo "demo    run all end-to-end scenarios"
	@echo "load    run the load scenario"
	@echo "logs    follow service logs"
	@echo "down    stop the stack"
	@echo "reset   stop the stack and delete volumes"

proto:
	@command -v buf >/dev/null || { echo "buf is required: go install github.com/bufbuild/buf/cmd/buf@latest"; exit 1; }
	buf lint
	buf generate

build:
	go build -o bin/ ./cmd/...

tidy:
	go mod tidy

vet:
	go vet ./...

test:
	go test ./...

up:
	$(COMPOSE) up -d --build

wait:
	./scripts/wait-for-stack.sh

demo:
	./demo/run-all.sh

load:
	./demo/scenarios/08-load.sh

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v
