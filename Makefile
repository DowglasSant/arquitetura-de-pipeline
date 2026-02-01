# ═══════════════════════════════════════════════════════════════════════════════
#  PIPELINE ARCHITECTURE LAB - Makefile
# ═══════════════════════════════════════════════════════════════════════════════

.PHONY: help deps build run-monolith run-distributed infra-up infra-down clean

# Cores para output
CYAN := \033[36m
GREEN := \033[32m
YELLOW := \033[33m
RESET := \033[0m

help: ## Mostra esta ajuda
	@echo ""
	@echo "$(CYAN)═══════════════════════════════════════════════════════════════$(RESET)"
	@echo "$(CYAN)         PIPELINE ARCHITECTURE LAB - Comandos$(RESET)"
	@echo "$(CYAN)═══════════════════════════════════════════════════════════════$(RESET)"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-20s$(RESET) %s\n", $$1, $$2}'
	@echo ""

# ─────────────────────────────────────────────────────────────────────────────
# SETUP
# ─────────────────────────────────────────────────────────────────────────────

deps: ## Instala dependências Go
	@echo "$(CYAN)📦 Downloading dependencies...$(RESET)"
	go mod download
	go mod tidy

build: ## Compila todos os binários
	@echo "$(CYAN)🔨 Building monolith...$(RESET)"
	go build -o bin/monolith ./monolith
	@echo "$(CYAN)🔨 Building distributed services...$(RESET)"
	go build -o bin/producer ./distributed/producer
	go build -o bin/validator ./distributed/validator
	go build -o bin/transformer ./distributed/transformer
	go build -o bin/consumer ./distributed/consumer
	@echo "$(GREEN)✅ Build complete!$(RESET)"

# ─────────────────────────────────────────────────────────────────────────────
# MONOLITH
# ─────────────────────────────────────────────────────────────────────────────

run-monolith: ## Executa o pipeline monolítico
	@echo "$(CYAN)🚀 Running Monolithic Pipeline...$(RESET)"
	@echo ""
	go run ./monolith

# ─────────────────────────────────────────────────────────────────────────────
# DISTRIBUTED
# ─────────────────────────────────────────────────────────────────────────────

infra-up: ## Sobe infraestrutura Kafka (docker-compose)
	@echo "$(CYAN)🐳 Starting Kafka infrastructure...$(RESET)"
	cd distributed && docker-compose up -d zookeeper kafka kafka-ui
	@echo ""
	@echo "$(YELLOW)⏳ Waiting for Kafka to be ready...$(RESET)"
	@sleep 10
	@echo "$(GREEN)✅ Infrastructure is up!$(RESET)"
	@echo ""
	@echo "$(CYAN)Kafka UI available at: http://localhost:8080$(RESET)"

infra-down: ## Para infraestrutura Kafka
	@echo "$(CYAN)🛑 Stopping infrastructure...$(RESET)"
	cd distributed && docker-compose down -v
	@echo "$(GREEN)✅ Infrastructure stopped$(RESET)"

run-distributed: ## Executa todos os serviços distribuídos via docker-compose
	@echo "$(CYAN)🚀 Running Distributed Pipeline...$(RESET)"
	cd distributed && docker-compose up --build

run-producer: ## Executa apenas o producer (requer Kafka rodando)
	@echo "$(CYAN)🚀 Running Producer...$(RESET)"
	go run ./distributed/producer

run-validator: ## Executa apenas o validator (requer Kafka rodando)
	@echo "$(CYAN)🚀 Running Validator...$(RESET)"
	go run ./distributed/validator

run-transformer: ## Executa apenas o transformer (requer Kafka rodando)
	@echo "$(CYAN)🚀 Running Transformer...$(RESET)"
	go run ./distributed/transformer

run-consumer: ## Executa apenas o consumer (requer Kafka rodando)
	@echo "$(CYAN)🚀 Running Consumer...$(RESET)"
	go run ./distributed/consumer

# Executa todos os serviços em terminais separados (para desenvolvimento local)
run-all-local: infra-up ## Executa todos os serviços localmente (abre novos terminais)
	@echo "$(CYAN)🚀 Starting all services locally...$(RESET)"
	@echo "$(YELLOW)Open 4 terminal windows and run:$(RESET)"
	@echo "  Terminal 1: make run-consumer"
	@echo "  Terminal 2: make run-transformer"
	@echo "  Terminal 3: make run-validator"
	@echo "  Terminal 4: make run-producer"

# ─────────────────────────────────────────────────────────────────────────────
# CLEANUP
# ─────────────────────────────────────────────────────────────────────────────

clean: ## Remove binários e arquivos gerados
	@echo "$(CYAN)🧹 Cleaning...$(RESET)"
	rm -rf bin/
	rm -f alarms.jsonl
	rm -f processed_alarms.jsonl
	rm -rf distributed/data/
	@echo "$(GREEN)✅ Clean complete$(RESET)"

# ─────────────────────────────────────────────────────────────────────────────
# TESTS
# ─────────────────────────────────────────────────────────────────────────────

test: ## Executa testes
	@echo "$(CYAN)🧪 Running tests...$(RESET)"
	go test -v ./...

test-coverage: ## Executa testes com cobertura
	@echo "$(CYAN)🧪 Running tests with coverage...$(RESET)"
	go test -v -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "$(GREEN)✅ Coverage report: coverage.html$(RESET)"
