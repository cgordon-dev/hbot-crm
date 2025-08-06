# ClinicLead CRM - Development Makefile
# Common operations for development and deployment

.PHONY: help build up down logs clean test backup restore health

# Default target
help: ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# Environment setup
setup: ## Copy environment template and create directories
	@echo "Setting up ClinicLead CRM environment..."
	@cp -n .env.example .env || true
	@mkdir -p logs data/{nppes,cms,exports} database/backups
	@echo "✅ Environment setup complete"
	@echo "📝 Please edit .env file with your configuration"

# Docker operations
build: ## Build all custom images
	@echo "🔨 Building ClinicLead images..."
	docker compose build --no-cache

up: ## Start all services in development mode
	@echo "🚀 Starting ClinicLead CRM..."
	docker compose up -d
	@make health

up-prod: ## Start services in production mode
	@echo "🚀 Starting ClinicLead CRM (Production)..."
	docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
	@make health

down: ## Stop all services
	@echo "⏹️  Stopping ClinicLead CRM..."
	docker compose down

down-volumes: ## Stop services and remove volumes
	@echo "⚠️  Stopping services and removing volumes..."
	docker compose down -v

restart: ## Restart all services
	@echo "🔄 Restarting ClinicLead CRM..."
	docker compose restart

# Logging and monitoring
logs: ## Show logs from all services
	docker compose logs -f

logs-api: ## Show API service logs
	docker compose logs -f api

logs-worker: ## Show worker service logs
	docker compose logs -f worker

logs-db: ## Show database logs
	docker compose logs -f postgres

# Health checks
health: ## Check health of all services
	@echo "🏥 Checking service health..."
	@sleep 5
	@docker compose ps
	@echo "\n📊 Service endpoints:"
	@echo "  API/Dashboard: http://localhost:8000"
	@echo "  SuiteCRM:      http://localhost:8080"
	@echo "  Grafana:       http://localhost:3000"
	@echo "  Prometheus:    http://localhost:9090"
	@echo "  pgAdmin:       http://localhost:5050"

status: ## Show detailed service status
	@echo "📈 System Status:"
	@docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}\t{{.BlockIO}}"

# Database operations
db-shell: ## Connect to PostgreSQL shell
	docker compose exec postgres psql -U cliniclead -d cliniclead

db-backup: ## Create database backup
	@echo "💾 Creating database backup..."
	@mkdir -p database/backups
	docker compose exec postgres pg_dump -U cliniclead cliniclead | gzip > database/backups/backup_$(shell date +%Y%m%d_%H%M%S).sql.gz
	@echo "✅ Backup created in database/backups/"

db-restore: ## Restore latest database backup (DESTRUCTIVE)
	@echo "⚠️  This will restore the latest backup and OVERWRITE current data!"
	@echo "Press Ctrl+C to cancel, or Enter to continue..."
	@read
	@latest=$$(ls -t database/backups/*.sql.gz | head -n1); \
	echo "Restoring $$latest..."; \
	gunzip -c "$$latest" | docker compose exec -T postgres psql -U cliniclead -d cliniclead

db-reset: ## Reset database (DESTRUCTIVE)
	@echo "⚠️  This will DELETE ALL DATA and recreate the database!"
	@echo "Press Ctrl+C to cancel, or Enter to continue..."
	@read
	docker compose down postgres
	docker volume rm hbot-crm_postgres_data || true
	docker compose up -d postgres
	@echo "✅ Database reset complete"

# Development operations
dev-shell: ## Open shell in API container
	docker compose exec api bash

dev-python: ## Open Python shell with app context
	docker compose exec api python -c "from app.main import app; from app.database import SessionLocal; print('App context loaded')"

dev-test: ## Run tests
	docker compose exec api python -m pytest tests/ -v

dev-test-cov: ## Run tests with coverage
	docker compose exec api python -m pytest tests/ -v --cov=app --cov-report=html --cov-report=term

dev-format: ## Format code with black and isort
	docker compose exec api black app/ tests/
	docker compose exec api isort app/ tests/

dev-lint: ## Run linting
	docker compose exec api flake8 app/ tests/

dev-mypy: ## Run type checking
	docker compose exec api mypy app/

dev-security: ## Run security checks
	docker compose exec api bandit -r app/ -f json -o bandit-report.json

dev-pre-commit: ## Run all pre-commit hooks
	docker compose exec api pre-commit run --all-files

# Poetry-based local development
poetry-install: ## Install dependencies with Poetry
	poetry install

poetry-shell: ## Activate Poetry shell
	poetry shell

poetry-run: ## Run FastAPI with Poetry
	poetry run uvicorn app.main:app --reload --host 0.0.0.0 --port 8000

poetry-test: ## Run tests with Poetry
	poetry run pytest tests/ -v

poetry-format: ## Format code with Poetry
	poetry run black app/ tests/
	poetry run isort app/ tests/

poetry-lint: ## Run linting with Poetry
	poetry run flake8 app/ tests/
	poetry run mypy app/

poetry-worker: ## Run Celery worker with Poetry
	poetry run celery worker -A app.tasks.celery_app:celery_app --loglevel=info

poetry-beat: ## Run Celery beat with Poetry
	poetry run celery beat -A app.tasks.celery_app:celery_app --loglevel=info

# Data operations
ingest-nppes: ## Trigger NPPES data ingestion
	curl -X POST http://localhost:8000/ingest/nppes

ingest-cms: ## Trigger CMS data ingestion
	curl -X POST http://localhost:8000/ingest/cms

export-leads: ## Export high-scoring leads to CSV
	@mkdir -p data/exports
	curl -X GET "http://localhost:8000/leads?hbot_score_min=70&format=csv" > data/exports/leads_$(shell date +%Y%m%d).csv
	@echo "✅ Leads exported to data/exports/"

# Monitoring operations
metrics: ## Show key application metrics
	@echo "📊 Application Metrics:"
	@echo "Total Clinics:"
	@docker compose exec postgres psql -U cliniclead -d cliniclead -t -c "SELECT COUNT(*) FROM clinics;" 2>/dev/null || echo "N/A"
	@echo "High HBOT Score Clinics:"
	@docker compose exec postgres psql -U cliniclead -d cliniclead -t -c "SELECT COUNT(*) FROM clinics WHERE hbot_score >= 70;" 2>/dev/null || echo "N/A"
	@echo "Recent Jobs (24h):"
	@docker compose exec postgres psql -U cliniclead -d cliniclead -t -c "SELECT COUNT(*) FROM etl_jobs WHERE created_at >= NOW() - INTERVAL '24 hours';" 2>/dev/null || echo "N/A"

grafana-backup: ## Backup Grafana dashboards
	@mkdir -p monitoring/grafana/backups
	docker compose exec grafana grafana-cli admin export-dashboard > monitoring/grafana/backups/dashboards_$(shell date +%Y%m%d).json
	@echo "✅ Grafana dashboards backed up"

# Cleanup operations
clean: ## Clean up Docker resources
	@echo "🧹 Cleaning up Docker resources..."
	docker compose down
	docker system prune -f
	docker volume prune -f

clean-all: ## Clean up everything including volumes (DESTRUCTIVE)
	@echo "⚠️  This will DELETE ALL DATA including volumes!"
	@echo "Press Ctrl+C to cancel, or Enter to continue..."
	@read
	docker compose down -v
	docker system prune -af
	docker volume prune -f

# Security operations
security-scan: ## Run security scan on containers
	@echo "🔒 Running security scan..."
	docker run --rm -v /var/run/docker.sock:/var/run/docker.sock aquasecurity/trivy image cliniclead-fastapi:latest

update-deps: ## Update all dependencies
	@echo "📦 Updating dependencies..."
	docker compose build --no-cache
	docker compose up -d

# Production operations
prod-deploy: ## Deploy to production (use with caution)
	@echo "🚀 Deploying to production..."
	@echo "Make sure you have:"
	@echo "  1. Updated .env with production values"
	@echo "  2. Configured DNS for your domains"
	@echo "  3. Set up SSL certificates"
	@echo "Press Ctrl+C to cancel, or Enter to continue..."
	@read
	docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
	@make health

# Quick development workflow
dev: setup build up ## Full development setup (setup + build + up)

quick: ## Quick restart for development
	docker compose restart api worker
	@make health

# Utility targets
env-check: ## Check environment configuration
	@echo "🔍 Environment Check:"
	@echo "ENVIRONMENT: $${ENVIRONMENT:-not set}"
	@echo "API_DOMAIN: $${API_DOMAIN:-localhost}"
	@echo "POSTGRES_DB: $${POSTGRES_DB:-cliniclead}"
	@echo "Redis configured: $$(if [ -n "$${REDIS_PASSWORD}" ]; then echo "✅"; else echo "❌"; fi)"
	@echo "Secret key set: $$(if [ -n "$${SECRET_KEY}" ] && [ "$${SECRET_KEY}" != "your-secret-key-change-in-production-min-32-chars" ]; then echo "✅"; else echo "❌"; fi)"

install-tools: ## Install development tools locally
	pip install docker-compose ctop
	@echo "✅ Development tools installed"

# Help is the default target
.DEFAULT_GOAL := help