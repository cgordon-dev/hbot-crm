#!/bin/bash

# ClinicLead CRM - System Health Check Script
# Comprehensive health monitoring for all services

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
API_URL="${API_URL:-http://localhost:8000}"
SUITECRM_URL="${SUITECRM_URL:-http://localhost:8080}"
GRAFANA_URL="${GRAFANA_URL:-http://localhost:3000}"
PROMETHEUS_URL="${PROMETHEUS_URL:-http://localhost:9090}"

echo -e "${BLUE}🏥 ClinicLead CRM Health Check${NC}"
echo "============================================="
echo "Timestamp: $(date)"
echo ""

# Function to check HTTP endpoint
check_http() {
    local url=$1
    local name=$2
    local expected_code=${3:-200}
    
    if curl -f -s -o /dev/null -w "%{http_code}" --max-time 10 "$url" | grep -q "$expected_code"; then
        echo -e "${GREEN}✅ $name${NC} - OK"
        return 0
    else
        echo -e "${RED}❌ $name${NC} - FAILED"
        return 1
    fi
}

# Function to check Docker service
check_docker_service() {
    local service=$1
    if docker compose ps --format "table {{.Service}}\t{{.State}}" | grep -q "$service.*running"; then
        echo -e "${GREEN}✅ $service service${NC} - RUNNING"
        return 0
    else
        echo -e "${RED}❌ $service service${NC} - NOT RUNNING"
        return 1
    fi
}

# Function to check database connectivity
check_database() {
    if docker compose exec -T postgres pg_isready -U cliniclead > /dev/null 2>&1; then
        echo -e "${GREEN}✅ PostgreSQL${NC} - READY"
        
        # Check database contains expected tables
        if docker compose exec -T postgres psql -U cliniclead -d cliniclead -c "\dt" 2>/dev/null | grep -q "clinics"; then
            echo -e "${GREEN}✅ Database Schema${NC} - OK"
        else
            echo -e "${YELLOW}⚠️  Database Schema${NC} - INCOMPLETE"
        fi
        return 0
    else
        echo -e "${RED}❌ PostgreSQL${NC} - NOT READY"
        return 1
    fi
}

# Function to check Redis
check_redis() {
    if docker compose exec -T redis redis-cli ping 2>/dev/null | grep -q "PONG"; then
        echo -e "${GREEN}✅ Redis${NC} - OK"
        return 0
    else
        echo -e "${RED}❌ Redis${NC} - FAILED"
        return 1
    fi
}

# Function to check Celery workers
check_celery() {
    if docker compose exec -T worker celery -A app.celery inspect ping 2>/dev/null | grep -q "pong"; then
        echo -e "${GREEN}✅ Celery Workers${NC} - OK"
        
        # Check active tasks
        local active_tasks=$(docker compose exec -T worker celery -A app.celery inspect active 2>/dev/null | grep -c "uuid" || echo "0")
        echo -e "${BLUE}ℹ️  Active Tasks:${NC} $active_tasks"
        return 0
    else
        echo -e "${RED}❌ Celery Workers${NC} - FAILED"
        return 1
    fi
}

# Function to check system resources
check_resources() {
    echo -e "${BLUE}📊 System Resources:${NC}"
    
    # Docker system info
    local containers=$(docker ps --format "table {{.Names}}\t{{.Status}}" | grep -c "Up" || echo "0")
    echo -e "${BLUE}ℹ️  Running Containers:${NC} $containers"
    
    # Disk usage
    local disk_usage=$(df -h . | awk 'NR==2 {print $5}' | sed 's/%//')
    if [ "$disk_usage" -gt 80 ]; then
        echo -e "${RED}⚠️  Disk Usage:${NC} ${disk_usage}% (HIGH)"
    else
        echo -e "${GREEN}✅ Disk Usage:${NC} ${disk_usage}%"
    fi
    
    # Memory usage (if available)
    if command -v free >/dev/null 2>&1; then
        local mem_usage=$(free | grep Mem | awk '{printf("%.0f", $3/$2 * 100.0)}')
        if [ "$mem_usage" -gt 80 ]; then
            echo -e "${RED}⚠️  Memory Usage:${NC} ${mem_usage}% (HIGH)"
        else
            echo -e "${GREEN}✅ Memory Usage:${NC} ${mem_usage}%"
        fi
    fi
}

# Function to check application metrics
check_metrics() {
    echo -e "${BLUE}📈 Application Metrics:${NC}"
    
    # Total clinics
    local total_clinics=$(docker compose exec -T postgres psql -U cliniclead -d cliniclead -t -c "SELECT COUNT(*) FROM clinics;" 2>/dev/null | tr -d ' ' || echo "N/A")
    echo -e "${BLUE}ℹ️  Total Clinics:${NC} $total_clinics"
    
    # High HBOT score clinics
    local high_score_clinics=$(docker compose exec -T postgres psql -U cliniclead -d cliniclead -t -c "SELECT COUNT(*) FROM clinics WHERE hbot_score >= 70;" 2>/dev/null | tr -d ' ' || echo "N/A")
    echo -e "${BLUE}ℹ️  High HBOT Score Clinics:${NC} $high_score_clinics"
    
    # Recent ETL jobs
    local recent_jobs=$(docker compose exec -T postgres psql -U cliniclead -d cliniclead -t -c "SELECT COUNT(*) FROM etl_jobs WHERE created_at >= NOW() - INTERVAL '24 hours';" 2>/dev/null | tr -d ' ' || echo "N/A")
    echo -e "${BLUE}ℹ️  ETL Jobs (24h):${NC} $recent_jobs"
}

# Main health check execution
main() {
    local overall_status=0
    
    echo -e "${BLUE}🐳 Docker Services:${NC}"
    check_docker_service "api" || overall_status=1
    check_docker_service "worker" || overall_status=1
    check_docker_service "postgres" || overall_status=1
    check_docker_service "redis" || overall_status=1
    check_docker_service "suitecrm" || overall_status=1
    check_docker_service "grafana" || overall_status=1
    check_docker_service "prometheus" || overall_status=1
    
    echo ""
    echo -e "${BLUE}🔌 Service Connectivity:${NC}"
    check_database || overall_status=1
    check_redis || overall_status=1
    check_celery || overall_status=1
    
    echo ""
    echo -e "${BLUE}🌐 HTTP Endpoints:${NC}"
    check_http "$API_URL/healthz" "API Health" || overall_status=1
    check_http "$API_URL/docs" "API Documentation" || overall_status=1
    check_http "$SUITECRM_URL" "SuiteCRM" || overall_status=1
    check_http "$GRAFANA_URL/api/health" "Grafana" || overall_status=1
    check_http "$PROMETHEUS_URL/-/healthy" "Prometheus" || overall_status=1
    
    echo ""
    check_resources
    
    echo ""
    check_metrics
    
    echo ""
    echo "============================================="
    if [ $overall_status -eq 0 ]; then
        echo -e "${GREEN}🎉 Overall Status: HEALTHY${NC}"
        exit 0
    else
        echo -e "${RED}💥 Overall Status: UNHEALTHY${NC}"
        echo -e "${YELLOW}Check the logs with: docker compose logs${NC}"
        exit 1
    fi
}

# Script options
case "${1:-check}" in
    "check")
        main
        ;;
    "quick")
        echo -e "${BLUE}🏥 Quick Health Check${NC}"
        check_http "$API_URL/healthz" "API" && echo -e "${GREEN}✅ System is responding${NC}" || echo -e "${RED}❌ System is down${NC}"
        ;;
    "services")
        echo -e "${BLUE}🐳 Service Status:${NC}"
        docker compose ps
        ;;
    "logs")
        echo -e "${BLUE}📋 Recent Logs:${NC}"
        docker compose logs --tail=50 api worker
        ;;
    *)
        echo "Usage: $0 [check|quick|services|logs]"
        echo "  check    - Full health check (default)"
        echo "  quick    - Quick API response check"
        echo "  services - Show service status"
        echo "  logs     - Show recent logs"
        exit 1
        ;;
esac