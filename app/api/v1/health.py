"""
ClinicLead CRM - Health Check Endpoints

Health check endpoints for monitoring application and service status.
Used by load balancers, monitoring systems, and container orchestration.
"""

import time
from datetime import datetime
from typing import Dict, Any
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import text
import redis.asyncio as redis
import httpx

from app.core.config import settings
from app.core.deps import get_db, get_redis, get_http_client
from app.models import HealthResponse, StatusResponse
from app.core.logging import get_logger

logger = get_logger(__name__)
router = APIRouter()

# Application startup time for uptime calculation
APP_START_TIME = time.time()


@router.get("/healthz", response_model=HealthResponse, tags=["Health"])
async def health_check(
    db: AsyncSession = Depends(get_db),
    redis_client: redis.Redis = Depends(get_redis),
    http_client: httpx.AsyncClient = Depends(get_http_client),
) -> HealthResponse:
    """
    Comprehensive health check endpoint.
    
    Checks the status of all critical services:
    - Database connectivity
    - Redis cache connectivity  
    - External service connectivity
    - Application metrics
    
    Returns:
        HealthResponse: Detailed health status
    """
    services = {}
    overall_status = "healthy"
    
    # Check database connectivity
    try:
        await db.execute(text("SELECT 1"))
        services["database"] = "healthy"
        logger.debug("Database health check passed")
    except Exception as e:
        services["database"] = f"unhealthy: {str(e)}"
        overall_status = "unhealthy"
        logger.error(f"Database health check failed: {e}")
    
    # Check Redis connectivity
    try:
        await redis_client.ping()
        services["redis"] = "healthy"
        logger.debug("Redis health check passed")
    except Exception as e:
        services["redis"] = f"unhealthy: {str(e)}"
        overall_status = "unhealthy"
        logger.error(f"Redis health check failed: {e}")
    
    # Check external services (optional - won't fail health check)
    services.update(await _check_external_services(http_client))
    
    # Calculate uptime
    uptime = time.time() - APP_START_TIME
    
    return HealthResponse(
        status=overall_status,
        version=settings.VERSION,
        services=services,
        uptime=uptime,
    )


@router.get("/health", response_model=StatusResponse, tags=["Health"])
async def simple_health_check() -> StatusResponse:
    """
    Simple health check endpoint for basic monitoring.
    
    Returns basic application status without checking dependencies.
    Useful for container orchestration readiness probes.
    
    Returns:
        StatusResponse: Basic health status
    """
    return StatusResponse(
        status="healthy",
        message=f"ClinicLead CRM API v{settings.VERSION} is running"
    )


@router.get("/ping", tags=["Health"])
async def ping() -> Dict[str, str]:
    """
    Minimal ping endpoint for basic connectivity checks.
    
    Returns:
        dict: Simple pong response
    """
    return {"ping": "pong"}


@router.get("/readiness", response_model=StatusResponse, tags=["Health"])
async def readiness_check(
    db: AsyncSession = Depends(get_db),
    redis_client: redis.Redis = Depends(get_redis),
) -> StatusResponse:
    """
    Kubernetes readiness probe endpoint.
    
    Checks if the application is ready to serve traffic by verifying
    critical dependencies are available.
    
    Args:
        db: Database session
        redis_client: Redis client
        
    Returns:
        StatusResponse: Readiness status
        
    Raises:
        HTTPException: If critical services are unavailable
    """
    try:
        # Check database
        await db.execute(text("SELECT 1"))
        
        # Check Redis
        await redis_client.ping()
        
        logger.debug("Readiness check passed")
        return StatusResponse(
            status="ready",
            message="Application is ready to serve traffic"
        )
        
    except Exception as e:
        logger.error(f"Readiness check failed: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Application not ready: {str(e)}"
        )


@router.get("/liveness", response_model=StatusResponse, tags=["Health"])
async def liveness_check() -> StatusResponse:
    """
    Kubernetes liveness probe endpoint.
    
    Basic liveness check that indicates the application process
    is running and responding to requests.
    
    Returns:
        StatusResponse: Liveness status
    """
    return StatusResponse(
        status="alive",
        message="Application is alive and responding"
    )


async def _check_external_services(http_client: httpx.AsyncClient) -> Dict[str, str]:
    """
    Check external service connectivity.
    
    Args:
        http_client: HTTP client for external requests
        
    Returns:
        Dict[str, str]: External service status map
    """
    external_services = {}
    
    # Check SuiteCRM if configured
    if settings.SUITECRM_URL:
        try:
            response = await http_client.get(
                f"{settings.SUITECRM_URL}/health",
                timeout=settings.HEALTH_CHECK_TIMEOUT
            )
            if response.status_code == 200:
                external_services["suitecrm"] = "healthy"
            else:
                external_services["suitecrm"] = f"unhealthy: HTTP {response.status_code}"
        except Exception as e:
            external_services["suitecrm"] = f"unhealthy: {str(e)}"
    
    # Check OpenTelemetry collector if configured
    if settings.OTEL_EXPORTER_OTLP_ENDPOINT:
        try:
            # Try to reach the OTLP endpoint
            collector_health_url = settings.OTEL_EXPORTER_OTLP_ENDPOINT.replace(":4317", ":13133")
            response = await http_client.get(
                collector_health_url,
                timeout=settings.HEALTH_CHECK_TIMEOUT
            )
            if response.status_code == 200:
                external_services["otel_collector"] = "healthy"
            else:
                external_services["otel_collector"] = f"degraded: HTTP {response.status_code}"
        except Exception as e:
            external_services["otel_collector"] = f"degraded: {str(e)}"
    
    return external_services


@router.get("/metrics", tags=["Health"])
async def metrics_endpoint() -> Dict[str, Any]:
    """
    Basic metrics endpoint for monitoring.
    
    Returns basic application metrics in a simple format.
    For production, consider using Prometheus metrics format.
    
    Returns:
        Dict: Application metrics
    """
    uptime = time.time() - APP_START_TIME
    
    return {
        "app_info": {
            "name": settings.APP_NAME,
            "version": settings.VERSION,
            "environment": settings.ENVIRONMENT,
        },
        "runtime": {
            "uptime_seconds": uptime,
            "uptime_formatted": _format_uptime(uptime),
        },
        "config": {
            "debug": settings.DEBUG,
            "log_level": settings.LOG_LEVEL,
            "workers": settings.WORKERS,
        },
        "timestamp": datetime.utcnow().isoformat(),
    }


def _format_uptime(uptime_seconds: float) -> str:
    """
    Format uptime in a human-readable format.
    
    Args:
        uptime_seconds: Uptime in seconds
        
    Returns:
        str: Formatted uptime string
    """
    uptime = int(uptime_seconds)
    days = uptime // 86400
    hours = (uptime % 86400) // 3600
    minutes = (uptime % 3600) // 60
    seconds = uptime % 60
    
    if days > 0:
        return f"{days}d {hours}h {minutes}m {seconds}s"
    elif hours > 0:
        return f"{hours}h {minutes}m {seconds}s"
    elif minutes > 0:
        return f"{minutes}m {seconds}s"
    else:
        return f"{seconds}s"