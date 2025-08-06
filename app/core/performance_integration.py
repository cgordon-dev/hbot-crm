"""Performance Integration for ClinicLead CRM

This module integrates all performance optimization components with the
FastAPI application, providing startup/shutdown hooks and middleware.
"""

import asyncio
from contextlib import asynccontextmanager
from functools import wraps
from typing import AsyncGenerator, Optional

from fastapi import FastAPI, Request, Response
from fastapi.middleware.base import BaseHTTPMiddleware
from prometheus_client import make_asgi_app
import time

from sqlalchemy import select

from app.core.app_cache import (
    CacheMiddleware, cache_refresher, warm_cache_on_startup, cleanup_caches
)
from app.core.cache import cache as redis_cache, invalidator
from app.core.connection_pool import pool_manager
from app.core.database_optimization import db_optimizer
from app.core.config import get_settings
from app.core.logging import get_logger
from app.core.memory_optimizer import memory_optimizer
from app.core.performance_monitor import performance_monitor

logger = get_logger(__name__)
settings = get_settings()


class PerformanceMiddleware(BaseHTTPMiddleware):
    """Comprehensive performance monitoring middleware."""
    
    async def dispatch(self, request: Request, call_next):
        """Process request with performance monitoring."""
        start_time = time.time()
        
        # Add request ID for tracking
        request_id = request.headers.get("X-Request-ID", str(time.time()))
        request.state.request_id = request_id
        
        try:
            # Process request
            response = await call_next(request)
            
            # Calculate duration
            duration = time.time() - start_time
            
            # Record metrics
            performance_monitor.record_request(
                method=request.method,
                endpoint=request.url.path,
                status_code=response.status_code,
                duration=duration,
            )
            
            # Add performance headers
            response.headers["X-Response-Time"] = f"{duration:.3f}"
            response.headers["X-Request-ID"] = request_id
            
            return response
            
        except Exception as e:
            duration = time.time() - start_time
            
            # Record error
            performance_monitor.record_request(
                method=request.method,
                endpoint=request.url.path,
                status_code=500,
                duration=duration,
            )
            
            raise


@asynccontextmanager
async def performance_lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """
    Lifespan manager for performance optimization components.
    
    Handles initialization and cleanup of:
    - Redis cache connection
    - Database connection pools
    - Performance monitoring
    - Memory optimization
    - Cache warming
    """
    logger.info("Initializing performance optimization components")
    
    try:
        # Initialize Redis cache
        await redis_cache.initialize()
        logger.info("Redis cache initialized")
        
        # Create optimized database connection pools
        pool_manager.create_engine(
            name="default",
            pool_size=20,
            max_overflow=10,
            pool_recycle=3600,
        )
        
        # Create read replica pools if configured
        if hasattr(settings, 'READ_REPLICA_URLS'):
            await pool_manager.create_read_replica_engine(
                settings.READ_REPLICA_URLS,
                pool_size=10,
                max_overflow=5,
            )
        
        logger.info("Database connection pools initialized")
        
        # Start monitoring services
        await performance_monitor.start_monitoring()
        await memory_optimizer.start_monitoring()
        await pool_manager.start_health_monitoring()
        await pool_manager.start_leak_detection()
        
        logger.info("Monitoring services started")
        
        # Warm up caches
        await warm_cache_on_startup()
        
        # Start cache refresh scheduler
        await cache_refresher.start()
        
        # Register cache invalidation patterns
        _register_cache_invalidation_patterns()
        
        logger.info("Performance optimization initialized successfully")
        
        yield
        
    except Exception as e:
        logger.error(f"Performance initialization failed: {e}")
        raise
        
    finally:
        logger.info("Shutting down performance optimization components")
        
        # Stop monitoring services
        await performance_monitor.stop_monitoring()
        await memory_optimizer.stop_monitoring()
        await pool_manager.stop_health_monitoring()
        await pool_manager.stop_leak_detection()
        
        # Stop cache services
        await cache_refresher.stop()
        await cleanup_caches()
        await redis_cache.close()
        
        # Close database pools
        await pool_manager.dispose_all()
        
        logger.info("Performance optimization shutdown completed")


def _register_cache_invalidation_patterns() -> None:
    """Register common cache invalidation patterns."""
    # When a clinic is updated, invalidate related caches
    invalidator.register_invalidation(
        "clinics", "clinic:*",
        "search_results", "search:clinics:*"
    )
    invalidator.register_invalidation(
        "clinics", "clinic:*",
        "api_responses", "api:clinics:*"
    )
    
    # When a lead is updated, invalidate related caches
    invalidator.register_invalidation(
        "leads", "lead:*",
        "api_responses", "api:leads:*"
    )
    
    # When reviews are updated, invalidate clinic caches
    invalidator.register_invalidation(
        "reviews", "review:*",
        "clinics", "clinic:*"
    )


def setup_performance_optimization(app: FastAPI) -> None:
    """
    Set up all performance optimization components for the application.
    
    Args:
        app: FastAPI application instance
    """
    # Add performance middleware
    app.add_middleware(PerformanceMiddleware)
    
    # Add cache middleware with configuration
    cache_paths = {
        "/api/v1/clinics": 300,  # 5 minutes
        "/api/v1/leads": 180,    # 3 minutes
        "/api/v1/health": 60,    # 1 minute
    }
    app.add_middleware(
        CacheMiddleware,
        cache_paths=cache_paths,
        default_ttl=300,
    )
    
    # Mount Prometheus metrics endpoint
    metrics_app = make_asgi_app()
    app.mount("/metrics", metrics_app)
    
    # Add performance endpoints
    @app.get("/api/v1/performance/report")
    async def get_performance_report():
        """Get comprehensive performance report."""
        report = await performance_monitor.get_performance_report()
        return report
    
    @app.get("/api/v1/performance/cache/stats")
    async def get_cache_stats():
        """Get cache statistics."""
        return await redis_cache.get_stats()
    
    @app.get("/api/v1/performance/db/stats")
    async def get_db_stats():
        """Get database performance statistics."""
        return {
            "optimizer": db_optimizer.get_optimization_report(),
            "pools": {
                name: pool_manager.get_pool_status(name)
                for name in pool_manager.engines
            },
        }
    
    @app.get("/api/v1/performance/memory/stats")
    async def get_memory_stats():
        """Get memory usage statistics."""
        return memory_optimizer.get_memory_report()
    
    @app.post("/api/v1/performance/optimize")
    async def trigger_optimization():
        """Manually trigger performance optimization."""
        results = {
            "memory": await memory_optimizer.optimize_memory(),
            "cache": await redis_cache.optimize_memory(),
            "timestamp": time.time(),
        }
        return results
    
    @app.post("/api/v1/performance/cache/warm")
    async def warm_cache(namespace: str = "clinics"):
        """Manually trigger cache warming."""
        # Example: Warm clinic cache
        if namespace == "clinics":
            from app.models.clinic import Clinic
            
            async with pool_manager.get_db_session() as session:
                # Get top clinics by HBOT score
                query = select(Clinic).order_by(Clinic.hbot_score.desc()).limit(100)
                result = await session.execute(query)
                clinics = result.scalars().all()
                
                # Cache each clinic
                warmed = 0
                for clinic in clinics:
                    key = f"clinic:{clinic.id}"
                    await redis_cache.set(
                        key,
                        clinic.to_dict(),
                        namespace="clinics",
                        ttl=3600,
                    )
                    warmed += 1
                
                return {"warmed": warmed, "namespace": namespace}
        
        return {"error": "Unknown namespace"}


# Performance optimization presets
class PerformanceProfile:
    """Predefined performance optimization profiles."""
    
    @staticmethod
    def development() -> dict:
        """Development environment settings."""
        return {
            "db_pool_size": 5,
            "db_max_overflow": 5,
            "cache_ttl": 60,
            "monitoring_interval": 60,
            "memory_threshold_mb": 2048,
        }
    
    @staticmethod
    def production() -> dict:
        """Production environment settings."""
        return {
            "db_pool_size": 20,
            "db_max_overflow": 10,
            "cache_ttl": 300,
            "monitoring_interval": 300,
            "memory_threshold_mb": 4096,
        }
    
    @staticmethod
    def high_performance() -> dict:
        """High performance settings for heavy load."""
        return {
            "db_pool_size": 50,
            "db_max_overflow": 20,
            "cache_ttl": 600,
            "monitoring_interval": 60,
            "memory_threshold_mb": 8192,
        }


# Utility functions for performance tuning
async def auto_tune_performance() -> dict:
    """
    Automatically tune performance based on current metrics.
    
    Returns:
        Tuning recommendations and actions taken
    """
    recommendations = {
        "timestamp": time.time(),
        "actions": [],
        "recommendations": [],
    }
    
    # Get current performance metrics
    perf_report = await performance_monitor.get_performance_report()
    current_metrics = perf_report["current_metrics"]
    
    # Database pool tuning
    for engine_name in pool_manager.engines:
        optimization = await pool_manager.optimize_pool_size(engine_name)
        if optimization.get("recommendations"):
            recommendations["recommendations"].extend(
                optimization["recommendations"]
            )
    
    # Cache tuning
    cache_stats = await redis_cache.get_stats()
    if cache_stats.get("hit_rate", 0) < 70:
        recommendations["recommendations"].append(
            "Low cache hit rate. Consider increasing cache TTL or "
            "implementing cache warming strategies."
        )
    
    # Memory tuning
    memory_report = memory_optimizer.get_memory_report()
    if memory_report["current"]["memory"]["percent"] > 80:
        # Trigger memory optimization
        await memory_optimizer.optimize_memory()
        recommendations["actions"].append("Triggered memory optimization")
    
    # Response time tuning
    if current_metrics["response_times"]["p95"] > 0.5:
        recommendations["recommendations"].append(
            "High response times detected. Consider:\n"
            "- Implementing query optimization\n"
            "- Adding database indexes\n"
            "- Increasing cache coverage"
        )
    
    return recommendations


# Performance testing integration
async def run_performance_validation() -> dict:
    """
    Run performance validation tests.
    
    Returns:
        Validation results
    """
    from app.testing.performance_tests import run_api_performance_tests
    
    # Run performance tests
    results = await run_api_performance_tests("http://localhost:8000")
    
    # Validate against thresholds
    validation = {
        "passed": True,
        "results": results,
        "failures": [],
    }
    
    # Check response times
    for test_name, test_result in results["benchmarks"].get("api", {}).items():
        p95 = test_result["response_times"]["p95"]
        if p95 > 0.2:  # 200ms threshold
            validation["passed"] = False
            validation["failures"].append(
                f"{test_name}: P95 response time {p95:.3f}s exceeds threshold"
            )
    
    return validation