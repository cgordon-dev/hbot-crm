"""
ClinicLead CRM - FastAPI Application Entry Point

Main application factory with middleware, routing, lifecycle management, and OpenTelemetry integration.
Provides production-ready configuration with proper error handling and observability.
"""

from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from app.api.v1 import api_router
from app.views.template_views import router as template_router
from app.core.config import settings
from app.core.logging import setup_logging, get_logger
from app.core.middleware import setup_middleware
from app.core.deps import cleanup_dependencies
from app.core.performance_integration import (
    performance_lifespan, setup_performance_optimization
)
from app.db.session import engine, Base

# Initialize logging
setup_logging(settings.LOG_LEVEL)
logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """
    Application lifespan manager for startup and shutdown events.
    
    Handles:
    - Performance optimization setup
    - Database table creation
    - Service initialization
    - Resource cleanup on shutdown
    
    Args:
        app: FastAPI application instance
        
    Yields:
        None: Control back to FastAPI
    """
    # Use the performance lifespan as the main context
    async with performance_lifespan(app):
        # Startup
        logger.info("Starting ClinicLead CRM application", version=settings.VERSION)
        
        try:
            # Create database tables
            # Note: We're using the optimized connection pool from performance_lifespan
            from app.core.connection_pool import pool_manager
            async with pool_manager.get_db_session() as session:
                from app.db.base import Base
                await session.run_sync(Base.metadata.create_all)
            logger.info("Database tables created/verified")
            
            # Initialize real-time event system
            if settings.SSE_ENABLED:
                from app.realtime.sse_manager import sse_manager
                from app.realtime.event_broadcaster import event_broadcaster
                from app.realtime.redis_pubsub import redis_event_backend
                from app.realtime.integrations import integration_manager
                
                logger.info("Starting real-time event system")
                
                # Start SSE manager
                await sse_manager.start()
                
                # Start event broadcaster
                await event_broadcaster.start()
                
                # Start Redis backend if enabled
                if settings.SSE_ENABLE_REDIS:
                    await redis_event_backend.start()
                
                # Start integration manager
                await integration_manager.start()
                
                logger.info("Real-time event system started successfully")
            else:
                logger.info("Real-time event system disabled in configuration")
            
            # Initialize OpenTelemetry if configured
            if settings.OTEL_EXPORTER_OTLP_ENDPOINT:
                from opentelemetry import trace
                from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
                from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
                from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
                from opentelemetry.instrumentation.redis import RedisInstrumentor
                from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
                from opentelemetry.sdk.trace import TracerProvider
                from opentelemetry.sdk.trace.export import BatchSpanProcessor
                from opentelemetry.sdk.resources import Resource, SERVICE_NAME
                
                # Configure tracing
                resource = Resource.create({SERVICE_NAME: settings.OTEL_SERVICE_NAME})
                tracer = TracerProvider(resource=resource)
                span_processor = BatchSpanProcessor(
                    OTLPSpanExporter(endpoint=settings.OTEL_EXPORTER_OTLP_ENDPOINT)
                )
                tracer.add_span_processor(span_processor)
                trace.set_tracer_provider(tracer)
                
                # Instrument components
                FastAPIInstrumentor.instrument_app(app)
                # Use the optimized engine from pool_manager
                if hasattr(pool_manager, 'engines') and 'default' in pool_manager.engines:
                    SQLAlchemyInstrumentor().instrument(
                        engine=pool_manager.engines['default'].sync_engine
                    )
                RedisInstrumentor().instrument()
                HTTPXClientInstrumentor().instrument()
                
                logger.info("OpenTelemetry instrumentation configured")
            
            logger.info("Application startup completed successfully")
            
        except Exception as e:
            logger.error(f"Application startup failed: {e}", exc_info=True)
            raise
        
        yield
        
        # Shutdown
        logger.info("Shutting down ClinicLead CRM application")
        
        try:
            # Shutdown real-time event system
            if settings.SSE_ENABLED:
                logger.info("Shutting down real-time event system")
                
                # Stop integration manager
                await integration_manager.stop()
                
                # Stop Redis backend
                if settings.SSE_ENABLE_REDIS:
                    await redis_event_backend.stop()
                
                # Stop event broadcaster
                await event_broadcaster.stop()
                
                # Stop SSE manager
                await sse_manager.stop()
                
                logger.info("Real-time event system shutdown completed")
            
            # Cleanup dependencies
            await cleanup_dependencies()
            
            logger.info("Application shutdown completed successfully")
            
        except Exception as e:
            logger.error(f"Application shutdown error: {e}", exc_info=True)


def create_application() -> FastAPI:
    """
    Application factory function.
    
    Creates and configures the FastAPI application with:
    - Middleware for security, CORS, and monitoring
    - API routing with versioning
    - Exception handlers
    - Static file serving
    - Template configuration
    
    Returns:
        FastAPI: Configured FastAPI application instance
    """
    app = FastAPI(
        title=settings.APP_NAME,
        description="Advanced lead management and CRM system for healthcare clinics",
        version=settings.VERSION,
        docs_url="/docs" if settings.DEBUG else None,
        redoc_url="/redoc" if settings.DEBUG else None,
        openapi_url="/openapi.json" if settings.DEBUG else None,
        lifespan=lifespan,
    )
    
    # Configure middleware (order matters - see middleware.py)
    setup_middleware(app)
    
    # Setup performance optimization (adds performance middleware and endpoints)
    setup_performance_optimization(app)
    
    # Mount static files (if directory exists)
    try:
        app.mount("/static", StaticFiles(directory="app/static"), name="static")
    except RuntimeError:
        logger.warning("Static files directory not found, skipping mount")
    
    # API Routes
    app.include_router(api_router, prefix=settings.API_V1_STR)
    
    # Template Routes (server-side rendered pages)
    app.include_router(template_router)
    
    # Exception Handlers
    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
        """Handle HTTP exceptions with structured logging."""
        logger.warning(
            "HTTP exception",
            status_code=exc.status_code,
            detail=exc.detail,
            path=request.url.path,
            method=request.method,
        )
        
        return JSONResponse(
            status_code=exc.status_code,
            content={
                "error": "HTTP Error",
                "message": exc.detail,
                "status_code": exc.status_code,
                "path": request.url.path,
            },
        )
    
    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        """Handle request validation errors."""
        logger.warning(
            "Validation error",
            errors=exc.errors(),
            path=request.url.path,
            method=request.method,
        )
        
        return JSONResponse(
            status_code=422,
            content={
                "error": "Validation Error",
                "message": "Request validation failed",
                "details": exc.errors(),
                "path": request.url.path,
            },
        )
    
    @app.exception_handler(Exception)
    async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        """Handle unexpected exceptions."""
        request_id = getattr(request.state, "request_id", "unknown")
        
        logger.error(
            "Unhandled exception",
            exc_info=exc,
            path=request.url.path,
            method=request.method,
            request_id=request_id,
        )
        
        # Return different responses based on environment
        if settings.DEBUG:
            return JSONResponse(
                status_code=500,
                content={
                    "error": "Internal Server Error",
                    "message": str(exc),
                    "type": type(exc).__name__,
                    "request_id": request_id,
                },
            )
        else:
            return JSONResponse(
                status_code=500,
                content={
                    "error": "Internal Server Error",
                    "message": "An unexpected error occurred",
                    "request_id": request_id,
                },
            )
    
    # Root endpoint
    @app.get("/", tags=["Root"])
    async def root() -> dict:
        """Root endpoint with basic application info."""
        return {
            "name": settings.APP_NAME,
            "version": settings.VERSION,
            "environment": settings.ENVIRONMENT,
            "docs_url": "/docs" if settings.DEBUG else None,
            "api_url": settings.API_V1_STR,
        }
    
    logger.info(f"FastAPI application created: {settings.APP_NAME} v{settings.VERSION}")
    return app


# Application instance
app = create_application()


if __name__ == "__main__":
    import uvicorn
    
    logger.info(f"Starting server: {settings.HOST}:{settings.PORT}")
    
    uvicorn.run(
        "app.main:app",
        host=settings.HOST,
        port=settings.PORT,
        reload=settings.RELOAD,
        workers=settings.WORKERS if not settings.RELOAD else 1,
        log_level=settings.LOG_LEVEL.lower(),
        access_log=True,
        server_header=False,  # Security: hide server info
        date_header=False,    # Security: hide date header
    )