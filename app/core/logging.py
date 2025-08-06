"""
Structured Logging Configuration

Centralized logging setup with structured logging support using structlog,
OpenTelemetry integration, and environment-specific formatting.
"""

import logging
import sys
from typing import Any, Dict, Optional

import structlog
from opentelemetry import trace
from opentelemetry.instrumentation.logging import LoggingInstrumentor

from app.core.config import settings


def setup_logging(log_level: str = "INFO") -> None:
    """
    Configure structured logging with OpenTelemetry integration.
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
    """
    # Use global settings instance
    
    # Configure standard library logging
    logging.basicConfig(
        format="%(message)s",
        stream=sys.stdout,
        level=getattr(logging, log_level.upper()),
    )
    
    # Configure structlog
    processors = [
        structlog.stdlib.filter_by_level,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]
    
    # Add OpenTelemetry context if tracing is enabled
    if settings.OTEL_EXPORTER_OTLP_ENDPOINT:
        processors.append(add_opentelemetry_context)
        LoggingInstrumentor().instrument(set_logging_format=True)
    
    # Choose formatter based on environment
    if settings.LOG_FORMAT.lower() == "json":
        processors.append(structlog.processors.JSONRenderer())
    else:
        processors.append(
            structlog.dev.ConsoleRenderer(colors=not settings.ENVIRONMENT == "production")
        )
    
    structlog.configure(
        processors=processors,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
    
    # Configure specific loggers
    configure_loggers(log_level)


def add_opentelemetry_context(
    logger: Any, method_name: str, event_dict: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Add OpenTelemetry trace context to log records.
    
    Args:
        logger: Logger instance
        method_name: Log method name
        event_dict: Event dictionary
        
    Returns:
        Updated event dictionary with trace context
    """
    span = trace.get_current_span()
    if span != trace.INVALID_SPAN:
        span_context = span.get_span_context()
        event_dict["trace_id"] = f"{span_context.trace_id:032x}"
        event_dict["span_id"] = f"{span_context.span_id:016x}"
        event_dict["trace_flags"] = f"{span_context.trace_flags:02x}"
    
    return event_dict


def configure_loggers(log_level: str) -> None:
    """
    Configure specific loggers with appropriate levels.
    
    Args:
        log_level: Base logging level
    """
    # Suppress noisy third-party loggers
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("asyncio").setLevel(logging.WARNING)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    
    # Application loggers
    logging.getLogger("app").setLevel(getattr(logging, log_level.upper()))
    logging.getLogger("celery").setLevel(logging.INFO)
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
    
    # Set database logging for development
    if settings.DEBUG:
        logging.getLogger("sqlalchemy.engine").setLevel(logging.INFO)


def get_logger(name: str) -> structlog.BoundLogger:
    """
    Get a structured logger instance.
    
    Args:
        name: Logger name (typically __name__)
        
    Returns:
        Configured structlog logger
    """
    return structlog.get_logger(name)


# Custom logging context managers and utilities
class LogContext:
    """Context manager for adding structured logging context."""
    
    def __init__(self, logger: structlog.BoundLogger, **context: Any):
        self.logger = logger
        self.context = context
        self.bound_logger: Optional[structlog.BoundLogger] = None
    
    def __enter__(self) -> structlog.BoundLogger:
        self.bound_logger = self.logger.bind(**self.context)
        return self.bound_logger
    
    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type:
            self.bound_logger.error(
                "Exception occurred in log context",
                exc_info=(exc_type, exc_val, exc_tb),
            )


def log_function_call(func_name: str, **kwargs: Any) -> LogContext:
    """
    Create a logging context for function calls.
    
    Args:
        func_name: Function name
        **kwargs: Additional context
        
    Returns:
        LogContext instance
    """
    logger = get_logger(__name__)
    return LogContext(logger, function=func_name, **kwargs)


def log_api_request(
    method: str, path: str, user_id: Optional[str] = None, **kwargs: Any
) -> LogContext:
    """
    Create a logging context for API requests.
    
    Args:
        method: HTTP method
        path: Request path
        user_id: Optional user ID
        **kwargs: Additional context
        
    Returns:
        LogContext instance
    """
    logger = get_logger(__name__)
    context = {"http_method": method, "http_path": path}
    if user_id:
        context["user_id"] = user_id
    context.update(kwargs)
    return LogContext(logger, **context)


def log_database_operation(
    operation: str, table: str, record_id: Optional[str] = None, **kwargs: Any
) -> LogContext:
    """
    Create a logging context for database operations.
    
    Args:
        operation: Database operation (SELECT, INSERT, UPDATE, DELETE)
        table: Table name
        record_id: Optional record ID
        **kwargs: Additional context
        
    Returns:
        LogContext instance
    """
    logger = get_logger(__name__)
    context = {"db_operation": operation, "db_table": table}
    if record_id:
        context["record_id"] = record_id
    context.update(kwargs)
    return LogContext(logger, **context)


def log_external_api_call(
    service: str, endpoint: str, method: str = "GET", **kwargs: Any
) -> LogContext:
    """
    Create a logging context for external API calls.
    
    Args:
        service: External service name
        endpoint: API endpoint
        method: HTTP method
        **kwargs: Additional context
        
    Returns:
        LogContext instance
    """
    logger = get_logger(__name__)
    context = {
        "external_service": service,
        "external_endpoint": endpoint,
        "external_method": method,
    }
    context.update(kwargs)
    return LogContext(logger, **context)