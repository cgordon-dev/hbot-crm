"""Database Engine and Connection Configuration for ClinicLead CRM

This module provides database connection management with async support,
connection pooling, and environment-based configuration.
"""

import os
from typing import AsyncGenerator, Optional

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import QueuePool


def get_database_url() -> str:
    """Get the database URL from environment variables.
    
    Returns:
        Database connection string with async driver
        
    Raises:
        ValueError: If DATABASE_URL is not set or invalid
    """
    database_url = os.getenv("DATABASE_URL")
    
    if not database_url:
        # Fallback to individual components
        user = os.getenv("POSTGRES_USER", "cliniclead")
        password = os.getenv("POSTGRES_PASSWORD", "cliniclead123")
        host = os.getenv("POSTGRES_HOST", "localhost")
        port = os.getenv("POSTGRES_PORT", "5432")
        database = os.getenv("POSTGRES_DB", "cliniclead")
        
        database_url = f"postgresql://{user}:{password}@{host}:{port}/{database}"
    
    # Convert to async driver if needed
    if database_url.startswith("postgresql://"):
        database_url = database_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    elif not database_url.startswith("postgresql+asyncpg://"):
        raise ValueError(
            f"Invalid database URL format: {database_url}. "
            "Expected postgresql:// or postgresql+asyncpg://"
        )
    
    return database_url


def create_database_engine(
    database_url: Optional[str] = None,
    echo: Optional[bool] = None,
    pool_size: int = 10,
    max_overflow: int = 20,
    pool_timeout: int = 30,
    pool_recycle: int = 3600,
) -> AsyncEngine:
    """Create an async database engine with optimized connection pooling.
    
    Args:
        database_url: Database connection string (auto-detected if None)
        echo: Enable SQL statement logging (auto-detected if None)
        pool_size: Number of connections to maintain in the pool
        max_overflow: Maximum number of connections that can overflow the pool
        pool_timeout: Timeout in seconds for getting connection from pool
        pool_recycle: Recycle connections after this many seconds
        
    Returns:
        Configured async SQLAlchemy engine
    """
    if database_url is None:
        database_url = get_database_url()
    
    if echo is None:
        echo = os.getenv("ENVIRONMENT", "production").lower() in ("development", "dev")
    
    # Engine configuration optimized for async operations and bulk processing
    engine = create_async_engine(
        database_url,
        echo=echo,
        poolclass=QueuePool,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout,
        pool_recycle=pool_recycle,
        pool_pre_ping=True,  # Validate connections before use
        pool_reset_on_return="commit",  # Reset connections after use
        # Async-specific optimizations
        connect_args={
            "server_side_cursors": True,  # For large result sets
            "command_timeout": 60,  # Query timeout
            "statement_cache_size": 1000,  # Prepared statement cache
        },
    )
    
    return engine


# Global engine instance - initialized once per application
engine: AsyncEngine = create_database_engine()


async def health_check() -> bool:
    """Check database connectivity and health.
    
    Returns:
        True if database is accessible and healthy
    """
    try:
        async with engine.begin() as conn:
            await conn.execute("SELECT 1")
        return True
    except Exception:
        return False


async def get_connection_info() -> dict:
    """Get database connection information for monitoring.
    
    Returns:
        Dictionary with connection pool statistics and database info
    """
    pool = engine.pool
    
    return {
        "pool_size": pool.size(),
        "checked_in": pool.checkedin(),
        "checked_out": pool.checkedout(),
        "overflow": pool.overflow(),
        "total_connections": pool.size() + pool.overflow(),
        "database_url": get_database_url().split("@")[1],  # Hide credentials
    }