"""Alembic Environment Configuration for ClinicLead CRM

This module configures Alembic for async SQLAlchemy operations with proper
model discovery and migration generation.
"""

import asyncio
import os
from logging.config import fileConfig
from typing import Any, Dict

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

# Import the SQLAlchemy base and all models for autogenerate
from app.db.base import Base
from app.models import *  # Import all models for discovery

# Alembic Config object
config = context.config

# Interpret the config file for Python logging
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# Set the MetaData object for autogenerate support
target_metadata = Base.metadata


def get_database_url() -> str:
    """Get the database URL from environment variables.
    
    Returns:
        Database connection string with async driver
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
    
    # Convert to async driver for migrations
    if database_url.startswith("postgresql://"):
        database_url = database_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    elif not database_url.startswith("postgresql+asyncpg://"):
        raise ValueError(
            f"Invalid database URL format: {database_url}. "
            "Expected postgresql:// or postgresql+asyncpg://"
        )
    
    return database_url


def run_migrations_offline() -> None:
    """Run migrations in 'offline' mode.

    This configures the context with just a URL and not an Engine,
    though an Engine is acceptable here as well. By skipping the Engine
    creation we don't even need a DBAPI to be available.

    Calls to context.execute() here emit the given string to the
    script output.
    """
    url = get_database_url()
    
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        # Additional configuration for ClinicLead CRM
        compare_type=True,  # Compare column types
        compare_server_default=True,  # Compare server defaults
        include_schemas=True,  # Include schema changes
        render_as_batch=False,  # PostgreSQL doesn't need batch mode
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection: Connection) -> None:
    """Run migrations with the given connection.
    
    Args:
        connection: SQLAlchemy connection object
    """
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        # Additional configuration for ClinicLead CRM
        compare_type=True,  # Compare column types
        compare_server_default=True,  # Compare server defaults
        include_schemas=True,  # Include schema changes
        render_as_batch=False,  # PostgreSQL doesn't need batch mode
        # Exclude certain tables if needed
        include_object=include_object,
        # Process revision directives for custom behavior
        process_revision_directives=process_revision_directives,
    )

    with context.begin_transaction():
        context.run_migrations()


def include_object(object_name: str, name: str, type_: str, reflected: bool, compare_to: Any) -> bool:
    """Determine whether to include an object in the migration.
    
    Args:
        object_name: Name of the object
        name: Object name
        type_: Object type (table, column, index, etc.)
        reflected: Whether object was reflected from database
        compare_to: Object being compared to
        
    Returns:
        True if object should be included in migration
    """
    # Skip certain system tables or views if needed
    if type_ == "table" and name in ("alembic_version",):
        return False
    
    # Include all other objects
    return True


def process_revision_directives(context: Any, revision: Any, directives: list) -> None:
    """Process revision directives for custom migration behavior.
    
    Args:
        context: Migration context
        revision: Revision being processed
        directives: List of migration directives
    """
    # Add custom processing if needed
    # For example, you could modify migration scripts here
    pass


async def run_async_migrations() -> None:
    """Run migrations in async mode using async engine."""
    database_url = get_database_url()
    
    # Create async engine for migrations
    connectable = create_async_engine(
        database_url,
        poolclass=pool.NullPool,  # Don't use connection pooling for migrations
        echo=os.getenv("ALEMBIC_ECHO", "false").lower() == "true",
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_online() -> None:
    """Run migrations in 'online' mode with async support.

    In this scenario we need to create an Engine and associate a connection
    with the context. We use async SQLAlchemy for this.
    """
    # Run the async migration function
    asyncio.run(run_async_migrations())


# Determine which mode to run migrations in
if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()