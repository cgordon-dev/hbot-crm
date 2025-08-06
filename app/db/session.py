"""Async Database Session Management for ClinicLead CRM

This module provides async session management with proper transaction handling,
dependency injection support, and bulk operation utilities.
"""

from contextlib import asynccontextmanager
from typing import AsyncGenerator, List, Optional, Type, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload
from sqlalchemy.sql import Select

from sqlalchemy.ext.asyncio import create_async_engine, AsyncEngine

from app.core.config import get_settings
from app.db.base import Base

# Create async engine with optimized configuration
settings = get_settings()
engine: AsyncEngine = create_async_engine(
    str(settings.DATABASE_URL),
    echo=settings.DEBUG,
    pool_pre_ping=True,
    pool_recycle=3600,
    pool_size=20,
    max_overflow=30,
)

# Create async session maker with optimized configuration
async_session_maker = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,  # Keep objects accessible after commit
    autoflush=True,  # Auto-flush changes before queries
    autocommit=False,  # Explicit transaction control
)

# Type variable for model operations
ModelType = TypeVar("ModelType", bound=Base)


async def get_async_session() -> AsyncGenerator[AsyncSession, None]:
    """Dependency injection function for FastAPI to get database sessions.
    
    Yields:
        AsyncSession instance with proper transaction handling
        
    Example:
        @app.get("/clinics/")
        async def get_clinics(session: AsyncSession = Depends(get_async_session)):
            # Use session here
            pass
    """
    async with async_session_maker() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


@asynccontextmanager
async def get_transaction_session() -> AsyncGenerator[AsyncSession, None]:
    """Context manager for database sessions with automatic transaction handling.
    
    Automatically commits on success or rolls back on exceptions.
    
    Example:
        async with get_transaction_session() as session:
            clinic = Clinic(name="Test Clinic")
            session.add(clinic)
            # Automatically committed on exit
    """
    async with async_session_maker() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


class AsyncSessionManager:
    """Advanced session management for complex operations."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
    
    async def bulk_insert(
        self,
        model_class: Type[ModelType],
        data: List[dict],
        batch_size: int = 1000,
        return_defaults: bool = False,
    ) -> List[ModelType]:
        """Perform optimized bulk insert operations.
        
        Args:
            model_class: SQLAlchemy model class
            data: List of dictionaries with model data
            batch_size: Number of records to insert per batch
            return_defaults: Whether to return generated defaults (slower)
            
        Returns:
            List of created model instances (if return_defaults=True)
        """
        if not data:
            return []
        
        instances = []
        
        # Process in batches to avoid memory issues
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            
            if return_defaults:
                # Create instances and add them
                batch_instances = [model_class(**item) for item in batch]
                self.session.add_all(batch_instances)
                await self.session.flush()  # Get generated IDs
                instances.extend(batch_instances)
            else:
                # Use bulk_insert_mappings for better performance
                await self.session.run_sync(
                    lambda sync_session: sync_session.bulk_insert_mappings(
                        model_class, batch
                    )
                )
        
        return instances
    
    async def bulk_update(
        self,
        model_class: Type[ModelType],
        data: List[dict],
        batch_size: int = 1000,
    ) -> int:
        """Perform optimized bulk update operations.
        
        Args:
            model_class: SQLAlchemy model class
            data: List of dictionaries with model data (must include ID)
            batch_size: Number of records to update per batch
            
        Returns:
            Number of records updated
        """
        if not data:
            return 0
        
        total_updated = 0
        
        # Process in batches
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            
            # Use bulk_update_mappings for better performance
            await self.session.run_sync(
                lambda sync_session: sync_session.bulk_update_mappings(
                    model_class, batch
                )
            )
            total_updated += len(batch)
        
        return total_updated
    
    async def upsert(
        self,
        model_class: Type[ModelType],
        data: dict,
        conflict_columns: List[str],
        update_columns: Optional[List[str]] = None,
    ) -> ModelType:
        """Perform upsert operation (INSERT ... ON CONFLICT ... UPDATE).
        
        Args:
            model_class: SQLAlchemy model class
            data: Dictionary with model data
            conflict_columns: Columns to check for conflicts
            update_columns: Columns to update on conflict (all if None)
            
        Returns:
            Model instance (created or updated)
        """
        from sqlalchemy.dialects.postgresql import insert
        
        if update_columns is None:
            update_columns = [col for col in data.keys() if col not in conflict_columns]
        
        stmt = insert(model_class).values(**data)
        
        # Build UPDATE clause for conflict resolution
        update_dict = {col: stmt.excluded[col] for col in update_columns}
        stmt = stmt.on_conflict_do_update(
            index_elements=conflict_columns,
            set_=update_dict
        )
        
        result = await self.session.execute(stmt.returning(model_class))
        return result.scalar_one()
    
    async def get_with_relations(
        self,
        model_class: Type[ModelType],
        model_id: int,
        *relations: str,
    ) -> Optional[ModelType]:
        """Get model instance with eagerly loaded relationships.
        
        Args:
            model_class: SQLAlchemy model class
            model_id: Primary key value
            relations: Relationship names to eagerly load
            
        Returns:
            Model instance with loaded relationships or None
        """
        from sqlalchemy import select
        
        query = select(model_class).where(model_class.id == model_id)
        
        # Add eager loading for relationships
        for relation in relations:
            query = query.options(selectinload(getattr(model_class, relation)))
        
        result = await self.session.execute(query)
        return result.scalar_one_or_none()
    
    async def paginate(
        self,
        query: Select,
        page: int = 1,
        per_page: int = 50,
        max_per_page: int = 1000,
    ) -> dict:
        """Paginate query results with count information.
        
        Args:
            query: SQLAlchemy select statement
            page: Page number (1-based)
            per_page: Items per page
            max_per_page: Maximum items per page allowed
            
        Returns:
            Dictionary with items, pagination info, and counts
        """
        from sqlalchemy import func, select
        
        # Validate pagination parameters
        per_page = min(per_page, max_per_page)
        offset = (page - 1) * per_page
        
        # Get total count
        count_query = select(func.count()).select_from(query.subquery())
        total_result = await self.session.execute(count_query)
        total = total_result.scalar()
        
        # Get paginated results
        paginated_query = query.offset(offset).limit(per_page)
        result = await self.session.execute(paginated_query)
        items = result.scalars().all()
        
        # Calculate pagination info
        total_pages = (total + per_page - 1) // per_page
        has_prev = page > 1
        has_next = page < total_pages
        
        return {
            "items": items,
            "total": total,
            "page": page,
            "per_page": per_page,
            "total_pages": total_pages,
            "has_prev": has_prev,
            "has_next": has_next,
        }


class DatabaseManager:
    """Database lifecycle management for application startup/shutdown."""
    
    def __init__(self) -> None:
        self._engine = engine
        self._initialized = False
    
    async def initialize(self) -> None:
        """Initialize database connections and create tables if needed."""
        if self._initialized:
            return
        
        # Create tables if they don't exist (development mode)
        if get_settings().DEBUG:
            async with self._engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
        
        self._initialized = True
    
    async def close(self) -> None:
        """Close database connections."""
        if self._engine:
            await self._engine.dispose()
        self._initialized = False
    
    async def health_check(self) -> bool:
        """Check database connectivity."""
        try:
            async with async_session_maker() as session:
                await session.execute("SELECT 1")
                return True
        except Exception:
            return False


# Global database manager instance
database_manager = DatabaseManager()