"""SQLAlchemy Base Configuration for ClinicLead CRM

This module provides the base SQLAlchemy configuration with async support,
proper type annotations, and database constraints.
"""

from datetime import datetime
from typing import Any, Dict, Optional

from sqlalchemy import DateTime, func
from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(AsyncAttrs, DeclarativeBase):
    """Base class for all SQLAlchemy models with async support.
    
    Provides common attributes and functionality for all database models:
    - Async attribute loading
    - Type annotations with Mapped[T]
    - Automatic created_at/updated_at timestamps
    - JSON serialization helpers
    """
    
    # Common audit fields - available to all models
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
        comment="Record creation timestamp"
    )
    
    def to_dict(self, exclude: Optional[set] = None) -> Dict[str, Any]:
        """Convert model instance to dictionary representation.
        
        Args:
            exclude: Set of column names to exclude from the dictionary
            
        Returns:
            Dictionary representation of the model instance
        """
        exclude = exclude or set()
        result = {}
        
        for column in self.__table__.columns:
            if column.name not in exclude:
                value = getattr(self, column.name)
                # Handle datetime serialization
                if isinstance(value, datetime):
                    value = value.isoformat()
                result[column.name] = value
                
        return result
    
    def update_from_dict(self, data: Dict[str, Any]) -> None:
        """Update model instance from dictionary data.
        
        Args:
            data: Dictionary containing field names and values to update
        """
        for key, value in data.items():
            if hasattr(self, key):
                setattr(self, key, value)
    
    @classmethod
    def get_table_name(cls) -> str:
        """Get the table name for this model."""
        return cls.__tablename__
    
    def __repr__(self) -> str:
        """String representation of the model instance."""
        class_name = self.__class__.__name__
        
        # Try to get a meaningful identifier
        if hasattr(self, 'id'):
            return f"<{class_name}(id={self.id})>"
        elif hasattr(self, 'name'):
            return f"<{class_name}(name={self.name})>"
        else:
            return f"<{class_name}>"