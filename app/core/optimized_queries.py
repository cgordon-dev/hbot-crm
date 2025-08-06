"""Optimized Query Patterns for ClinicLead CRM

This module provides optimized SQLAlchemy query patterns, bulk operations,
N+1 query prevention, eager loading strategies, and database-specific optimizations.
"""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple, Type, TypeVar, Union

from sqlalchemy import and_, func, or_, select, update, delete, case
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload, selectinload, contains_eager, Query
from sqlalchemy.sql import Select

from app.core.cache import cached, CacheNamespace
from app.core.logging import get_logger
from app.db.base import Base
from app.models.clinic import Clinic
from app.models.lead import Lead
from app.models.review import YelpReview, GoogleRating

logger = get_logger(__name__)

# Type variable for generic model operations
ModelT = TypeVar("ModelT", bound=Base)


class OptimizedQueries:
    """Collection of optimized query patterns."""
    
    @staticmethod
    async def get_with_relations(
        session: AsyncSession,
        model: Type[ModelT],
        model_id: int,
        relations: List[str],
    ) -> Optional[ModelT]:
        """
        Get model instance with eagerly loaded relationships.
        
        Args:
            session: Database session
            model: Model class
            model_id: Primary key value
            relations: List of relationship names to load
        
        Returns:
            Model instance with loaded relationships
        """
        query = select(model).where(model.id == model_id)
        
        # Add eager loading for each relationship
        for relation in relations:
            query = query.options(selectinload(getattr(model, relation)))
        
        result = await session.execute(query)
        return result.scalar_one_or_none()
    
    @staticmethod
    async def bulk_insert_mappings(
        session: AsyncSession,
        model: Type[ModelT],
        mappings: List[Dict[str, Any]],
        batch_size: int = 1000,
        return_ids: bool = False,
    ) -> List[int]:
        """
        Perform optimized bulk insert with batching.
        
        Args:
            session: Database session
            model: Model class
            mappings: List of dictionaries with model data
            batch_size: Number of records per batch
            return_ids: Whether to return generated IDs
        
        Returns:
            List of generated IDs if return_ids=True
        """
        if not mappings:
            return []
        
        generated_ids = []
        
        for i in range(0, len(mappings), batch_size):
            batch = mappings[i:i + batch_size]
            
            if return_ids:
                # Use INSERT...RETURNING for PostgreSQL
                stmt = insert(model).values(batch).returning(model.id)
                result = await session.execute(stmt)
                ids = [row[0] for row in result]
                generated_ids.extend(ids)
            else:
                # Use bulk_insert_mappings for better performance
                await session.run_sync(
                    lambda sync_session: sync_session.bulk_insert_mappings(
                        model, batch
                    )
                )
        
        await session.flush()
        return generated_ids
    
    @staticmethod
    async def bulk_update_mappings(
        session: AsyncSession,
        model: Type[ModelT],
        mappings: List[Dict[str, Any]],
        batch_size: int = 1000,
    ) -> int:
        """
        Perform optimized bulk update.
        
        Args:
            session: Database session
            model: Model class
            mappings: List of dictionaries with id and update data
            batch_size: Number of records per batch
        
        Returns:
            Number of records updated
        """
        if not mappings:
            return 0
        
        total_updated = 0
        
        for i in range(0, len(mappings), batch_size):
            batch = mappings[i:i + batch_size]
            
            # Use bulk_update_mappings
            await session.run_sync(
                lambda sync_session: sync_session.bulk_update_mappings(
                    model, batch
                )
            )
            total_updated += len(batch)
        
        await session.flush()
        return total_updated
    
    @staticmethod
    async def upsert_many(
        session: AsyncSession,
        model: Type[ModelT],
        records: List[Dict[str, Any]],
        unique_fields: List[str],
        update_fields: Optional[List[str]] = None,
        batch_size: int = 1000,
    ) -> int:
        """
        Perform bulk upsert (INSERT ON CONFLICT UPDATE).
        
        Args:
            session: Database session
            model: Model class
            records: List of record dictionaries
            unique_fields: Fields that determine uniqueness
            update_fields: Fields to update on conflict
            batch_size: Number of records per batch
        
        Returns:
            Number of records processed
        """
        if not records:
            return 0
        
        total_processed = 0
        
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            
            stmt = insert(model).values(batch)
            
            # Build update dictionary
            if update_fields:
                update_dict = {
                    field: stmt.excluded[field]
                    for field in update_fields
                }
            else:
                # Update all fields except unique ones
                update_dict = {
                    col.name: stmt.excluded[col.name]
                    for col in model.__table__.columns
                    if col.name not in unique_fields and col.name != 'id'
                }
            
            # Add ON CONFLICT clause
            stmt = stmt.on_conflict_do_update(
                index_elements=unique_fields,
                set_=update_dict
            )
            
            await session.execute(stmt)
            total_processed += len(batch)
        
        await session.flush()
        return total_processed
    
    @staticmethod
    async def paginate_query(
        session: AsyncSession,
        query: Select,
        page: int = 1,
        per_page: int = 50,
        max_per_page: int = 1000,
    ) -> Dict[str, Any]:
        """
        Paginate query results efficiently.
        
        Args:
            session: Database session
            query: SQLAlchemy select query
            page: Page number (1-based)
            per_page: Items per page
            max_per_page: Maximum items allowed per page
        
        Returns:
            Paginated results with metadata
        """
        # Validate pagination parameters
        page = max(1, page)
        per_page = min(per_page, max_per_page)
        offset = (page - 1) * per_page
        
        # Get total count using a more efficient subquery
        count_query = select(func.count()).select_from(query.subquery())
        total_result = await session.execute(count_query)
        total = total_result.scalar() or 0
        
        # Get paginated results
        paginated_query = query.offset(offset).limit(per_page)
        result = await session.execute(paginated_query)
        items = result.scalars().all()
        
        # Calculate pagination metadata
        total_pages = (total + per_page - 1) // per_page if total > 0 else 0
        
        return {
            "items": items,
            "pagination": {
                "page": page,
                "per_page": per_page,
                "total": total,
                "total_pages": total_pages,
                "has_prev": page > 1,
                "has_next": page < total_pages,
                "prev_page": page - 1 if page > 1 else None,
                "next_page": page + 1 if page < total_pages else None,
            },
        }
    
    @staticmethod
    async def search_clinics_optimized(
        session: AsyncSession,
        search_term: Optional[str] = None,
        state: Optional[str] = None,
        city: Optional[str] = None,
        min_hbot_score: Optional[int] = None,
        taxonomy_codes: Optional[List[str]] = None,
        lat: Optional[float] = None,
        lng: Optional[float] = None,
        radius_miles: Optional[float] = None,
        page: int = 1,
        per_page: int = 50,
    ) -> Dict[str, Any]:
        """
        Optimized clinic search with multiple filters.
        
        Args:
            session: Database session
            search_term: Text search term
            state: State filter
            city: City filter
            min_hbot_score: Minimum HBOT score
            taxonomy_codes: List of taxonomy codes
            lat/lng: Coordinates for proximity search
            radius_miles: Search radius
            page: Page number
            per_page: Items per page
        
        Returns:
            Paginated search results
        """
        # Base query with eager loading
        query = select(Clinic).options(
            selectinload(Clinic.yelp_reviews),
            selectinload(Clinic.google_ratings),
        )
        
        # Apply filters
        conditions = []
        
        if search_term:
            # Use PostgreSQL full-text search
            conditions.append(
                func.to_tsvector('english', Clinic.name).match(
                    func.plainto_tsquery('english', search_term)
                )
            )
        
        if state:
            conditions.append(Clinic.state == state)
        
        if city:
            conditions.append(Clinic.city == city)
        
        if min_hbot_score is not None:
            conditions.append(Clinic.hbot_score >= min_hbot_score)
        
        if taxonomy_codes:
            # Use PostgreSQL array operators
            conditions.append(
                Clinic.taxonomy.overlap(taxonomy_codes)
            )
        
        # Apply conditions
        if conditions:
            query = query.where(and_(*conditions))
        
        # Proximity search using PostGIS
        if lat is not None and lng is not None and radius_miles:
            # Convert miles to meters
            radius_meters = radius_miles * 1609.34
            
            # Add distance calculation and filter
            query = query.add_columns(
                func.ST_Distance(
                    func.ST_MakePoint(Clinic.longitude, Clinic.latitude),
                    func.ST_MakePoint(lng, lat)
                ).label('distance')
            ).where(
                func.ST_DWithin(
                    func.ST_MakePoint(Clinic.longitude, Clinic.latitude),
                    func.ST_MakePoint(lng, lat),
                    radius_meters
                )
            ).order_by('distance')
        else:
            # Default ordering by HBOT score
            query = query.order_by(Clinic.hbot_score.desc())
        
        # Paginate results
        return await OptimizedQueries.paginate_query(
            session, query, page, per_page
        )
    
    @staticmethod
    @cached(namespace=CacheNamespace.CLINICS, ttl=300)
    async def get_clinic_with_reviews(
        session: AsyncSession,
        clinic_id: int,
    ) -> Optional[Dict[str, Any]]:
        """
        Get clinic with all reviews using optimized loading.
        
        Args:
            session: Database session
            clinic_id: Clinic ID
        
        Returns:
            Clinic data with reviews
        """
        # Use joined loading for better performance
        query = (
            select(Clinic)
            .where(Clinic.id == clinic_id)
            .options(
                selectinload(Clinic.yelp_reviews),
                selectinload(Clinic.google_ratings),
            )
        )
        
        result = await session.execute(query)
        clinic = result.scalar_one_or_none()
        
        if not clinic:
            return None
        
        # Transform to dictionary with aggregated data
        data = clinic.to_dict()
        
        # Add review statistics
        data["review_stats"] = {
            "yelp_count": len(clinic.yelp_reviews),
            "yelp_avg_rating": (
                sum(r.rating for r in clinic.yelp_reviews) / len(clinic.yelp_reviews)
                if clinic.yelp_reviews else 0
            ),
            "google_count": len(clinic.google_ratings),
            "google_avg_rating": (
                sum(r.rating for r in clinic.google_ratings) / len(clinic.google_ratings)
                if clinic.google_ratings else 0
            ),
        }
        
        return data
    
    @staticmethod
    async def find_duplicate_clinics(
        session: AsyncSession,
        threshold: float = 0.9,
        batch_size: int = 100,
    ) -> List[Tuple[int, int, float]]:
        """
        Find duplicate clinics using optimized similarity queries.
        
        Args:
            session: Database session
            threshold: Similarity threshold (0-1)
            batch_size: Processing batch size
        
        Returns:
            List of (clinic1_id, clinic2_id, similarity_score)
        """
        duplicates = []
        
        # Get total count
        count_result = await session.execute(
            select(func.count()).select_from(Clinic)
        )
        total = count_result.scalar() or 0
        
        # Process in batches to avoid memory issues
        for offset in range(0, total, batch_size):
            # Get batch of clinics
            batch_query = (
                select(Clinic)
                .offset(offset)
                .limit(batch_size)
            )
            batch_result = await session.execute(batch_query)
            batch_clinics = batch_result.scalars().all()
            
            # Find similar clinics using PostgreSQL similarity functions
            for clinic in batch_clinics:
                if not clinic.name:
                    continue
                
                # Use trigram similarity for name matching
                similar_query = (
                    select(
                        Clinic.id,
                        func.similarity(Clinic.name, clinic.name).label('sim')
                    )
                    .where(
                        and_(
                            Clinic.id != clinic.id,
                            Clinic.id > clinic.id,  # Avoid duplicate pairs
                            func.similarity(Clinic.name, clinic.name) > threshold
                        )
                    )
                    .order_by(func.similarity(Clinic.name, clinic.name).desc())
                    .limit(10)
                )
                
                similar_result = await session.execute(similar_query)
                
                for row in similar_result:
                    duplicates.append((clinic.id, row[0], row[1]))
        
        return duplicates
    
    @staticmethod
    async def batch_update_hbot_scores(
        session: AsyncSession,
        score_updates: List[Tuple[int, int]],
        batch_size: int = 1000,
    ) -> int:
        """
        Batch update HBOT scores efficiently.
        
        Args:
            session: Database session
            score_updates: List of (clinic_id, new_score) tuples
            batch_size: Update batch size
        
        Returns:
            Number of records updated
        """
        if not score_updates:
            return 0
        
        total_updated = 0
        
        for i in range(0, len(score_updates), batch_size):
            batch = score_updates[i:i + batch_size]
            
            # Build CASE statement for bulk update
            case_stmt = case(
                {clinic_id: score for clinic_id, score in batch},
                value=Clinic.id
            )
            
            # Execute bulk update
            stmt = (
                update(Clinic)
                .where(Clinic.id.in_([item[0] for item in batch]))
                .values(
                    hbot_score=case_stmt,
                    updated_at=datetime.utcnow()
                )
            )
            
            result = await session.execute(stmt)
            total_updated += result.rowcount
        
        await session.commit()
        return total_updated
    
    @staticmethod
    async def get_leads_with_actions(
        session: AsyncSession,
        status: Optional[str] = None,
        assigned_to: Optional[str] = None,
        date_from: Optional[datetime] = None,
        date_to: Optional[datetime] = None,
        include_actions: bool = True,
        page: int = 1,
        per_page: int = 50,
    ) -> Dict[str, Any]:
        """
        Get leads with optional action history using efficient loading.
        
        Args:
            session: Database session
            status: Lead status filter
            assigned_to: Assignee filter
            date_from/date_to: Date range filter
            include_actions: Whether to load action history
            page: Page number
            per_page: Items per page
        
        Returns:
            Paginated leads with actions
        """
        # Base query
        query = select(Lead)
        
        # Add eager loading if requested
        if include_actions:
            query = query.options(
                selectinload(Lead.actions),
                selectinload(Lead.clinic),
            )
        
        # Apply filters
        conditions = []
        
        if status:
            conditions.append(Lead.status == status)
        
        if assigned_to:
            conditions.append(Lead.assigned_to == assigned_to)
        
        if date_from:
            conditions.append(Lead.created_at >= date_from)
        
        if date_to:
            conditions.append(Lead.created_at <= date_to)
        
        if conditions:
            query = query.where(and_(*conditions))
        
        # Order by creation date (newest first)
        query = query.order_by(Lead.created_at.desc())
        
        # Paginate
        return await OptimizedQueries.paginate_query(
            session, query, page, per_page
        )
    
    @staticmethod
    async def delete_old_data(
        session: AsyncSession,
        model: Type[ModelT],
        date_field: str,
        days_old: int,
        batch_size: int = 1000,
        dry_run: bool = False,
    ) -> Dict[str, Any]:
        """
        Delete old data in batches to avoid locking.
        
        Args:
            session: Database session
            model: Model class
            date_field: Date field name to check
            days_old: Delete records older than this many days
            batch_size: Deletion batch size
            dry_run: If True, only count without deleting
        
        Returns:
            Deletion statistics
        """
        cutoff_date = datetime.utcnow() - timedelta(days=days_old)
        date_column = getattr(model, date_field)
        
        # Count records to delete
        count_query = select(func.count()).where(date_column < cutoff_date)
        total_result = await session.execute(count_query)
        total_to_delete = total_result.scalar() or 0
        
        if dry_run:
            return {
                "dry_run": True,
                "would_delete": total_to_delete,
                "cutoff_date": cutoff_date,
            }
        
        deleted = 0
        
        # Delete in batches
        while deleted < total_to_delete:
            # Get IDs to delete
            id_query = (
                select(model.id)
                .where(date_column < cutoff_date)
                .limit(batch_size)
            )
            id_result = await session.execute(id_query)
            ids_to_delete = [row[0] for row in id_result]
            
            if not ids_to_delete:
                break
            
            # Delete batch
            delete_stmt = delete(model).where(model.id.in_(ids_to_delete))
            result = await session.execute(delete_stmt)
            deleted += result.rowcount
            
            await session.commit()
            
            # Brief pause to avoid overloading
            await asyncio.sleep(0.1)
        
        return {
            "deleted": deleted,
            "cutoff_date": cutoff_date,
            "batch_size": batch_size,
        }


# Query optimization utilities
class QueryOptimizer:
    """Utilities for query optimization."""
    
    @staticmethod
    def add_index_hints(query: Select, hints: Dict[str, str]) -> Select:
        """
        Add index hints to query (PostgreSQL specific).
        
        Args:
            query: SQLAlchemy query
            hints: Dictionary of table_name: index_name
        
        Returns:
            Query with index hints
        """
        # PostgreSQL doesn't support index hints directly
        # This is a placeholder for database-specific optimizations
        return query
    
    @staticmethod
    def optimize_for_count(query: Select) -> Select:
        """
        Optimize query for counting.
        
        Args:
            query: Original query
        
        Returns:
            Optimized count query
        """
        # Remove unnecessary joins and columns for counting
        count_query = select(func.count()).select_from(query.subquery())
        return count_query
    
    @staticmethod
    def add_query_timeout(query: Select, timeout_ms: int = 30000) -> Select:
        """
        Add query timeout (PostgreSQL specific).
        
        Args:
            query: SQLAlchemy query
            timeout_ms: Timeout in milliseconds
        
        Returns:
            Query with timeout
        """
        # This would be set at session level in PostgreSQL
        # Example: SET statement_timeout = '30s';
        return query


# Global query optimizer instance
optimized_queries = OptimizedQueries()
query_optimizer = QueryOptimizer()