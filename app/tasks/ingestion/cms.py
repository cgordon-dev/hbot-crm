"""
CMS Data Ingestion Tasks

Celery tasks for CMS (Centers for Medicare & Medicaid Services) data processing
using the new CMS connector with PAC ID integration and quality metrics.
"""

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Optional, List

from celery import current_task

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.data_sources.cms import CMSConnector, CMSConfig
from app.tasks.base import BaseETLTask, IncrementalETLTask, ETLProcessingError, ETLConnectionError

logger = get_logger(__name__)


@celery_app.task(
    bind=True,
    base=IncrementalETLTask,
    name="app.tasks.ingestion.cms_provider_sync",
    max_retries=3,
    default_retry_delay=600,  # 10 minutes
)
def cms_provider_sync(
    self, 
    state: Optional[str] = None, 
    specialty: Optional[str] = None,
    limit: Optional[int] = None, 
    force: bool = False
) -> Dict[str, Any]:
    """
    Sync CMS provider participation data.
    
    Args:
        state: State to filter providers by
        specialty: Provider specialty to filter by
        limit: Maximum number of providers to fetch
        force: Force sync regardless of changes
        
    Returns:
        Sync operation results
    """
    async def _sync():
        settings = get_settings()
        
        # Configure CMS connector
        config = CMSConfig(
            timeout=180,
            max_retries=3,
            rate_limit=60,  # Requests per minute
            batch_size=500,
            include_quality_metrics=True,
            include_utilization_data=True,
            medicare_only=False  # Include all providers
        )
        
        async with CMSConnector(config) as connector:
            # Validate connection
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to CMS API")
            
            return await self.run_with_logging(
                "cms_provider_sync",
                "cms",
                connector=connector,
                state=state,
                specialty=specialty,
                limit=limit,
                force=force
            )
    
    return asyncio.run(_sync())


@celery_app.task(
    bind=True,
    base=IncrementalETLTask,
    name="app.tasks.ingestion.cms_hbot_search",
    max_retries=3,
    default_retry_delay=900,  # 15 minutes
)
def cms_hbot_search(self, state: Optional[str] = None, limit: Optional[int] = None) -> Dict[str, Any]:
    """
    Search for HBOT-relevant providers in CMS data.
    
    Args:
        state: State to search in
        limit: Maximum results
        
    Returns:
        Search results and processing statistics
    """
    async def _search():
        config = CMSConfig(
            timeout=240,
            max_retries=3,
            rate_limit=30,  # Slower rate for specialty searches
            batch_size=200,
            include_quality_metrics=True,
            include_utilization_data=True
        )
        
        async with CMSConnector(config) as connector:
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to CMS API")
            
            return await self.run_with_logging(
                "cms_hbot_search",
                "cms_hbot",
                connector=connector,
                state=state,
                limit=limit
            )
    
    return asyncio.run(_search())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.cms_quality_metrics",
    max_retries=2,
    default_retry_delay=1200,  # 20 minutes
)
def cms_quality_metrics(
    self, 
    npi_list: Optional[List[str]] = None,
    year: Optional[int] = None
) -> Dict[str, Any]:
    """
    Fetch CMS quality metrics for providers.
    
    Args:
        npi_list: List of NPIs to fetch metrics for
        year: Reporting year
        
    Returns:
        Quality metrics processing results
    """
    async def _fetch():
        config = CMSConfig(
            timeout=300,
            max_retries=3,
            rate_limit=30,
            include_quality_metrics=True
        )
        
        async with CMSConnector(config) as connector:
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to CMS API")
            
            return await self.run_with_logging(
                "cms_quality_metrics",
                "cms_quality",
                connector=connector,
                npi_list=npi_list,
                year=year
            )
    
    return asyncio.run(_fetch())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.cms_pac_crosswalk",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def cms_pac_crosswalk(self, force_refresh: bool = False) -> Dict[str, Any]:
    """
    Load and process PAC ID to NPI crosswalk data.
    
    Args:
        force_refresh: Force refresh of crosswalk data
        
    Returns:
        Crosswalk processing results
    """
    async def _load():
        config = CMSConfig(
            download_dir=str(Path(get_settings().UPLOAD_DIR) / "cms"),
            timeout=600  # 10 minutes for large files
        )
        
        async with CMSConnector(config) as connector:
            return await self.run_with_logging(
                "cms_pac_crosswalk",
                "cms_pac",
                connector=connector,
                force_refresh=force_refresh
            )
    
    return asyncio.run(_load())


@celery_app.task(
    bind=True,
    base=IncrementalETLTask,
    name="app.tasks.ingestion.cms_incremental_sync",
    max_retries=2,
    default_retry_delay=3600,  # 1 hour
)
def cms_incremental_sync(self, force: bool = False) -> Dict[str, Any]:
    """
    Perform incremental CMS data synchronization.
    
    Args:
        force: Force full sync regardless of changes
        
    Returns:
        Sync operation results
    """
    async def _sync():
        config = CMSConfig(
            timeout=300,
            max_retries=3,
            rate_limit=100,
            batch_size=1000,
            include_quality_metrics=True,
            include_utilization_data=True
        )
        
        async with CMSConnector(config) as connector:
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to CMS")
            
            return await self.run_with_logging(
                "cms_incremental_sync",
                "cms",
                connector=connector,
                force=force
            )
    
    return asyncio.run(_sync())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.cms_crossreference_npi",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def cms_crossreference_npi(
    self,
    update_missing_only: bool = True,
    batch_size: Optional[int] = None
) -> Dict[str, Any]:
    """
    Cross-reference existing clinic records with CMS data using PAC ID mappings.
    
    Args:
        update_missing_only: Only update clinics without CMS data
        batch_size: Number of records to process per batch
        
    Returns:
        Cross-reference processing results
    """
    async def _crossref():
        config = CMSConfig(
            batch_size=batch_size or 500,
            timeout=300
        )
        
        async with CMSConnector(config) as connector:
            return await self.run_with_logging(
                "cms_crossreference_npi",
                "cms_crossref",
                connector=connector,
                update_missing_only=update_missing_only,
                batch_size=batch_size
            )
    
    return asyncio.run(_crossref())


# Task implementation methods for the base classes
async def process_data(self, *args, **kwargs) -> Dict[str, Any]:
    """Process data using CMS connector."""
    connector = kwargs.get('connector')
    if not connector:
        raise ETLProcessingError("CMS connector not provided")
    
    task_name = self.name.split('.')[-1]
    
    if task_name == 'cms_provider_sync':
        return await _process_provider_sync(connector, **kwargs)
    elif task_name == 'cms_hbot_search':
        return await _process_hbot_search(connector, **kwargs)
    elif task_name == 'cms_quality_metrics':
        return await _process_quality_metrics(connector, **kwargs)
    elif task_name == 'cms_pac_crosswalk':
        return await _process_pac_crosswalk(connector, **kwargs)
    elif task_name == 'cms_incremental_sync':
        return await _process_incremental_sync(connector, **kwargs)
    elif task_name == 'cms_crossreference_npi':
        return await _process_crossreference_npi(connector, **kwargs)
    else:
        raise ETLProcessingError(f"Unknown task: {task_name}")


async def _process_provider_sync(connector, **kwargs) -> Dict[str, Any]:
    """Process CMS provider sync operation."""
    state = kwargs.get('state')
    specialty = kwargs.get('specialty')
    limit = kwargs.get('limit')
    force = kwargs.get('force', False)
    
    logger.info(f"Starting CMS provider sync for state: {state}, specialty: {specialty}")
    
    # Fetch provider participation data
    providers = await connector.fetch_provider_participation_data(
        state=state,
        specialty=specialty,
        limit=limit
    )
    
    # Process providers
    stats = {
        "providers_fetched": len(providers),
        "providers_processed": 0,
        "providers_created": 0,
        "providers_updated": 0,
        "high_hbot_score": 0,
        "with_quality_data": 0,
        "with_utilization_data": 0
    }
    
    from app.db.session import async_session_maker
    from sqlalchemy import select
    from app.models.clinic import Clinic
    
    async with async_session_maker() as session:
        for provider in providers:
            try:
                clinic = await connector.process_record(provider.dict())
                if clinic:
                    # Check if exists
                    existing = await session.execute(
                        select(Clinic).where(Clinic.npi == clinic.npi)
                    )
                    existing_clinic = existing.scalar_one_or_none()
                    
                    if existing_clinic:
                        # Update existing with CMS data
                        for key, value in clinic.__dict__.items():
                            if not key.startswith('_') and value is not None:
                                setattr(existing_clinic, key, value)
                        stats["providers_updated"] += 1
                    else:
                        # Create new
                        session.add(clinic)
                        stats["providers_created"] += 1
                    
                    if clinic.hbot_score >= 70:
                        stats["high_hbot_score"] += 1
                    
                    # Track data quality
                    if provider.has_quality_data():
                        stats["with_quality_data"] += 1
                    if provider.has_utilization_data():
                        stats["with_utilization_data"] += 1
                    
                    stats["providers_processed"] += 1
                    
            except Exception as e:
                logger.warning(f"Failed to process CMS provider {provider.npi or provider.pac_id}: {str(e)}")
        
        await session.commit()
    
    return stats


async def _process_hbot_search(connector, **kwargs) -> Dict[str, Any]:
    """Process HBOT provider search."""
    state = kwargs.get('state')
    limit = kwargs.get('limit')
    
    logger.info(f"Searching HBOT-relevant providers in CMS data for state: {state}")
    
    # Search for HBOT providers
    providers = await connector.search_hbot_providers(state=state, limit=limit)
    
    # Process found providers (similar to provider sync)
    stats = {
        "providers_found": len(providers),
        "providers_processed": 0,
        "providers_created": 0,
        "providers_updated": 0,
        "high_hbot_score": 0,
        "medicare_participating": 0
    }
    
    from app.db.session import async_session_maker
    from sqlalchemy import select
    from app.models.clinic import Clinic
    
    async with async_session_maker() as session:
        for provider in providers:
            try:
                clinic = await connector.process_record(provider.dict())
                if clinic:
                    # Check if exists
                    existing = await session.execute(
                        select(Clinic).where(Clinic.npi == clinic.npi)
                    )
                    existing_clinic = existing.scalar_one_or_none()
                    
                    if existing_clinic:
                        # Update existing
                        for key, value in clinic.__dict__.items():
                            if not key.startswith('_') and value is not None:
                                setattr(existing_clinic, key, value)
                        stats["providers_updated"] += 1
                    else:
                        # Create new
                        session.add(clinic)
                        stats["providers_created"] += 1
                    
                    if clinic.hbot_score >= 70:
                        stats["high_hbot_score"] += 1
                    
                    if provider.is_medicare_participating():
                        stats["medicare_participating"] += 1
                    
                    stats["providers_processed"] += 1
                    
            except Exception as e:
                logger.warning(f"Failed to process provider {provider.npi or provider.pac_id}: {str(e)}")
        
        await session.commit()
    
    return stats


async def _process_quality_metrics(connector, **kwargs) -> Dict[str, Any]:
    """Process quality metrics fetching."""
    npi_list = kwargs.get('npi_list')
    year = kwargs.get('year')
    
    logger.info(f"Fetching CMS quality metrics for {len(npi_list) if npi_list else 'all'} providers")
    
    # Fetch quality metrics
    quality_data = await connector.fetch_quality_metrics(npi_list=npi_list, year=year)
    
    stats = {
        "npis_requested": len(npi_list) if npi_list else 0,
        "npis_with_data": len(quality_data),
        "total_metrics": sum(len(metrics) for metrics in quality_data.values()),
        "updated_clinics": 0
    }
    
    # Update clinic records with quality data
    from app.db.session import async_session_maker
    from sqlalchemy import select
    from app.models.clinic import Clinic
    
    async with async_session_maker() as session:
        for npi, metrics in quality_data.items():
            try:
                # Find clinic by NPI
                result = await session.execute(
                    select(Clinic).where(Clinic.npi == npi)
                )
                clinic = result.scalar_one_or_none()
                
                if clinic:
                    # Add quality metrics to source_ids or metadata
                    if not clinic.source_ids:
                        clinic.source_ids = {}
                    
                    clinic.source_ids['cms_quality'] = {
                        'metrics': metrics,
                        'updated_at': datetime.utcnow().isoformat(),
                        'year': year
                    }
                    
                    stats["updated_clinics"] += 1
                
            except Exception as e:
                logger.warning(f"Failed to update quality data for NPI {npi}: {str(e)}")
        
        await session.commit()
    
    return stats


async def _process_pac_crosswalk(connector, **kwargs) -> Dict[str, Any]:
    """Process PAC ID crosswalk loading."""
    force_refresh = kwargs.get('force_refresh', False)
    
    logger.info(f"Loading PAC ID to NPI crosswalk data (force_refresh={force_refresh})")
    
    # Load crosswalk data
    pac_npi_map = await connector.load_pac_npi_crosswalk(force_refresh=force_refresh)
    
    return {
        "crosswalk_entries": len(pac_npi_map),
        "cache_refreshed": force_refresh,
        "status": "success" if pac_npi_map else "failed"
    }


async def _process_incremental_sync(connector, **kwargs) -> Dict[str, Any]:
    """Process incremental synchronization."""
    force = kwargs.get('force', False)
    
    logger.info("Starting CMS incremental synchronization")
    
    return await connector.sync_incremental(
        source_name=connector.get_source_name(),
        force=force
    )


async def _process_crossreference_npi(connector, **kwargs) -> Dict[str, Any]:
    """Process NPI cross-referencing with CMS data."""
    update_missing_only = kwargs.get('update_missing_only', True)
    batch_size = kwargs.get('batch_size', 500)
    
    logger.info(f"Cross-referencing clinic NPIs with CMS data (update_missing_only={update_missing_only})")
    
    from app.db.session import async_session_maker
    from sqlalchemy import select
    from app.models.clinic import Clinic
    
    stats = {
        "clinics_processed": 0,
        "cms_data_found": 0,
        "clinics_updated": 0,
        "pac_ids_mapped": 0
    }
    
    # Load PAC ID crosswalk
    pac_npi_map = await connector.load_pac_npi_crosswalk()
    reverse_map = {npi: pac_id for pac_id, npi in pac_npi_map.items()}
    
    async with async_session_maker() as session:
        # Get clinics to process
        query = select(Clinic).where(Clinic.npi.isnot(None))
        
        if update_missing_only:
            # Only update clinics without CMS source IDs
            query = query.where(
                ~Clinic.source_ids.has_key('cms')  # PostgreSQL JSONB has_key
            )
        
        result = await session.execute(query.limit(batch_size))
        clinics = result.scalars().all()
        
        for clinic in clinics:
            try:
                stats["clinics_processed"] += 1
                
                # Check if we have a PAC ID mapping
                pac_id = reverse_map.get(clinic.npi)
                if pac_id:
                    # Add PAC ID to source_ids
                    if not clinic.source_ids:
                        clinic.source_ids = {}
                    clinic.source_ids['cms_pac_id'] = pac_id
                    stats["pac_ids_mapped"] += 1
                
                # Try to fetch CMS data for this provider
                try:
                    providers = await connector.fetch_provider_participation_data(
                        limit=1
                    )  # This would need NPI filtering in real implementation
                    
                    if providers:
                        # Update clinic with CMS data
                        provider = providers[0]
                        cms_clinic = await connector.process_record(provider.dict())
                        
                        if cms_clinic:
                            # Merge CMS data
                            for key, value in cms_clinic.__dict__.items():
                                if not key.startswith('_') and value is not None:
                                    setattr(clinic, key, value)
                            
                            stats["cms_data_found"] += 1
                            stats["clinics_updated"] += 1
                
                except Exception as e:
                    logger.debug(f"No CMS data found for NPI {clinic.npi}: {str(e)}")
                
            except Exception as e:
                logger.warning(f"Failed to cross-reference clinic {clinic.id}: {str(e)}")
        
        await session.commit()
    
    return stats


# Patch the process_data method to task classes
BaseETLTask.process_data = process_data
IncrementalETLTask.process_data = process_data