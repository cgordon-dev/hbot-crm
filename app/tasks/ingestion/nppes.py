"""
NPPES Data Ingestion Tasks

Celery tasks for NPPES (National Plan and Provider Enumeration System) data processing
using the new NPPES connector with incremental sync capabilities.
"""

import asyncio
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Optional

from celery import current_task

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.data_sources.nppes import NPPESConnector, NPPESConfig
from app.tasks.base import BaseETLTask, IncrementalETLTask, ETLProcessingError

logger = get_logger(__name__)


@celery_app.task(
    bind=True,
    base=IncrementalETLTask,
    name="app.tasks.ingestion.nppes_api_sync",
    max_retries=3,
    default_retry_delay=300,  # 5 minutes
)
def nppes_api_sync(self, state: Optional[str] = None, limit: Optional[int] = None, force: bool = False) -> Dict[str, Any]:
    """
    Sync NPPES provider data using API search.
    
    Args:
        state: State to search providers in
        limit: Maximum number of providers to fetch
        force: Force sync regardless of changes
        
    Returns:
        Sync operation results
    """
    async def _sync():
        settings = get_settings()
        
        # Configure NPPES connector
        config = NPPESConfig(
            timeout=120,
            max_retries=3,
            rate_limit=60,  # Requests per minute
            batch_size=500
        )
        
        async with NPPESConnector(config) as connector:
            # Validate connection
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to NPPES API")
            
            return await self.run_with_logging(
                "nppes_api_sync",
                "nppes",
                connector=connector,
                state=state,
                limit=limit,
                force=force
            )
    
    return asyncio.run(_sync())


@celery_app.task(
    bind=True,
    base=IncrementalETLTask,
    name="app.tasks.ingestion.nppes_hbot_search",
    max_retries=3,
    default_retry_delay=600,  # 10 minutes
)
def nppes_hbot_search(self, state: Optional[str] = None, limit: Optional[int] = None) -> Dict[str, Any]:
    """
    Search for HBOT-relevant providers in NPPES.
    
    Args:
        state: State to search in
        limit: Maximum results
        
    Returns:
        Search results and processing statistics
    """
    async def _search():
        config = NPPESConfig(
            timeout=180,
            max_retries=3,
            rate_limit=30,  # Slower rate for specialty searches
            batch_size=200
        )
        
        async with NPPESConnector(config) as connector:
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to NPPES API")
            
            return await self.run_with_logging(
                "nppes_hbot_search",
                "nppes_hbot",
                connector=connector,
                state=state,
                limit=limit
            )
    
    return asyncio.run(_search())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.nppes_csv_download",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def nppes_csv_download(self, date_string: Optional[str] = None, force: bool = False) -> Dict[str, Any]:
    """
    Download NPPES CSV data file.
    
    Args:
        date_string: Date string for file (YYYYMMDD)
        force: Force download even if file exists
        
    Returns:
        Download results
    """
    async def _download():
        config = NPPESConfig(
            download_dir=str(Path(get_settings().UPLOAD_DIR) / "nppes"),
            timeout=1800  # 30 minutes for large files
        )
        
        async with NPPESConnector(config) as connector:
            return await self.run_with_logging(
                "nppes_csv_download",
                "nppes_csv",
                connector=connector,
                date_string=date_string,
                force=force
            )
    
    return asyncio.run(_download())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.nppes_csv_process",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
    soft_time_limit=7200,     # 2 hours soft limit
    time_limit=10800,         # 3 hours hard limit
)
def nppes_csv_process(
    self, 
    file_path: str, 
    chunk_size: Optional[int] = None,
    filter_hbot: bool = True,
    force: bool = False
) -> Dict[str, Any]:
    """
    Process NPPES CSV file with chunked processing.
    
    Args:
        file_path: Path to CSV file
        chunk_size: Records per chunk
        filter_hbot: Filter for HBOT-relevant providers
        force: Force processing regardless of changes
        
    Returns:
        Processing statistics
    """
    async def _process():
        config = NPPESConfig(
            batch_size=chunk_size or 1000,
            verify_checksum=True
        )
        
        async with NPPESConnector(config) as connector:
            return await self.run_with_logging(
                "nppes_csv_process",
                "nppes_csv",
                connector=connector,
                file_path=file_path,
                filter_hbot=filter_hbot,
                force=force
            )
    
    return asyncio.run(_process())


@celery_app.task(
    bind=True,
    base=IncrementalETLTask,
    name="app.tasks.ingestion.nppes_incremental_sync",
    max_retries=2,
    default_retry_delay=3600,  # 1 hour
)
def nppes_incremental_sync(self, force: bool = False) -> Dict[str, Any]:
    """
    Perform incremental NPPES data synchronization.
    
    Args:
        force: Force full sync regardless of changes
        
    Returns:
        Sync operation results
    """
    async def _sync():
        config = NPPESConfig(
            timeout=300,
            max_retries=3,
            rate_limit=100,
            batch_size=1000
        )
        
        async with NPPESConnector(config) as connector:
            if not await connector.validate_connection():
                raise ETLConnectionError("Failed to connect to NPPES")
            
            return await self.run_with_logging(
                "nppes_incremental_sync",
                "nppes",
                connector=connector,
                force=force
            )
    
    return asyncio.run(_sync())


# Task implementation methods for the base classes
async def process_data(self, *args, **kwargs) -> Dict[str, Any]:
    """Process data using NPPES connector."""
    connector = kwargs.get('connector')
    if not connector:
        raise ETLProcessingError("NPPES connector not provided")
    
    task_name = self.name.split('.')[-1]
    
    if task_name == 'nppes_api_sync':
        return await _process_api_sync(connector, **kwargs)
    elif task_name == 'nppes_hbot_search':
        return await _process_hbot_search(connector, **kwargs)
    elif task_name == 'nppes_csv_download':
        return await _process_csv_download(connector, **kwargs)
    elif task_name == 'nppes_csv_process':
        return await _process_csv_file(connector, **kwargs)
    elif task_name == 'nppes_incremental_sync':
        return await _process_incremental_sync(connector, **kwargs)
    else:
        raise ETLProcessingError(f"Unknown task: {task_name}")


async def _process_api_sync(connector: NPPESConnector, **kwargs) -> Dict[str, Any]:
    """Process API sync operation."""
    state = kwargs.get('state')
    limit = kwargs.get('limit')
    force = kwargs.get('force', False)
    
    logger.info(f"Starting NPPES API sync for state: {state}, limit: {limit}")
    
    # Perform incremental sync
    return await connector.sync_incremental(
        source_name=connector.get_source_name(),
        force=force
    )


async def _process_hbot_search(connector: NPPESConnector, **kwargs) -> Dict[str, Any]:
    """Process HBOT provider search."""
    state = kwargs.get('state')
    limit = kwargs.get('limit')
    
    logger.info(f"Searching HBOT-relevant providers in state: {state}")
    
    # Search for HBOT providers
    providers = await connector.search_hbot_providers(state=state, limit=limit)
    
    # Process found providers
    stats = {
        "providers_found": len(providers),
        "providers_processed": 0,
        "providers_created": 0,
        "providers_updated": 0,
        "high_hbot_score": 0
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
                    
                    stats["providers_processed"] += 1
                    
            except Exception as e:
                logger.warning(f"Failed to process provider {provider.npi}: {str(e)}")
        
        await session.commit()
    
    return stats


async def _process_csv_download(connector: NPPESConnector, **kwargs) -> Dict[str, Any]:
    """Process CSV file download."""
    date_string = kwargs.get('date_string')
    force = kwargs.get('force', False)
    
    logger.info(f"Downloading NPPES CSV file for date: {date_string}")
    
    try:
        file_path = await connector.download_csv_file(date_string)
        return {
            "status": "success",
            "file_path": str(file_path),
            "file_size": file_path.stat().st_size,
            "downloaded": True
        }
    except Exception as e:
        logger.error(f"CSV download failed: {str(e)}")
        raise ETLProcessingError(f"CSV download failed: {str(e)}")


async def _process_csv_file(connector: NPPESConnector, **kwargs) -> Dict[str, Any]:
    """Process CSV file."""
    file_path = kwargs.get('file_path')
    filter_hbot = kwargs.get('filter_hbot', True)
    force = kwargs.get('force', False)
    
    if not file_path:
        raise ETLProcessingError("File path not provided")
    
    logger.info(f"Processing NPPES CSV file: {file_path}")
    
    return await connector.process_csv_file(
        file_path=file_path,
        filter_hbot=filter_hbot
    )


async def _process_incremental_sync(connector: NPPESConnector, **kwargs) -> Dict[str, Any]:
    """Process incremental synchronization."""
    force = kwargs.get('force', False)
    
    logger.info("Starting NPPES incremental synchronization")
    
    return await connector.sync_incremental(
        source_name=connector.get_source_name(),
        force=force
    )


# Patch the process_data method to task classes
BaseETLTask.process_data = process_data
IncrementalETLTask.process_data = process_data