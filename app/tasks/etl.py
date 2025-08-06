"""
ETL Task Implementation

Background tasks for data extraction, transformation, and loading operations
including NPPES data processing and external API data synchronization.
"""

import asyncio
import logging
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd
from celery import Task
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.db.session import async_session_maker
from app.tasks.celery_app import celery_app
from app.services.etl_service import ETLService


logger = logging.getLogger(__name__)


class DatabaseTask(Task):
    """Base task class with database session management."""
    
    def __init__(self) -> None:
        self._session: Optional[AsyncSession] = None
    
    @property
    def session(self) -> AsyncSession:
        """Get or create database session."""
        if self._session is None:
            self._session = async_session_maker()
        return self._session
    
    def __del__(self) -> None:
        """Clean up database session."""
        if self._session:
            asyncio.create_task(self._session.close())


@celery_app.task(
    bind=True,
    base=DatabaseTask,
    name="app.tasks.etl.process_nppes_file",
    max_retries=3,
    default_retry_delay=300,  # 5 minutes
)
def process_nppes_file(self, file_path: str, chunk_size: int = 10000) -> Dict:
    """
    Process NPPES data file in chunks.
    
    Args:
        file_path: Path to NPPES CSV file
        chunk_size: Number of records to process per batch
        
    Returns:
        Processing statistics and results
    """
    async def _process_file():
        etl_service = ETLService(self.session)
        file_path_obj = Path(file_path)
        
        if not file_path_obj.exists():
            raise FileNotFoundError(f"NPPES file not found: {file_path}")
        
        logger.info(f"Starting NPPES file processing: {file_path}")
        
        stats = {
            "total_records": 0,
            "processed_records": 0,
            "failed_records": 0,
            "created_providers": 0,
            "updated_providers": 0,
            "errors": [],
        }
        
        try:
            # Read file in chunks to handle large files
            for chunk_num, chunk_df in enumerate(
                pd.read_csv(file_path, chunksize=chunk_size, dtype=str)
            ):
                logger.info(f"Processing chunk {chunk_num + 1} with {len(chunk_df)} records")
                
                # Update task progress
                self.update_state(
                    state="PROGRESS",
                    meta={
                        "current_chunk": chunk_num + 1,
                        "records_processed": stats["processed_records"],
                        "status": f"Processing chunk {chunk_num + 1}",
                    }
                )
                
                # Process chunk
                chunk_stats = await etl_service.process_nppes_chunk(chunk_df)
                
                # Update statistics
                stats["total_records"] += len(chunk_df)
                stats["processed_records"] += chunk_stats["processed"]
                stats["failed_records"] += chunk_stats["failed"]
                stats["created_providers"] += chunk_stats["created"]
                stats["updated_providers"] += chunk_stats["updated"]
                stats["errors"].extend(chunk_stats["errors"])
                
                # Commit chunk processing
                await self.session.commit()
        
        except Exception as e:
            logger.error(f"Error processing NPPES file: {str(e)}")
            await self.session.rollback()
            stats["errors"].append(str(e))
            raise
        
        finally:
            await self.session.close()
        
        logger.info(f"NPPES processing completed: {stats}")
        return stats
    
    # Run async function in event loop
    return asyncio.run(_process_file())


@celery_app.task(
    bind=True,
    base=DatabaseTask,
    name="app.tasks.etl.update_nppes_data",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def update_nppes_data(self) -> Dict:
    """
    Download and process latest NPPES data.
    
    Returns:
        Update statistics and results
    """
    async def _update_data():
        etl_service = ETLService(self.session)
        settings = get_settings()
        
        logger.info("Starting NPPES data update")
        
        try:
            # Check for updates and download if needed
            download_result = await etl_service.download_nppes_updates()
            
            if not download_result["new_data_available"]:
                logger.info("No new NPPES data available")
                return {"status": "no_update_needed", "message": "No new data available"}
            
            # Process downloaded file
            file_path = download_result["file_path"]
            process_result = await etl_service.process_nppes_file_async(file_path)
            
            # Clean up downloaded file if configured
            if settings.ENVIRONMENT != "development":
                Path(file_path).unlink(missing_ok=True)
            
            return {
                "status": "completed",
                "download_result": download_result,
                "process_result": process_result,
            }
        
        except Exception as e:
            logger.error(f"Error updating NPPES data: {str(e)}")
            await self.session.rollback()
            raise
        
        finally:
            await self.session.close()
    
    return asyncio.run(_update_data())


@celery_app.task(
    bind=True,
    base=DatabaseTask,
    name="app.tasks.etl.process_custom_data",
    max_retries=3,
    default_retry_delay=60,
)
def process_custom_data(self, data: List[Dict], data_type: str) -> Dict:
    """
    Process custom data upload (CSV, Excel, JSON).
    
    Args:
        data: List of dictionaries with provider data
        data_type: Type of data being processed
        
    Returns:
        Processing statistics
    """
    async def _process_data():
        etl_service = ETLService(self.session)
        
        logger.info(f"Processing {len(data)} {data_type} records")
        
        try:
            # Validate and transform data
            validated_data = await etl_service.validate_custom_data(data, data_type)
            
            # Process in batches
            batch_size = get_settings().ETL_BATCH_SIZE
            stats = {
                "total_records": len(validated_data),
                "processed_records": 0,
                "failed_records": 0,
                "errors": [],
            }
            
            for i in range(0, len(validated_data), batch_size):
                batch = validated_data[i:i + batch_size]
                
                # Update progress
                self.update_state(
                    state="PROGRESS",
                    meta={
                        "processed": stats["processed_records"],
                        "total": stats["total_records"],
                        "status": f"Processing batch {i//batch_size + 1}",
                    }
                )
                
                # Process batch
                batch_stats = await etl_service.process_data_batch(batch, data_type)
                stats["processed_records"] += batch_stats["processed"]
                stats["failed_records"] += batch_stats["failed"]
                stats["errors"].extend(batch_stats["errors"])
                
                await self.session.commit()
            
            return stats
        
        except Exception as e:
            logger.error(f"Error processing custom data: {str(e)}")
            await self.session.rollback()
            raise
        
        finally:
            await self.session.close()
    
    return asyncio.run(_process_data())


@celery_app.task(
    name="app.tasks.etl.cleanup_old_data",
    max_retries=1,
)
def cleanup_old_data(days_old: int = 90) -> Dict:
    """
    Clean up old processed data and temporary files.
    
    Args:
        days_old: Age threshold for cleanup in days
        
    Returns:
        Cleanup statistics
    """
    async def _cleanup():
        async with async_session_maker() as session:
            etl_service = ETLService(session)
            
            logger.info(f"Starting cleanup of data older than {days_old} days")
            
            try:
                cleanup_stats = await etl_service.cleanup_old_data(days_old)
                await session.commit()
                
                logger.info(f"Cleanup completed: {cleanup_stats}")
                return cleanup_stats
            
            except Exception as e:
                logger.error(f"Error during cleanup: {str(e)}")
                await session.rollback()
                raise
    
    return asyncio.run(_cleanup())