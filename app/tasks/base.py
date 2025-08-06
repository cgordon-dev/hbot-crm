"""
Base ETL Task Framework

Provides base classes for ETL tasks with comprehensive error handling,
progress tracking, retry logic, and database session management.
"""

import asyncio
import hashlib
import json
import logging
import os
import time
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Union

from celery import Task
from celery.exceptions import Retry
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.etl import ETLTaskLog, ETLJobStatus

logger = get_logger(__name__)


class ETLTaskError(Exception):
    """Base exception for ETL task errors."""
    pass


class ETLValidationError(ETLTaskError):
    """Exception for data validation errors."""
    pass


class ETLConnectionError(ETLTaskError):
    """Exception for connection errors."""
    pass


class ETLProcessingError(ETLTaskError):
    """Exception for data processing errors."""
    pass


class BaseETLTask(Task, ABC):
    """
    Base ETL task class with database session management, progress tracking,
    error handling, and retry logic.
    """
    
    # Task configuration
    autoretry_for = (ETLConnectionError, SQLAlchemyError)
    retry_kwargs = {'max_retries': 3, 'countdown': 60}
    retry_backoff = True
    retry_backoff_max = 600  # 10 minutes max backoff
    retry_jitter = True
    
    def __init__(self):
        super().__init__()
        self._session: Optional[AsyncSession] = None
        self._task_log: Optional[ETLTaskLog] = None
        self._start_time: Optional[float] = None
        self._processed_count: int = 0
        self._success_count: int = 0
        self._error_count: int = 0
        self._errors: List[str] = []
        
    @asynccontextmanager
    async def get_db_session(self):
        """Get async database session with proper cleanup."""
        session = None
        try:
            session = async_session_maker()
            yield session
            await session.commit()
        except Exception as e:
            if session:
                await session.rollback()
            raise
        finally:
            if session:
                await session.close()
    
    async def create_task_log(
        self, 
        job_type: str, 
        source: str, 
        metadata: Optional[Dict] = None
    ) -> ETLTaskLog:
        """Create ETL task log entry."""
        async with self.get_db_session() as session:
            task_log = ETLTaskLog(
                job_type=job_type,
                source=source,
                status=ETLJobStatus.PENDING.value,
                metadata=metadata or {}
            )
            session.add(task_log)
            await session.flush()
            await session.refresh(task_log)
            self._task_log = task_log
            return task_log
    
    async def update_task_log(
        self,
        status: Optional[str] = None,
        records_processed: Optional[int] = None,
        records_success: Optional[int] = None,
        records_failed: Optional[int] = None,
        error_message: Optional[str] = None,
        metadata: Optional[Dict] = None
    ) -> None:
        """Update ETL task log with current progress."""
        if not self._task_log:
            return
            
        async with self.get_db_session() as session:
            update_data = {}
            
            if status:
                update_data['status'] = status
                if status == ETLJobStatus.RUNNING.value and not self._task_log.started_at:
                    update_data['started_at'] = datetime.utcnow()
                elif status in [ETLJobStatus.COMPLETED.value, ETLJobStatus.FAILED.value]:
                    update_data['completed_at'] = datetime.utcnow()
            
            if records_processed is not None:
                update_data['records_processed'] = records_processed
            if records_success is not None:
                update_data['records_success'] = records_success
            if records_failed is not None:
                update_data['records_failed'] = records_failed
            if error_message:
                update_data['error_message'] = error_message
            if metadata:
                # Merge with existing metadata
                existing_metadata = self._task_log.metadata or {}
                existing_metadata.update(metadata)
                update_data['metadata'] = existing_metadata
            
            if update_data:
                await session.execute(
                    update(ETLTaskLog)
                    .where(ETLTaskLog.id == self._task_log.id)
                    .values(**update_data)
                )
                
                # Update local instance
                for key, value in update_data.items():
                    setattr(self._task_log, key, value)
    
    def update_progress(
        self, 
        current: int, 
        total: int, 
        status_message: str = None
    ) -> None:
        """Update task progress and send state update."""
        progress = (current / total) * 100 if total > 0 else 0
        
        meta = {
            'current': current,
            'total': total,
            'progress': progress,
            'processed_count': self._processed_count,
            'success_count': self._success_count,
            'error_count': self._error_count,
        }
        
        if status_message:
            meta['status'] = status_message
        
        if self._start_time:
            elapsed = time.time() - self._start_time
            meta['elapsed_seconds'] = elapsed
            
            if current > 0:
                estimated_total_time = (elapsed / current) * total
                meta['estimated_total_seconds'] = estimated_total_time
                meta['estimated_remaining_seconds'] = estimated_total_time - elapsed
        
        self.update_state(state='PROGRESS', meta=meta)
    
    def record_success(self, count: int = 1) -> None:
        """Record successful processing."""
        self._success_count += count
        self._processed_count += count
    
    def record_error(self, error: str, count: int = 1) -> None:
        """Record processing error."""
        self._error_count += count
        self._processed_count += count
        self._errors.append(error)
        logger.warning(f"ETL error recorded: {error}")
    
    async def handle_retry(self, exc: Exception) -> None:
        """Handle task retry with exponential backoff."""
        retry_count = self.request.retries
        max_retries = self.retry_kwargs.get('max_retries', 3)
        
        if retry_count >= max_retries:
            await self.update_task_log(
                status=ETLJobStatus.FAILED.value,
                error_message=f"Max retries exceeded: {str(exc)}"
            )
            raise exc
        
        # Calculate exponential backoff
        countdown = min(
            self.retry_kwargs.get('countdown', 60) * (2 ** retry_count),
            self.retry_backoff_max
        )
        
        logger.warning(
            f"Task {self.name} retry {retry_count + 1}/{max_retries} "
            f"in {countdown}s due to: {str(exc)}"
        )
        
        await self.update_task_log(
            metadata={'retry_count': retry_count + 1, 'last_error': str(exc)}
        )
        
        raise self.retry(countdown=countdown, exc=exc)
    
    def calculate_checksum(self, data: Union[str, bytes, Dict]) -> str:
        """Calculate MD5 checksum for data."""
        if isinstance(data, dict):
            data = json.dumps(data, sort_keys=True)
        elif isinstance(data, str):
            data = data.encode('utf-8')
        
        return hashlib.md5(data).hexdigest()
    
    async def is_data_changed(
        self, 
        source: str, 
        checksum: str,
        session: AsyncSession
    ) -> bool:
        """Check if data has changed since last processing."""
        result = await session.execute(
            select(ETLTaskLog.metadata)
            .where(
                ETLTaskLog.source == source,
                ETLTaskLog.status == ETLJobStatus.COMPLETED.value
            )
            .order_by(ETLTaskLog.completed_at.desc())
            .limit(1)
        )
        
        last_log = result.scalar_one_or_none()
        if not last_log:
            return True
        
        last_checksum = last_log.get('checksum') if last_log else None
        return last_checksum != checksum
    
    @abstractmethod
    async def process_data(self, *args, **kwargs) -> Dict[str, Any]:
        """Abstract method for data processing implementation."""
        pass
    
    async def run_with_logging(
        self, 
        job_type: str, 
        source: str, 
        *args, 
        **kwargs
    ) -> Dict[str, Any]:
        """
        Run ETL task with comprehensive logging and error handling.
        
        Args:
            job_type: Type of ETL job
            source: Data source name
            *args: Task arguments
            **kwargs: Task keyword arguments
            
        Returns:
            Task execution results
        """
        self._start_time = time.time()
        
        try:
            # Create task log
            await self.create_task_log(job_type, source, kwargs.get('metadata'))
            await self.update_task_log(status=ETLJobStatus.RUNNING.value)
            
            logger.info(f"Starting ETL task: {job_type} for source: {source}")
            
            # Execute the actual processing
            result = await self.process_data(*args, **kwargs)
            
            # Update final statistics
            await self.update_task_log(
                status=ETLJobStatus.COMPLETED.value,
                records_processed=self._processed_count,
                records_success=self._success_count,
                records_failed=self._error_count,
                metadata={
                    'duration_seconds': time.time() - self._start_time,
                    'success_rate': (self._success_count / self._processed_count * 100) if self._processed_count > 0 else 0,
                    'errors_summary': self._errors[-10:] if self._errors else [],  # Last 10 errors
                    'result_summary': result.get('summary', {})
                }
            )
            
            logger.info(
                f"ETL task completed: {job_type} - "
                f"Processed: {self._processed_count}, "
                f"Success: {self._success_count}, "
                f"Errors: {self._error_count}"
            )
            
            return result
            
        except Exception as exc:
            logger.error(f"ETL task failed: {job_type} - {str(exc)}")
            
            await self.update_task_log(
                status=ETLJobStatus.FAILED.value,
                records_processed=self._processed_count,
                records_success=self._success_count,
                records_failed=self._error_count,
                error_message=str(exc),
                metadata={
                    'duration_seconds': time.time() - self._start_time if self._start_time else 0,
                    'errors_summary': self._errors[-10:] if self._errors else [],
                    'failure_point': kwargs.get('current_step', 'unknown')
                }
            )
            
            # Handle retries for specific exceptions
            if isinstance(exc, (ETLConnectionError, SQLAlchemyError)):
                await self.handle_retry(exc)
            
            raise


class IncrementalETLTask(BaseETLTask):
    """
    ETL task with incremental processing support using checksums
    and last-modified timestamps.
    """
    
    async def get_last_sync_time(self, source: str) -> Optional[datetime]:
        """Get last successful sync time for incremental processing."""
        async with self.get_db_session() as session:
            result = await session.execute(
                select(ETLTaskLog.completed_at)
                .where(
                    ETLTaskLog.source == source,
                    ETLTaskLog.status == ETLJobStatus.COMPLETED.value
                )
                .order_by(ETLTaskLog.completed_at.desc())
                .limit(1)
            )
            return result.scalar_one_or_none()
    
    async def should_skip_processing(
        self, 
        source: str, 
        data_checksum: str,
        force_update: bool = False
    ) -> bool:
        """Determine if processing should be skipped based on checksum."""
        if force_update:
            return False
        
        async with self.get_db_session() as session:
            return not await self.is_data_changed(source, data_checksum, session)


class BatchETLTask(BaseETLTask):
    """
    ETL task with batch processing support for large datasets.
    """
    
    def __init__(self):
        super().__init__()
        self.batch_size = get_settings().ETL_BATCH_SIZE
    
    async def process_in_batches(
        self,
        data_iterator,
        process_batch_func,
        total_count: Optional[int] = None,
        batch_size: Optional[int] = None
    ) -> Dict[str, Any]:
        """
        Process data in batches with progress tracking.
        
        Args:
            data_iterator: Iterator of data to process
            process_batch_func: Function to process each batch
            total_count: Total number of records (for progress tracking)
            batch_size: Number of records per batch
            
        Returns:
            Processing statistics
        """
        batch_size = batch_size or self.batch_size
        batch_num = 0
        batch_data = []
        
        results = {
            'total_batches': 0,
            'total_processed': 0,
            'total_success': 0,
            'total_failed': 0,
            'batch_results': []
        }
        
        async def process_current_batch():
            if not batch_data:
                return
            
            nonlocal batch_num
            batch_num += 1
            
            logger.info(f"Processing batch {batch_num} with {len(batch_data)} records")
            
            try:
                batch_result = await process_batch_func(batch_data, batch_num)
                results['batch_results'].append(batch_result)
                results['total_processed'] += batch_result.get('processed', 0)
                results['total_success'] += batch_result.get('success', 0)
                results['total_failed'] += batch_result.get('failed', 0)
                
                # Update progress
                if total_count:
                    self.update_progress(
                        results['total_processed'],
                        total_count,
                        f"Processed batch {batch_num}"
                    )
                
            except Exception as e:
                logger.error(f"Batch {batch_num} processing failed: {str(e)}")
                self.record_error(f"Batch {batch_num} failed: {str(e)}")
                raise
        
        # Process data in batches
        try:
            for item in data_iterator:
                batch_data.append(item)
                
                if len(batch_data) >= batch_size:
                    await process_current_batch()
                    batch_data = []
            
            # Process remaining data
            if batch_data:
                await process_current_batch()
            
            results['total_batches'] = batch_num
            
        except Exception as e:
            logger.error(f"Batch processing failed: {str(e)}")
            raise ETLProcessingError(f"Batch processing failed: {str(e)}")
        
        return results


class FileETLTask(BaseETLTask):
    """
    ETL task specialized for file processing with validation and cleanup.
    """
    
    def validate_file(self, file_path: str, expected_size: Optional[int] = None) -> Dict[str, Any]:
        """Validate file existence, size, and basic properties."""
        from pathlib import Path
        
        file_path_obj = Path(file_path)
        
        if not file_path_obj.exists():
            raise ETLValidationError(f"File not found: {file_path}")
        
        file_stats = file_path_obj.stat()
        
        validation_result = {
            'exists': True,
            'size_bytes': file_stats.st_size,
            'size_mb': round(file_stats.st_size / (1024 * 1024), 2),
            'modified_time': datetime.fromtimestamp(file_stats.st_mtime),
            'readable': file_path_obj.is_file() and os.access(file_path_obj, os.R_OK)
        }
        
        if expected_size and abs(file_stats.st_size - expected_size) > (expected_size * 0.1):
            raise ETLValidationError(
                f"File size mismatch: expected ~{expected_size}, got {file_stats.st_size}"
            )
        
        if not validation_result['readable']:
            raise ETLValidationError(f"File not readable: {file_path}")
        
        return validation_result
    
    def get_file_checksum(self, file_path: str, chunk_size: int = 8192) -> str:
        """Calculate file checksum for change detection."""
        import hashlib
        
        hash_md5 = hashlib.md5()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(chunk_size), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()


# Utility functions for common ETL operations

def create_etl_task_decorator(
    job_type: str,
    source: str,
    bind: bool = True,
    **task_kwargs
):
    """
    Decorator to create ETL tasks with automatic logging setup.
    
    Args:
        job_type: Type of ETL job
        source: Data source name
        bind: Whether to bind the task
        **task_kwargs: Additional task configuration
    """
    from app.celery import celery_app
    
    def decorator(func):
        task_kwargs.update({
            'bind': bind,
            'base': BaseETLTask,
            'name': f"app.tasks.{job_type}.{func.__name__}",
        })
        
        async def wrapper(self, *args, **kwargs):
            return await self.run_with_logging(job_type, source, *args, **kwargs)
        
        wrapper.__name__ = func.__name__
        wrapper.__doc__ = func.__doc__
        
        return celery_app.task(**task_kwargs)(wrapper)
    
    return decorator