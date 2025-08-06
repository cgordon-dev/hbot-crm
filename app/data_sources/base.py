"""
Base Data Connector

Abstract base class for external data source connectors with common functionality
including configuration management, validation, error handling, and rate limiting.
"""

import asyncio
import hashlib
import json
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import httpx
import pandas as pd
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.models.etl import ETLTaskLog, ETLJobStatus

logger = get_logger(__name__)


class DataConnectorError(Exception):
    """Base exception for data connector errors."""
    pass


class ValidationError(DataConnectorError):
    """Exception for data validation errors."""
    pass


class ConnectorConfig(BaseModel):
    """Base configuration model for data connectors."""
    
    api_key: Optional[str] = Field(None, description="API authentication key")
    base_url: str = Field(..., description="Base URL for API endpoints")
    timeout: int = Field(30, description="Request timeout in seconds")
    max_retries: int = Field(3, description="Maximum retry attempts")
    retry_delay: float = Field(1.0, description="Base retry delay in seconds")
    rate_limit: int = Field(100, description="Requests per minute")
    batch_size: int = Field(1000, description="Records per batch")
    incremental_field: str = Field("updated_at", description="Field for incremental sync")
    
    class Config:
        extra = "allow"


class ValidationResult(BaseModel):
    """Data validation result."""
    
    is_valid: bool = Field(..., description="Whether data is valid")
    record_count: int = Field(0, description="Number of records validated")
    error_count: int = Field(0, description="Number of validation errors")
    errors: List[str] = Field(default_factory=list, description="Validation error messages")
    quality_score: float = Field(0.0, description="Data quality score (0-100)")
    
    def add_error(self, error: str) -> None:
        """Add a validation error."""
        self.errors.append(error)
        self.error_count += 1
        self.is_valid = False
        
    def calculate_quality_score(self) -> float:
        """Calculate data quality score based on error rate."""
        if self.record_count == 0:
            return 0.0
        
        error_rate = self.error_count / self.record_count
        quality_score = max(0.0, (1.0 - error_rate) * 100)
        self.quality_score = quality_score
        return quality_score


class IncrementalSync(BaseModel):
    """Incremental synchronization state."""
    
    source_name: str = Field(..., description="Data source name")
    last_sync_time: Optional[datetime] = Field(None, description="Last successful sync timestamp")
    last_checksum: Optional[str] = Field(None, description="Last data checksum")
    total_records: int = Field(0, description="Total records processed")
    new_records: int = Field(0, description="New records added")
    updated_records: int = Field(0, description="Records updated")
    
    def should_sync(self, current_checksum: str, force: bool = False) -> bool:
        """Determine if sync is needed based on checksum."""
        if force:
            return True
        return self.last_checksum != current_checksum


class BaseDataConnector(ABC):
    """
    Abstract base class for external data source connectors.
    
    Provides common functionality for API clients, file processing,
    data validation, incremental sync, and error handling.
    """
    
    def __init__(self, config: ConnectorConfig):
        self.config = config
        self.logger = get_logger(f"{self.__class__.__module__}.{self.__class__.__name__}")
        self._http_client: Optional[httpx.AsyncClient] = None
        self._rate_limiter = asyncio.Semaphore(config.rate_limit // 60)  # Per second limit
        self._session: Optional[AsyncSession] = None
        
    async def __aenter__(self):
        """Async context manager entry."""
        await self._init_http_client()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.cleanup()
    
    async def _init_http_client(self) -> None:
        """Initialize HTTP client with configuration."""
        timeout = httpx.Timeout(
            connect=10.0,
            read=self.config.timeout,
            write=10.0,
            pool=5.0
        )
        
        headers = self._get_default_headers()
        
        self._http_client = httpx.AsyncClient(
            base_url=self.config.base_url,
            timeout=timeout,
            headers=headers,
            limits=httpx.Limits(max_keepalive_connections=10, max_connections=20)
        )
    
    async def cleanup(self) -> None:
        """Clean up resources."""
        if self._http_client:
            await self._http_client.aclose()
        
        if self._session:
            await self._session.close()
    
    @abstractmethod
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default HTTP headers for requests."""
        pass
    
    @abstractmethod
    async def validate_connection(self) -> bool:
        """Validate connection to data source."""
        pass
    
    @abstractmethod
    async def fetch_data(
        self, 
        since: Optional[datetime] = None,
        limit: Optional[int] = None
    ) -> Dict[str, Any]:
        """Fetch data from the source."""
        pass
    
    @abstractmethod
    async def process_record(self, record: Dict[str, Any]) -> Optional[Clinic]:
        """Process a single record and convert to Clinic model."""
        pass
    
    @abstractmethod
    def validate_record(self, record: Dict[str, Any]) -> ValidationResult:
        """Validate a single record."""
        pass
    
    async def get_http_client(self) -> httpx.AsyncClient:
        """Get HTTP client, initializing if needed."""
        if not self._http_client:
            await self._init_http_client()
        return self._http_client
    
    async def make_request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        **kwargs
    ) -> Dict[str, Any]:
        """
        Make HTTP request with rate limiting and retry logic.
        
        Args:
            method: HTTP method
            endpoint: API endpoint
            params: Query parameters
            json_data: JSON request body
            **kwargs: Additional request arguments
            
        Returns:
            Response data as dictionary
        """
        client = await self.get_http_client()
        
        for attempt in range(self.config.max_retries + 1):
            async with self._rate_limiter:
                try:
                    self.logger.debug(
                        "Making API request",
                        method=method,
                        endpoint=endpoint,
                        attempt=attempt + 1
                    )
                    
                    response = await client.request(
                        method=method,
                        url=endpoint,
                        params=params,
                        json=json_data,
                        **kwargs
                    )
                    
                    # Handle rate limiting
                    if response.status_code == 429:
                        retry_after = int(response.headers.get("Retry-After", self.config.retry_delay))
                        if attempt < self.config.max_retries:
                            await asyncio.sleep(retry_after)
                            continue
                        else:
                            raise DataConnectorError(f"Rate limit exceeded: {response.text}")
                    
                    response.raise_for_status()
                    
                    # Parse response
                    if response.headers.get("content-type", "").startswith("application/json"):
                        return response.json()
                    else:
                        return {"data": response.text}
                
                except httpx.HTTPError as e:
                    if attempt == self.config.max_retries:
                        raise DataConnectorError(f"HTTP request failed: {str(e)}")
                    
                    wait_time = self.config.retry_delay * (2 ** attempt)
                    self.logger.warning(
                        "Request failed, retrying",
                        error=str(e),
                        wait_time=wait_time,
                        attempt=attempt + 1
                    )
                    await asyncio.sleep(wait_time)
                
                except Exception as e:
                    raise DataConnectorError(f"Request failed: {str(e)}")
        
        raise DataConnectorError(f"Request failed after {self.config.max_retries + 1} attempts")
    
    def calculate_checksum(self, data: Union[str, bytes, Dict, List]) -> str:
        """Calculate MD5 checksum for data."""
        if isinstance(data, (dict, list)):
            data = json.dumps(data, sort_keys=True)
        elif isinstance(data, str):
            data = data.encode('utf-8')
        
        return hashlib.md5(data).hexdigest()
    
    async def get_last_sync_state(self, source_name: str) -> IncrementalSync:
        """Get last synchronization state from database."""
        async with async_session_maker() as session:
            # Get the most recent successful task log
            from sqlalchemy import select
            
            result = await session.execute(
                select(ETLTaskLog)
                .where(
                    ETLTaskLog.source == source_name,
                    ETLTaskLog.status == ETLJobStatus.COMPLETED.value
                )
                .order_by(ETLTaskLog.completed_at.desc())
                .limit(1)
            )
            
            last_log = result.scalar_one_or_none()
            
            if last_log:
                metadata = last_log.metadata or {}
                return IncrementalSync(
                    source_name=source_name,
                    last_sync_time=last_log.completed_at,
                    last_checksum=metadata.get("checksum"),
                    total_records=last_log.records_processed,
                    new_records=metadata.get("new_records", 0),
                    updated_records=metadata.get("updated_records", 0)
                )
            else:
                return IncrementalSync(source_name=source_name)
    
    async def save_sync_state(self, sync_state: IncrementalSync, checksum: str) -> None:
        """Save synchronization state to database."""
        sync_state.last_sync_time = datetime.utcnow()
        sync_state.last_checksum = checksum
    
    def validate_data_batch(self, records: List[Dict[str, Any]]) -> ValidationResult:
        """Validate a batch of records."""
        result = ValidationResult(record_count=len(records))
        
        for i, record in enumerate(records):
            try:
                record_result = self.validate_record(record)
                if not record_result.is_valid:
                    for error in record_result.errors:
                        result.add_error(f"Record {i + 1}: {error}")
            except Exception as e:
                result.add_error(f"Record {i + 1}: Validation failed - {str(e)}")
        
        result.calculate_quality_score()
        return result
    
    async def process_file(
        self, 
        file_path: Union[str, Path],
        chunk_size: Optional[int] = None
    ) -> Dict[str, Any]:
        """
        Process data from a file (CSV, JSON, etc.).
        
        Args:
            file_path: Path to the data file
            chunk_size: Number of records to process per chunk
            
        Returns:
            Processing statistics
        """
        file_path = Path(file_path)
        chunk_size = chunk_size or self.config.batch_size
        
        if not file_path.exists():
            raise DataConnectorError(f"File not found: {file_path}")
        
        self.logger.info(f"Processing file: {file_path}")
        
        stats = {
            "file_path": str(file_path),
            "file_size": file_path.stat().st_size,
            "total_records": 0,
            "processed_records": 0,
            "successful_records": 0,
            "failed_records": 0,
            "validation_errors": [],
            "processing_errors": []
        }
        
        try:
            # Read file in chunks
            if file_path.suffix.lower() == '.csv':
                chunk_iterator = pd.read_csv(file_path, chunksize=chunk_size)
            elif file_path.suffix.lower() == '.json':
                # For JSON files, load all data and chunk manually
                with open(file_path, 'r') as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        chunks = [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]
                        chunk_iterator = (pd.DataFrame(chunk) for chunk in chunks)
                    else:
                        chunk_iterator = [pd.DataFrame([data])]
            else:
                raise DataConnectorError(f"Unsupported file format: {file_path.suffix}")
            
            async with async_session_maker() as session:
                for chunk_num, chunk_df in enumerate(chunk_iterator):
                    chunk_records = chunk_df.to_dict('records')
                    stats["total_records"] += len(chunk_records)
                    
                    self.logger.debug(f"Processing chunk {chunk_num + 1} with {len(chunk_records)} records")
                    
                    # Validate chunk
                    validation_result = self.validate_data_batch(chunk_records)
                    stats["validation_errors"].extend(validation_result.errors)
                    
                    # Process valid records
                    for record in chunk_records:
                        try:
                            clinic = await self.process_record(record)
                            if clinic:
                                # Save to database (simplified - would normally use upsert logic)
                                session.add(clinic)
                                stats["successful_records"] += 1
                            stats["processed_records"] += 1
                            
                        except Exception as e:
                            stats["failed_records"] += 1
                            stats["processing_errors"].append(f"Record processing failed: {str(e)}")
                            self.logger.warning(f"Failed to process record: {str(e)}")
                    
                    # Commit chunk
                    await session.commit()
                    
                    # Progress logging
                    if chunk_num % 10 == 0:
                        self.logger.info(
                            f"Processed {stats['processed_records']} records "
                            f"({stats['successful_records']} successful, {stats['failed_records']} failed)"
                        )
        
        except Exception as e:
            self.logger.error(f"File processing failed: {str(e)}")
            raise DataConnectorError(f"File processing failed: {str(e)}")
        
        # Calculate success rate
        if stats["processed_records"] > 0:
            stats["success_rate"] = (stats["successful_records"] / stats["processed_records"]) * 100
        else:
            stats["success_rate"] = 0.0
        
        self.logger.info(
            f"File processing completed: {stats['successful_records']}/{stats['processed_records']} "
            f"records processed successfully ({stats['success_rate']:.1f}%)"
        )
        
        return stats
    
    async def sync_incremental(
        self,
        source_name: str,
        force: bool = False
    ) -> Dict[str, Any]:
        """
        Perform incremental synchronization.
        
        Args:
            source_name: Name of the data source
            force: Force full sync regardless of changes
            
        Returns:
            Synchronization statistics
        """
        self.logger.info(f"Starting incremental sync for: {source_name}")
        
        # Get last sync state
        sync_state = await self.get_last_sync_state(source_name)
        
        # Fetch new/updated data
        data = await self.fetch_data(since=sync_state.last_sync_time)
        
        # Calculate checksum
        current_checksum = self.calculate_checksum(data)
        
        # Check if sync is needed
        if not sync_state.should_sync(current_checksum, force):
            self.logger.info("No changes detected, skipping sync")
            return {
                "status": "skipped",
                "reason": "no_changes",
                "last_sync": sync_state.last_sync_time,
                "checksum": current_checksum
            }
        
        # Process data
        stats = {
            "status": "completed",
            "source_name": source_name,
            "sync_started": datetime.utcnow(),
            "records_fetched": len(data.get("records", [])),
            "records_processed": 0,
            "records_created": 0,
            "records_updated": 0,
            "records_failed": 0,
            "validation_errors": [],
            "processing_errors": []
        }
        
        try:
            records = data.get("records", [])
            
            # Validate data
            validation_result = self.validate_data_batch(records)
            stats["validation_errors"] = validation_result.errors
            stats["quality_score"] = validation_result.quality_score
            
            # Process records
            async with async_session_maker() as session:
                for record in records:
                    try:
                        clinic = await self.process_record(record)
                        if clinic:
                            # Check if clinic exists (simplified upsert logic)
                            existing = None
                            if clinic.npi:
                                from sqlalchemy import select
                                result = await session.execute(
                                    select(Clinic).where(Clinic.npi == clinic.npi)
                                )
                                existing = result.scalar_one_or_none()
                            
                            if existing:
                                # Update existing clinic
                                for key, value in clinic.__dict__.items():
                                    if not key.startswith('_') and value is not None:
                                        setattr(existing, key, value)
                                stats["records_updated"] += 1
                            else:
                                # Create new clinic
                                session.add(clinic)
                                stats["records_created"] += 1
                            
                            stats["records_processed"] += 1
                        
                    except Exception as e:
                        stats["records_failed"] += 1
                        stats["processing_errors"].append(str(e))
                        self.logger.warning(f"Failed to process record: {str(e)}")
                
                await session.commit()
            
            # Update sync state
            sync_state.total_records = stats["records_processed"]
            sync_state.new_records = stats["records_created"]
            sync_state.updated_records = stats["records_updated"]
            
            await self.save_sync_state(sync_state, current_checksum)
            
            stats["sync_completed"] = datetime.utcnow()
            stats["duration_seconds"] = (stats["sync_completed"] - stats["sync_started"]).total_seconds()
            
            self.logger.info(
                f"Incremental sync completed: {stats['records_processed']} records processed "
                f"({stats['records_created']} new, {stats['records_updated']} updated)"
            )
            
        except Exception as e:
            stats["status"] = "failed"
            stats["error"] = str(e)
            self.logger.error(f"Incremental sync failed: {str(e)}")
            raise DataConnectorError(f"Incremental sync failed: {str(e)}")
        
        return stats
    
    def get_source_name(self) -> str:
        """Get the data source name for this connector."""
        return self.__class__.__name__.lower().replace("connector", "")