"""
ClinicLead CRM - Data Ingestion Endpoints

ETL job triggering and management endpoints for data ingestion from various sources.
Supports asynchronous job execution with status tracking and error handling.
"""

from typing import Dict, Any, Optional, List
from fastapi import APIRouter, Depends, HTTPException, Path, Query, status, BackgroundTasks
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from datetime import datetime, timedelta

from app.core.deps import get_db, strict_rate_limiter
from app.models import (
    LeadSource, ETLJobStatus, ETLTriggerRequest, ETLTriggerResponse, 
    ETLJobResponse, StatusResponse
)
from app.core.config import settings
from app.core.logging import get_logger, log_api_request
from app.services.etl_service import ETLService

logger = get_logger(__name__)
router = APIRouter()

# Initialize ETL service
etl_service = ETLService()


@router.post("/{source}", response_model=ETLTriggerResponse, tags=["Data Ingestion"])
async def trigger_etl_job(
    source: LeadSource = Path(..., description="Data source to ingest from"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    background_tasks: BackgroundTasks = BackgroundTasks(),
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(strict_rate_limiter),
) -> ETLTriggerResponse:
    """
    Trigger ETL job for specific data source.
    
    Creates and queues an ETL job to ingest data from the specified source.
    Jobs run asynchronously in the background with status tracking.
    
    Args:
        source: Data source identifier (salesforce, hubspot, etc.)
        request: ETL job configuration and parameters
        background_tasks: FastAPI background tasks
        db: Database session
        
    Returns:
        ETLTriggerResponse: Job creation confirmation with job ID
        
    Raises:
        HTTPException: If source not supported or job creation fails
    """
    with log_api_request("POST", f"/api/v1/ingest/{source.value}") as log:
        try:
            # Validate source is supported
            if source not in settings.SUPPORTED_DATA_SOURCES:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Data source '{source.value}' is not supported. "
                           f"Supported sources: {', '.join(settings.SUPPORTED_DATA_SOURCES)}"
                )
            
            # Check for running jobs if not forced
            if not request.force:
                running_jobs = await _get_running_jobs_count(db, source)
                if running_jobs >= settings.ETL_MAX_CONCURRENT_JOBS:
                    raise HTTPException(
                        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                        detail=f"Maximum concurrent jobs ({settings.ETL_MAX_CONCURRENT_JOBS}) "
                               f"already running for source '{source.value}'. Use force=true to override."
                    )
            
            # Create ETL job
            job_id = await etl_service.create_job(
                source=source,
                config=request.config or {},
                filters=request.filters or {},
                priority=request.priority,
                db=db
            )
            
            # Queue job for background execution
            background_tasks.add_task(
                etl_service.execute_job,
                job_id=job_id,
                db=db
            )
            
            # Estimate duration based on source and historical data
            estimated_duration = await _estimate_job_duration(db, source)
            
            log.info(f"Created ETL job {job_id} for source {source.value}")
            
            return ETLTriggerResponse(
                job_id=job_id,
                status=ETLJobStatus.PENDING,
                estimated_duration=estimated_duration,
                message=f"ETL job created and queued for source '{source.value}'"
            )
            
        except HTTPException:
            raise
        except Exception as e:
            log.error(f"Failed to trigger ETL job for {source.value}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to create ETL job"
            )


@router.get("/jobs", response_model=List[ETLJobResponse], tags=["Data Ingestion"])
async def get_etl_jobs(
    db: AsyncSession = Depends(get_db),
    source: Optional[LeadSource] = Query(None, description="Filter by source"),
    status_filter: Optional[ETLJobStatus] = Query(None, alias="status", description="Filter by status"),
    limit: int = Query(50, ge=1, le=200, description="Maximum number of jobs to return"),
    offset: int = Query(0, ge=0, description="Number of jobs to skip"),
    _rate_limit: bool = Depends(strict_rate_limiter),
) -> List[ETLJobResponse]:
    """
    Get list of ETL jobs with filtering.
    
    Args:
        db: Database session
        source: Optional source filter
        status_filter: Optional status filter
        limit: Maximum results to return
        offset: Results to skip
        
    Returns:
        List[ETLJobResponse]: List of ETL jobs
    """
    with log_api_request("GET", "/api/v1/ingest/jobs") as log:
        try:
            # This would typically query a jobs table in the database
            # For now, return from ETL service
            jobs = await etl_service.get_jobs(
                db=db,
                source=source,
                status_filter=status_filter,
                limit=limit,
                offset=offset
            )
            
            log.info(f"Retrieved {len(jobs)} ETL jobs")
            return jobs
            
        except Exception as e:
            log.error(f"Failed to retrieve ETL jobs: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve ETL jobs"
            )


@router.get("/jobs/{job_id}", response_model=ETLJobResponse, tags=["Data Ingestion"])
async def get_etl_job(
    job_id: int,
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(strict_rate_limiter),
) -> ETLJobResponse:
    """
    Get specific ETL job details.
    
    Args:
        job_id: ETL job ID
        db: Database session
        
    Returns:
        ETLJobResponse: ETL job details
        
    Raises:
        HTTPException: If job not found
    """
    with log_api_request("GET", f"/api/v1/ingest/jobs/{job_id}") as log:
        try:
            job = await etl_service.get_job(job_id, db)
            
            if not job:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"ETL job with ID {job_id} not found"
                )
            
            log.info(f"Retrieved ETL job {job_id}")
            return job
            
        except HTTPException:
            raise
        except Exception as e:
            log.error(f"Failed to retrieve ETL job {job_id}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve ETL job"
            )


@router.delete("/jobs/{job_id}", response_model=StatusResponse, tags=["Data Ingestion"])
async def cancel_etl_job(
    job_id: int,
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(strict_rate_limiter),
) -> StatusResponse:
    """
    Cancel a running or pending ETL job.
    
    Args:
        job_id: ETL job ID to cancel
        db: Database session
        
    Returns:
        StatusResponse: Cancellation confirmation
        
    Raises:
        HTTPException: If job not found or cannot be cancelled
    """
    with log_api_request("DELETE", f"/api/v1/ingest/jobs/{job_id}") as log:
        try:
            success = await etl_service.cancel_job(job_id, db)
            
            if not success:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"ETL job {job_id} cannot be cancelled (not found or already completed)"
                )
            
            log.info(f"Cancelled ETL job {job_id}")
            
            return StatusResponse(
                status="cancelled",
                message=f"ETL job {job_id} has been cancelled"
            )
            
        except HTTPException:
            raise
        except Exception as e:
            log.error(f"Failed to cancel ETL job {job_id}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to cancel ETL job"
            )


@router.get("/sources", tags=["Data Ingestion"])
async def get_supported_sources() -> Dict[str, Any]:
    """
    Get list of supported data sources and their capabilities.
    
    Returns:
        Dict: Supported sources with configuration options
    """
    sources_info = {
        "salesforce": {
            "name": "Salesforce",
            "description": "Import leads from Salesforce CRM",
            "required_config": ["instance_url", "username", "password", "security_token"],
            "optional_config": ["api_version", "object_type"],
            "supports_incremental": True,
            "supports_filtering": True,
        },
        "hubspot": {
            "name": "HubSpot",
            "description": "Import leads from HubSpot CRM",
            "required_config": ["api_key"],
            "optional_config": ["portal_id", "form_ids"],
            "supports_incremental": True,
            "supports_filtering": True,
        },
        "pipedrive": {
            "name": "Pipedrive", 
            "description": "Import leads from Pipedrive CRM",
            "required_config": ["api_token", "company_domain"],
            "optional_config": ["stage_ids", "user_ids"],
            "supports_incremental": True,
            "supports_filtering": True,
        },
        "zoho": {
            "name": "Zoho CRM",
            "description": "Import leads from Zoho CRM",
            "required_config": ["client_id", "client_secret", "refresh_token"],
            "optional_config": ["organization_id"],
            "supports_incremental": True,
            "supports_filtering": True,
        },
        "freshsales": {
            "name": "Freshsales",
            "description": "Import leads from Freshsales CRM",
            "required_config": ["api_key", "domain"],
            "optional_config": ["view_id"],
            "supports_incremental": True,
            "supports_filtering": True,
        },
        "csv": {
            "name": "CSV File",
            "description": "Import leads from CSV file upload",
            "required_config": ["file_path"],
            "optional_config": ["delimiter", "encoding", "skip_rows"],
            "supports_incremental": False,
            "supports_filtering": False,
        },
        "excel": {
            "name": "Excel File",
            "description": "Import leads from Excel file upload",
            "required_config": ["file_path"],
            "optional_config": ["sheet_name", "skip_rows"],
            "supports_incremental": False,
            "supports_filtering": False,
        },
        "api": {
            "name": "REST API",
            "description": "Import leads from external REST API",
            "required_config": ["endpoint_url"],
            "optional_config": ["auth_type", "auth_config", "headers"],
            "supports_incremental": True,
            "supports_filtering": True,
        },
    }
    
    return {
        "supported_sources": list(sources_info.keys()),
        "total_sources": len(sources_info),
        "sources": sources_info,
        "limits": {
            "max_concurrent_jobs": settings.ETL_MAX_CONCURRENT_JOBS,
            "job_timeout": settings.ETL_JOB_TIMEOUT,
            "batch_size": settings.ETL_BATCH_SIZE,
        }
    }


@router.get("/stats", tags=["Data Ingestion"])
async def get_ingestion_stats(
    db: AsyncSession = Depends(get_db),
    days: int = Query(30, ge=1, le=365, description="Number of days to analyze"),
    _rate_limit: bool = Depends(strict_rate_limiter),
) -> Dict[str, Any]:
    """
    Get ETL ingestion statistics.
    
    Args:
        db: Database session
        days: Number of days to analyze
        
    Returns:
        Dict: Ingestion statistics
    """
    with log_api_request("GET", "/api/v1/ingest/stats") as log:
        try:
            # This would typically query ETL job statistics
            # For now, return mock data
            stats = await etl_service.get_stats(db, days)
            
            log.info(f"Retrieved ingestion stats for {days} days")
            return stats
            
        except Exception as e:
            log.error(f"Failed to retrieve ingestion stats: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve ingestion statistics"
            )


async def _get_running_jobs_count(db: AsyncSession, source: LeadSource) -> int:
    """
    Get count of currently running jobs for a source.
    
    Args:
        db: Database session
        source: Data source
        
    Returns:
        int: Number of running jobs
    """
    # This would typically query a jobs table
    # For now, delegate to ETL service
    return await etl_service.get_running_jobs_count(db, source)


async def _estimate_job_duration(db: AsyncSession, source: LeadSource) -> Optional[int]:
    """
    Estimate job duration based on historical data.
    
    Args:
        db: Database session
        source: Data source
        
    Returns:
        Optional[int]: Estimated duration in seconds
    """
    # This would typically analyze historical job durations
    # For now, return default estimates
    duration_estimates = {
        LeadSource.SALESFORCE: 300,  # 5 minutes
        LeadSource.HUBSPOT: 180,     # 3 minutes
        LeadSource.PIPEDRIVE: 120,   # 2 minutes
        LeadSource.ZOHO: 240,        # 4 minutes
        LeadSource.FRESHSALES: 150,  # 2.5 minutes
        LeadSource.CSV: 60,          # 1 minute
        LeadSource.EXCEL: 90,        # 1.5 minutes
        LeadSource.API: 200,         # 3.3 minutes
    }
    
    return duration_estimates.get(source, 180)  # Default 3 minutes