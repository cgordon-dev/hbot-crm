"""
ClinicLead CRM - ETL Management Endpoints

ETL job triggering and management endpoints integrated with Celery task system.
Supports asynchronous job execution with status tracking and comprehensive monitoring.
"""

from typing import Dict, Any, Optional, List
from fastapi import APIRouter, Depends, HTTPException, Path, Query, status, UploadFile, File
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func
from datetime import datetime, timedelta
import json

from app.core.deps import get_db
from app.core.config import get_settings
from app.core.logging import get_logger
from app.models.etl import ETLTaskLog, ETLJobStatus
from app.celery import celery_app

# Import our Celery tasks
from app.tasks.ingestion.nppes import download_nppes_data, process_nppes_file, update_nppes_data
from app.tasks.ingestion.cms import sync_cms_data, process_cms_provider_data, update_cms_quality_metrics
from app.tasks.ingestion.state_portals import sync_state_licensing_data, process_state_portal_batch
from app.tasks.ingestion.manual_uploads import validate_manual_upload, process_manual_csv_upload, process_excel_upload
from app.tasks.processing.deduplication import find_duplicate_candidates, merge_duplicate_records, deduplicate_clinics
from app.tasks.processing.validation import validate_clinic_data, validate_addresses, quality_score_clinics
from app.tasks.processing.geocoding import geocode_clinic_addresses, batch_geocode_addresses, validate_coordinates
from app.tasks.processing.lead_scoring import calculate_hbot_potential_scores, update_lead_rankings, identify_high_value_leads
from app.tasks.monitoring import health_check_workers, collect_performance_metrics
from app.tasks.maintenance import cleanup_old_task_logs, optimize_database, system_health_check

logger = get_logger(__name__)
router = APIRouter()
settings = get_settings()


# Pydantic models for API requests/responses
from pydantic import BaseModel, Field


class ETLTriggerRequest(BaseModel):
    """Request model for triggering ETL jobs."""
    force: bool = Field(default=False, description="Force execution even if recent job exists")
    config: Dict[str, Any] = Field(default_factory=dict, description="Job-specific configuration")
    priority: int = Field(default=5, ge=1, le=10, description="Job priority (1=low, 10=high)")


class ETLJobResponse(BaseModel):
    """Response model for ETL job information."""
    task_id: str
    job_type: str
    source: str
    status: str
    created_at: datetime
    estimated_duration: Optional[int] = None
    progress: Optional[Dict[str, Any]] = None


class TaskStatusResponse(BaseModel):
    """Response model for task status."""
    task_id: str
    status: str
    result: Optional[Dict[str, Any]] = None
    error: Optional[str] = None
    progress: Optional[Dict[str, Any]] = None


# NPPES Data Ingestion Endpoints

@router.post("/nppes/download", response_model=ETLJobResponse, tags=["NPPES Ingestion"])
async def trigger_nppes_download(
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Download latest NPPES data file from CMS.
    
    Args:
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation with task ID
    """
    try:
        # Trigger Celery task
        task = download_nppes_data.apply_async(
            args=[request.force],
            priority=min(request.priority, 9)  # NPPES is high priority
        )
        
        logger.info(f"Triggered NPPES download task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="nppes_download",
            source="nppes",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=1800  # 30 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger NPPES download: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger NPPES download: {str(e)}"
        )


@router.post("/nppes/process", response_model=ETLJobResponse, tags=["NPPES Ingestion"])
async def trigger_nppes_processing(
    file_path: str = Query(..., description="Path to NPPES file to process"),
    chunk_size: int = Query(5000, ge=1000, le=20000, description="Processing batch size"),
    force_update: bool = Query(False, description="Force processing even if file unchanged"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Process NPPES data file with chunked processing.
    
    Args:
        file_path: Path to NPPES file
        chunk_size: Number of records per batch
        force_update: Force processing even if unchanged
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = process_nppes_file.apply_async(
            args=[file_path],
            kwargs={
                'chunk_size': chunk_size,
                'force_update': force_update
            },
            priority=min(request.priority, 9)
        )
        
        logger.info(f"Triggered NPPES processing task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="nppes_processing",
            source="nppes",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=7200  # 2 hours
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger NPPES processing: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger NPPES processing: {str(e)}"
        )


@router.post("/nppes/update", response_model=ETLJobResponse, tags=["NPPES Ingestion"])
async def trigger_nppes_update(
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Download and process latest NPPES data automatically.
    
    Args:
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = update_nppes_data.apply_async(
            args=[request.force],
            priority=min(request.priority, 9)
        )
        
        logger.info(f"Triggered NPPES update task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="nppes_update",
            source="nppes",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=9000  # 2.5 hours
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger NPPES update: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger NPPES update: {str(e)}"
        )


# CMS Data Ingestion Endpoints

@router.post("/cms/sync", response_model=ETLJobResponse, tags=["CMS Ingestion"])
async def trigger_cms_sync(
    dataset: str = Query("provider_data", description="CMS dataset to sync"),
    batch_size: int = Query(1000, ge=100, le=5000, description="Batch size for processing"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Sync data from CMS datasets.
    
    Args:
        dataset: CMS dataset identifier
        batch_size: Records per batch
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = sync_cms_data.apply_async(
            kwargs={
                'dataset': dataset,
                'batch_size': batch_size
            },
            priority=request.priority
        )
        
        logger.info(f"Triggered CMS sync task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="cms_sync",
            source="cms",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=3600  # 1 hour
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger CMS sync: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger CMS sync: {str(e)}"
        )


# State Portal Ingestion Endpoints

@router.post("/state-portals/{state}/sync", response_model=ETLJobResponse, tags=["State Portal Ingestion"])
async def trigger_state_portal_sync(
    state: str = Path(..., description="State code (e.g., CA, FL, TX)"),
    limit: Optional[int] = Query(None, ge=1, le=10000, description="Max clinics to process"),
    force_update: bool = Query(False, description="Force update even if recently checked"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Sync licensing data from state portal.
    
    Args:
        state: State code
        limit: Maximum clinics to process
        force_update: Force update
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = sync_state_licensing_data.apply_async(
            args=[state.upper()],
            kwargs={
                'limit': limit,
                'force_update': force_update
            },
            priority=request.priority
        )
        
        logger.info(f"Triggered state portal sync task for {state}: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="state_portal_sync",
            source=f"state_portal_{state.lower()}",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=1800  # 30 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger state portal sync: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger state portal sync: {str(e)}"
        )


# Manual Upload Endpoints

@router.post("/upload/csv", response_model=ETLJobResponse, tags=["Manual Upload"])
async def upload_csv_file(
    file: UploadFile = File(..., description="CSV file to upload"),
    batch_size: int = Query(500, ge=100, le=2000, description="Processing batch size"),
    validate_first: bool = Query(True, description="Validate file before processing"),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Upload and process CSV file.
    
    Args:
        file: CSV file upload
        batch_size: Processing batch size
        validate_first: Whether to validate first
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        # Save uploaded file
        import tempfile
        import shutil
        
        with tempfile.NamedTemporaryFile(delete=False, suffix=".csv") as tmp_file:
            shutil.copyfileobj(file.file, tmp_file)
            file_path = tmp_file.name
        
        # Trigger processing task
        task = process_manual_csv_upload.apply_async(
            args=[file_path],
            kwargs={
                'batch_size': batch_size,
                'validate_first': validate_first
            },
            priority=6  # Medium priority
        )
        
        logger.info(f"Triggered CSV upload processing task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="csv_upload",
            source="manual_upload",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=600  # 10 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to process CSV upload: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to process CSV upload: {str(e)}"
        )


# Processing Pipeline Endpoints

@router.post("/processing/deduplicate", response_model=ETLJobResponse, tags=["Data Processing"])
async def trigger_deduplication(
    auto_merge_threshold: float = Query(0.95, ge=0.8, le=1.0, description="Auto-merge confidence threshold"),
    batch_size: int = Query(1000, ge=100, le=5000, description="Processing batch size"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Trigger clinic deduplication process.
    
    Args:
        auto_merge_threshold: Confidence threshold for automatic merging
        batch_size: Processing batch size
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = deduplicate_clinics.apply_async(
            kwargs={
                'auto_merge_threshold': auto_merge_threshold,
                'batch_size': batch_size
            },
            priority=request.priority
        )
        
        logger.info(f"Triggered deduplication task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="deduplication",
            source="processing",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=2400  # 40 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger deduplication: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger deduplication: {str(e)}"
        )


@router.post("/processing/validate", response_model=ETLJobResponse, tags=["Data Processing"])
async def trigger_data_validation(
    clinic_ids: Optional[List[int]] = Query(None, description="Specific clinic IDs to validate"),
    batch_size: int = Query(500, ge=100, le=2000, description="Validation batch size"),
    update_scores: bool = Query(True, description="Update quality scores in database"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Trigger data validation process.
    
    Args:
        clinic_ids: Specific clinics to validate
        batch_size: Validation batch size
        update_scores: Whether to update scores
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = validate_clinic_data.apply_async(
            kwargs={
                'clinic_ids': clinic_ids,
                'batch_size': batch_size,
                'update_scores': update_scores
            },
            priority=request.priority
        )
        
        logger.info(f"Triggered data validation task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="data_validation",
            source="processing",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=1800  # 30 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger data validation: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger data validation: {str(e)}"
        )


@router.post("/processing/geocode", response_model=ETLJobResponse, tags=["Data Processing"])
async def trigger_geocoding(
    clinic_ids: Optional[List[int]] = Query(None, description="Specific clinic IDs to geocode"),
    force_update: bool = Query(False, description="Force geocoding even if already geocoded"),
    batch_size: int = Query(100, ge=10, le=500, description="Geocoding batch size"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Trigger address geocoding process.
    
    Args:
        clinic_ids: Specific clinics to geocode
        force_update: Force geocoding
        batch_size: Geocoding batch size
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = geocode_clinic_addresses.apply_async(
            kwargs={
                'clinic_ids': clinic_ids,
                'force_update': force_update,
                'batch_size': batch_size
            },
            priority=request.priority
        )
        
        logger.info(f"Triggered geocoding task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="geocoding",
            source="processing",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=3600  # 1 hour
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger geocoding: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger geocoding: {str(e)}"
        )


@router.post("/processing/lead-scoring", response_model=ETLJobResponse, tags=["Data Processing"])
async def trigger_lead_scoring(
    clinic_ids: Optional[List[int]] = Query(None, description="Specific clinic IDs to score"),
    batch_size: int = Query(1000, ge=100, le=5000, description="Scoring batch size"),
    update_database: bool = Query(True, description="Update scores in database"),
    request: ETLTriggerRequest = ETLTriggerRequest(),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Trigger HBOT potential lead scoring.
    
    Args:
        clinic_ids: Specific clinics to score
        batch_size: Scoring batch size
        update_database: Whether to update database
        request: ETL job configuration
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = calculate_hbot_potential_scores.apply_async(
            kwargs={
                'clinic_ids': clinic_ids,
                'batch_size': batch_size,
                'update_database': update_database
            },
            priority=request.priority
        )
        
        logger.info(f"Triggered lead scoring task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="lead_scoring",
            source="processing",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=1200  # 20 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger lead scoring: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger lead scoring: {str(e)}"
        )


# Task Status and Management Endpoints

@router.get("/tasks/{task_id}/status", response_model=TaskStatusResponse, tags=["Task Management"])
async def get_task_status(
    task_id: str = Path(..., description="Celery task ID"),
    db: AsyncSession = Depends(get_db)
) -> TaskStatusResponse:
    """
    Get status of a Celery task.
    
    Args:
        task_id: Celery task ID
        db: Database session
        
    Returns:
        TaskStatusResponse: Task status and results
    """
    try:
        # Get task result from Celery
        result = celery_app.AsyncResult(task_id)
        
        response = TaskStatusResponse(
            task_id=task_id,
            status=result.status.lower()
        )
        
        if result.ready():
            if result.successful():
                response.result = result.result
            else:
                response.error = str(result.info)
        else:
            # Get progress information if available
            if hasattr(result, 'info') and isinstance(result.info, dict):
                response.progress = result.info
        
        return response
        
    except Exception as e:
        logger.error(f"Failed to get task status for {task_id}: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get task status: {str(e)}"
        )


@router.delete("/tasks/{task_id}", tags=["Task Management"])
async def cancel_task(
    task_id: str = Path(..., description="Celery task ID"),
    db: AsyncSession = Depends(get_db)
) -> Dict[str, str]:
    """
    Cancel a running Celery task.
    
    Args:
        task_id: Celery task ID
        db: Database session
        
    Returns:
        Dict: Cancellation confirmation
    """
    try:
        # Revoke the task
        celery_app.control.revoke(task_id, terminate=True)
        
        logger.info(f"Cancelled task: {task_id}")
        
        return {
            "status": "cancelled",
            "message": f"Task {task_id} has been cancelled"
        }
        
    except Exception as e:
        logger.error(f"Failed to cancel task {task_id}: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to cancel task: {str(e)}"
        )


# Monitoring and Health Endpoints

@router.get("/health", tags=["Monitoring"])
async def get_etl_health(db: AsyncSession = Depends(get_db)) -> Dict[str, Any]:
    """
    Get ETL system health status.
    
    Args:
        db: Database session
        
    Returns:
        Dict: Health status information
    """
    try:
        # Trigger health check task
        task = health_check_workers.apply_async(priority=8)
        result = task.get(timeout=30)  # Wait up to 30 seconds
        
        return result
        
    except Exception as e:
        logger.error(f"Health check failed: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Health check failed: {str(e)}"
        )


@router.get("/metrics", tags=["Monitoring"])
async def get_etl_metrics(
    hours_back: int = Query(24, ge=1, le=168, description="Hours to look back for metrics"),
    db: AsyncSession = Depends(get_db)
) -> Dict[str, Any]:
    """
    Get ETL performance metrics.
    
    Args:
        hours_back: Hours to analyze
        db: Database session
        
    Returns:
        Dict: Performance metrics
    """
    try:
        # Trigger metrics collection task
        task = collect_performance_metrics.apply_async(
            args=[hours_back],
            priority=4
        )
        result = task.get(timeout=60)  # Wait up to 1 minute
        
        return result
        
    except Exception as e:
        logger.error(f"Metrics collection failed: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Metrics collection failed: {str(e)}"
        )


# Maintenance Endpoints

@router.post("/maintenance/cleanup", tags=["Maintenance"])
async def trigger_cleanup(
    days_old: int = Query(30, ge=7, le=365, description="Age threshold for cleanup"),
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Trigger cleanup of old task logs and data.
    
    Args:
        days_old: Age threshold in days
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = cleanup_old_task_logs.apply_async(
            args=[days_old],
            priority=3  # Low priority
        )
        
        logger.info(f"Triggered cleanup task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="cleanup",
            source="maintenance",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=300  # 5 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger cleanup: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger cleanup: {str(e)}"
        )


@router.post("/maintenance/optimize", tags=["Maintenance"])
async def trigger_database_optimization(
    db: AsyncSession = Depends(get_db)
) -> ETLJobResponse:
    """
    Trigger database optimization.
    
    Args:
        db: Database session
        
    Returns:
        ETLJobResponse: Job creation confirmation
    """
    try:
        task = optimize_database.apply_async(priority=2)
        
        logger.info(f"Triggered database optimization task: {task.id}")
        
        return ETLJobResponse(
            task_id=task.id,
            job_type="database_optimization",
            source="maintenance",
            status="pending",
            created_at=datetime.utcnow(),
            estimated_duration=600  # 10 minutes
        )
        
    except Exception as e:
        logger.error(f"Failed to trigger database optimization: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to trigger database optimization: {str(e)}"
        )


# Queue and Worker Information

@router.get("/queues", tags=["Monitoring"])
async def get_queue_info() -> Dict[str, Any]:
    """
    Get information about Celery queues and workers.
    
    Returns:
        Dict: Queue and worker information
    """
    try:
        from app.celery import get_worker_stats, get_queue_lengths
        
        worker_stats = get_worker_stats()
        queue_lengths = get_queue_lengths()
        
        # Get queue configuration
        queue_config = {
            'etl_high_priority': 'High priority ETL operations (NPPES, deduplication)',
            'etl_processing': 'Standard ETL processing operations',
            'api_calls': 'External API calls (CMS, state portals)',
            'geocoding': 'Address geocoding operations',
            'maintenance': 'System maintenance and cleanup',
            'monitoring': 'Health checks and metrics collection',
            'notifications': 'User notifications and alerts',
            'default': 'General purpose tasks'
        }
        
        return {
            'timestamp': datetime.utcnow().isoformat(),
            'workers': worker_stats,
            'queues': {
                'lengths': queue_lengths,
                'configuration': queue_config
            },
            'system_info': {
                'celery_version': celery_app.control.inspect().stats(),
                'task_routes': dict(celery_app.conf.task_routes),
                'total_queues': len(queue_config)
            }
        }
        
    except Exception as e:
        logger.error(f"Failed to get queue info: {str(e)}")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to get queue info: {str(e)}"
        )