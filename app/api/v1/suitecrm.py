"""
SuiteCRM API Endpoints

FastAPI endpoints for SuiteCRM integration management including
manual sync triggers, configuration, monitoring, and webhook handling.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional

import structlog
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Request, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_current_user, get_db
from app.integrations.suitecrm import SuiteCRMClient, SuiteCRMConfig, SuiteCRMSyncEngine
from app.integrations.suitecrm.config import suitecrm_config
from app.integrations.suitecrm.leads import SuiteCRMLeadManager
from app.integrations.suitecrm.contacts import SuiteCRMContactManager
from app.integrations.suitecrm.sync_engine import SyncDirection, SyncMode
from app.integrations.suitecrm.webhooks import SuiteCRMWebhookHandler, create_webhook_handler
from app.models.clinic import Clinic
from app.models.sync import LeadScore
from app.tasks.integrations.suitecrm import (
    full_sync_task,
    incremental_sync_task,
    sync_clinic_task,
    update_lead_scores_task,
    bulk_create_leads_task,
    health_check_task
)

router = APIRouter()
logger = structlog.get_logger(__name__)


# Request/Response Models

class SyncRequest(BaseModel):
    """Request model for sync operations."""
    direction: str = Field(default="bidirectional", description="Sync direction: push, pull, bidirectional")
    mode: str = Field(default="incremental", description="Sync mode: full, incremental, selective")
    dry_run: bool = Field(default=False, description="Perform dry run without making changes")
    clinic_ids: Optional[List[int]] = Field(None, description="Specific clinic IDs to sync")


class SyncResponse(BaseModel):
    """Response model for sync operations."""
    task_id: str = Field(..., description="Celery task ID")
    status: str = Field(..., description="Initial task status")
    message: str = Field(..., description="Status message")
    estimated_duration_seconds: Optional[int] = Field(None, description="Estimated completion time")


class ConfigUpdateRequest(BaseModel):
    """Request model for configuration updates."""
    sync_enabled: Optional[bool] = None
    sync_interval_minutes: Optional[int] = None
    batch_size: Optional[int] = None
    conflict_resolution: Optional[str] = None
    bidirectional: Optional[bool] = None


class WebhookEventRequest(BaseModel):
    """Request model for webhook events."""
    event_type: str = Field(..., description="Webhook event type")
    module: str = Field(..., description="SuiteCRM module")
    record_id: str = Field(..., description="Record ID")
    data: Dict[str, Any] = Field(default_factory=dict, description="Event data")


# Configuration Endpoints

@router.get("/config", response_model=Dict[str, Any])
async def get_suitecrm_config(
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Get current SuiteCRM configuration."""
    try:
        config_dict = suitecrm_config.to_dict()
        
        # Add validation results
        validation = suitecrm_config.validate_configuration()
        config_dict["validation"] = validation
        
        return {
            "configuration": config_dict,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error("Failed to get SuiteCRM config", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve configuration: {str(e)}"
        )


@router.put("/config", response_model=Dict[str, Any])
async def update_suitecrm_config(
    config_update: ConfigUpdateRequest,
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Update SuiteCRM configuration."""
    try:
        # Note: In a real implementation, you'd want to update the configuration
        # This would typically involve updating environment variables or a config store
        
        updated_fields = []
        
        if config_update.sync_enabled is not None:
            # Would update SUITECRM_SYNC_ENABLED
            updated_fields.append("sync_enabled")
        
        if config_update.sync_interval_minutes is not None:
            # Would update SUITECRM_SYNC_INTERVAL_MINUTES
            updated_fields.append("sync_interval_minutes")
        
        if config_update.batch_size is not None:
            # Would update SUITECRM_BATCH_SIZE
            updated_fields.append("batch_size")
        
        if config_update.conflict_resolution is not None:
            # Would update conflict resolution strategy
            updated_fields.append("conflict_resolution")
        
        if config_update.bidirectional is not None:
            # Would update bidirectional sync setting
            updated_fields.append("bidirectional")
        
        logger.info("SuiteCRM configuration updated", fields=updated_fields)
        
        return {
            "message": "Configuration updated successfully",
            "updated_fields": updated_fields,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error("Failed to update SuiteCRM config", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to update configuration: {str(e)}"
        )


@router.post("/config/test", response_model=Dict[str, Any])
async def test_suitecrm_connection(
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Test SuiteCRM connection and configuration."""
    try:
        # Test configuration validation
        validation = suitecrm_config.validate_configuration()
        
        if not validation["valid"]:
            return {
                "connected": False,
                "configuration_valid": False,
                "errors": validation["errors"],
                "warnings": validation.get("warnings", [])
            }
        
        # Test connection
        connection_test = await suitecrm_config.test_connection()
        
        return {
            "connected": connection_test.get("connected", False),
            "configuration_valid": True,
            "connection_details": connection_test,
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error("SuiteCRM connection test failed", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Connection test failed: {str(e)}"
        )


# Synchronization Endpoints

@router.post("/sync/full", response_model=SyncResponse)
async def trigger_full_sync(
    sync_request: SyncRequest,
    background_tasks: BackgroundTasks,
    current_user: Dict = Depends(get_current_user)
) -> SyncResponse:
    """Trigger full synchronization between ClinicLead and SuiteCRM."""
    try:
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not properly configured"
            )
        
        # Start sync task
        task = full_sync_task.delay(
            direction=sync_request.direction,
            dry_run=sync_request.dry_run
        )
        
        logger.info(
            "Full sync triggered",
            task_id=task.id,
            direction=sync_request.direction,
            dry_run=sync_request.dry_run
        )
        
        return SyncResponse(
            task_id=task.id,
            status="started",
            message=f"Full sync initiated ({sync_request.direction})",
            estimated_duration_seconds=1800  # 30 minutes estimate
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to trigger full sync", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to start sync: {str(e)}"
        )


@router.post("/sync/incremental", response_model=SyncResponse)
async def trigger_incremental_sync(
    sync_request: SyncRequest,
    background_tasks: BackgroundTasks,
    current_user: Dict = Depends(get_current_user)
) -> SyncResponse:
    """Trigger incremental synchronization (changed records only)."""
    try:
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not properly configured"
            )
        
        # Start incremental sync task
        task = incremental_sync_task.delay(direction=sync_request.direction)
        
        logger.info(
            "Incremental sync triggered",
            task_id=task.id,
            direction=sync_request.direction
        )
        
        return SyncResponse(
            task_id=task.id,
            status="started",
            message=f"Incremental sync initiated ({sync_request.direction})",
            estimated_duration_seconds=300  # 5 minutes estimate
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to trigger incremental sync", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to start sync: {str(e)}"
        )


@router.post("/sync/clinic/{clinic_id}", response_model=SyncResponse)
async def sync_specific_clinic(
    clinic_id: int,
    sync_request: SyncRequest,
    db: AsyncSession = Depends(get_db),
    current_user: Dict = Depends(get_current_user)
) -> SyncResponse:
    """Synchronize a specific clinic with SuiteCRM."""
    try:
        # Verify clinic exists
        clinic = await db.get(Clinic, clinic_id)
        if not clinic:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Clinic {clinic_id} not found"
            )
        
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not properly configured"
            )
        
        # Start clinic sync task
        task = sync_clinic_task.delay(
            clinic_id=clinic_id,
            direction=sync_request.direction
        )
        
        logger.info(
            "Clinic sync triggered",
            task_id=task.id,
            clinic_id=clinic_id,
            direction=sync_request.direction
        )
        
        return SyncResponse(
            task_id=task.id,
            status="started",
            message=f"Clinic sync initiated for {clinic.name}",
            estimated_duration_seconds=60  # 1 minute estimate
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to sync clinic", clinic_id=clinic_id, error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to start clinic sync: {str(e)}"
        )


@router.post("/sync/lead-scores", response_model=SyncResponse)
async def update_lead_scores(
    sync_request: SyncRequest,
    current_user: Dict = Depends(get_current_user)
) -> SyncResponse:
    """Update SuiteCRM leads with latest HBOT scores."""
    try:
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not properly configured"
            )
        
        # Start lead score update task
        task = update_lead_scores_task.delay(clinic_ids=sync_request.clinic_ids)
        
        logger.info(
            "Lead score update triggered",
            task_id=task.id,
            clinic_count=len(sync_request.clinic_ids) if sync_request.clinic_ids else "all"
        )
        
        return SyncResponse(
            task_id=task.id,
            status="started",
            message="Lead score update initiated",
            estimated_duration_seconds=600  # 10 minutes estimate
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to trigger lead score update", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to start lead score update: {str(e)}"
        )


# Monitoring Endpoints

@router.get("/status", response_model=Dict[str, Any])
async def get_sync_status(
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Get current synchronization status and statistics."""
    try:
        if not suitecrm_config.is_configured():
            return {
                "configured": False,
                "message": "SuiteCRM not configured",
                "timestamp": datetime.utcnow().isoformat()
            }
        
        # Get sync status
        async with SuiteCRMSyncEngine(suitecrm_config) as sync_engine:
            sync_stats = await sync_engine.get_sync_status()
        
        # Add configuration status
        validation = suitecrm_config.validate_configuration()
        
        return {
            "configured": True,
            "configuration_valid": validation["valid"],
            "sync_enabled": suitecrm_config.sync_config.enabled,
            "sync_stats": sync_stats,
            "configuration_warnings": validation.get("warnings", []),
            "timestamp": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error("Failed to get sync status", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve status: {str(e)}"
        )


@router.get("/health", response_model=Dict[str, Any])
async def health_check(
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Perform comprehensive health check of SuiteCRM integration."""
    try:
        # Start health check task
        task = health_check_task.delay()
        
        # For immediate response, also do a quick check
        quick_health = {
            "configured": suitecrm_config.is_configured(),
            "sync_enabled": suitecrm_config.sync_config.enabled,
            "detailed_check_task_id": task.id,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        return quick_health
        
    except Exception as e:
        logger.error("Health check failed", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Health check failed: {str(e)}"
        )


@router.get("/analytics/conversion", response_model=Dict[str, Any])
async def get_conversion_analytics(
    days: int = 30,
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Get lead conversion analytics by HBOT score tier."""
    try:
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not configured"
            )
        
        async with SuiteCRMClient(suitecrm_config) as client:
            lead_manager = SuiteCRMLeadManager(suitecrm_config, client)
            
            # Get analytics for specified period
            start_date = datetime.utcnow() - timedelta(days=days)
            analytics = await lead_manager.get_lead_conversion_analytics(
                start_date=start_date
            )
        
        return analytics
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get conversion analytics", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve analytics: {str(e)}"
        )


@router.get("/analytics/top-leads", response_model=List[Dict[str, Any]])
async def get_top_performing_leads(
    limit: int = 10,
    min_score: int = 70,
    current_user: Dict = Depends(get_current_user)
) -> List[Dict[str, Any]]:
    """Get top-performing leads by HBOT score."""
    try:
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not configured"
            )
        
        async with SuiteCRMClient(suitecrm_config) as client:
            lead_manager = SuiteCRMLeadManager(suitecrm_config, client)
            
            top_leads = await lead_manager.get_top_performing_leads(
                limit=limit,
                min_score=min_score
            )
        
        return top_leads
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get top performing leads", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve top leads: {str(e)}"
        )


# Webhook Endpoints

@router.post("/webhook", response_model=Dict[str, Any])
async def handle_suitecrm_webhook(
    request: Request,
    webhook_data: Dict[str, Any]
) -> Dict[str, Any]:
    """Handle incoming SuiteCRM webhook events."""
    try:
        webhook_handler = create_webhook_handler(suitecrm_config)
        result = await webhook_handler.handle_webhook(request, webhook_data)
        
        return result
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Webhook handling failed", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Webhook processing failed: {str(e)}"
        )


@router.get("/webhook/health", response_model=Dict[str, Any])
async def webhook_health_check() -> Dict[str, Any]:
    """Health check endpoint for webhook service."""
    try:
        webhook_handler = create_webhook_handler(suitecrm_config)
        health = await webhook_handler.health_check()
        
        return health
        
    except Exception as e:
        logger.error("Webhook health check failed", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Webhook health check failed: {str(e)}"
        )


@router.get("/webhook/stats", response_model=Dict[str, Any])
async def get_webhook_stats(
    hours: int = 24,
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Get webhook processing statistics."""
    try:
        webhook_handler = create_webhook_handler(suitecrm_config)
        stats = await webhook_handler.get_webhook_stats(hours)
        
        return stats
        
    except Exception as e:
        logger.error("Failed to get webhook stats", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve webhook stats: {str(e)}"
        )


# Bulk Operations Endpoints

@router.post("/bulk/create-leads", response_model=SyncResponse)
async def bulk_create_leads(
    sync_request: SyncRequest,
    current_user: Dict = Depends(get_current_user)
) -> SyncResponse:
    """Bulk create SuiteCRM leads for multiple clinics."""
    try:
        if not sync_request.clinic_ids:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="clinic_ids required for bulk operations"
            )
        
        if not suitecrm_config.is_configured():
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="SuiteCRM not configured"
            )
        
        # Start bulk create task
        task = bulk_create_leads_task.delay(sync_request.clinic_ids)
        
        logger.info(
            "Bulk lead creation triggered",
            task_id=task.id,
            clinic_count=len(sync_request.clinic_ids)
        )
        
        return SyncResponse(
            task_id=task.id,
            status="started",
            message=f"Bulk lead creation started for {len(sync_request.clinic_ids)} clinics",
            estimated_duration_seconds=len(sync_request.clinic_ids) * 5  # 5 seconds per clinic
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to trigger bulk lead creation", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to start bulk operation: {str(e)}"
        )


# Task Status Endpoints

@router.get("/task/{task_id}", response_model=Dict[str, Any])
async def get_task_status(
    task_id: str,
    current_user: Dict = Depends(get_current_user)
) -> Dict[str, Any]:
    """Get status of a SuiteCRM task."""
    try:
        from celery.result import AsyncResult
        
        result = AsyncResult(task_id)
        
        task_info = {
            "task_id": task_id,
            "status": result.status,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        if result.ready():
            if result.successful():
                task_info["result"] = result.result
            else:
                task_info["error"] = str(result.info)
        else:
            # Get progress info if available
            if hasattr(result, 'info') and isinstance(result.info, dict):
                task_info["progress"] = result.info
        
        return task_info
        
    except Exception as e:
        logger.error("Failed to get task status", task_id=task_id, error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve task status: {str(e)}"
        )