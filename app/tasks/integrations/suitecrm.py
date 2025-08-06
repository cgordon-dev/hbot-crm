"""
SuiteCRM Celery Tasks

Asynchronous tasks for SuiteCRM integration including scheduled sync,
real-time webhook processing, bulk operations, and monitoring.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import structlog
from celery import Task
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.models.sync import CRMSyncLog, SyncStatus, SyncType, LeadScore
from app.tasks.base import BaseETLTask, ETLTaskError
from app.tasks.celery_app import celery

# Import SuiteCRM integration components
from app.integrations.suitecrm import SuiteCRMClient, SuiteCRMConfig, SuiteCRMSyncEngine
from app.integrations.suitecrm.config import suitecrm_config
from app.integrations.suitecrm.leads import SuiteCRMLeadManager
from app.integrations.suitecrm.contacts import SuiteCRMContactManager
from app.integrations.suitecrm.sync_engine import SyncDirection, SyncMode
from app.integrations.suitecrm.webhooks import SuiteCRMWebhookHandler

logger = structlog.get_logger(__name__)


class SuiteCRMTask(BaseETLTask):
    """Base task class for SuiteCRM operations."""
    
    autoretry_for = (ETLTaskError, ConnectionError, TimeoutError)
    retry_kwargs = {'max_retries': 3, 'countdown': 300}  # 5 minutes
    retry_backoff = True
    
    def __init__(self):
        super().__init__()
        self.config = suitecrm_config


# Scheduled Synchronization Tasks

@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.full_sync")
async def full_sync_task(self, direction: str = "bidirectional", dry_run: bool = False):
    """
    Perform full synchronization between ClinicLead and SuiteCRM.
    
    Args:
        direction: Sync direction (push, pull, bidirectional)
        dry_run: If True, don't make actual changes
    """
    try:
        await self.create_task_log(
            job_type="suitecrm_full_sync",
            source="suitecrm",
            metadata={"direction": direction, "dry_run": dry_run}
        )
        
        if not self.config.is_configured():
            raise ETLTaskError("SuiteCRM not properly configured")
        
        if not self.config.sync_config.enabled:
            raise ETLTaskError("SuiteCRM synchronization is disabled")
        
        # Perform sync
        async with SuiteCRMSyncEngine(self.config) as sync_engine:
            result = await sync_engine.sync_all(
                direction=SyncDirection(direction),
                mode=SyncMode.FULL,
                dry_run=dry_run
            )
        
        # Update task log with results
        await self.update_task_log(
            status="completed" if result.success else "failed",
            records_processed=result.total_processed,
            records_success=result.total_success,
            records_failed=result.total_failed,
            error_message="; ".join(result.errors) if result.errors else None,
            metadata={
                "sync_result": result.to_dict(),
                "duration_seconds": result.duration_seconds
            }
        )
        
        if not result.success:
            raise ETLTaskError(f"Sync failed: {'; '.join(result.errors)}")
        
        logger.info(
            "SuiteCRM full sync completed",
            processed=result.total_processed,
            success=result.total_success,
            failed=result.total_failed,
            duration=result.duration_seconds
        )
        
        return result.to_dict()
        
    except Exception as e:
        logger.error("SuiteCRM full sync failed", error=str(e))
        await self.update_task_log(
            status="failed",
            error_message=str(e)
        )
        raise


@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.incremental_sync")
async def incremental_sync_task(self, direction: str = "bidirectional"):
    """
    Perform incremental synchronization (changed records only).
    
    Args:
        direction: Sync direction (push, pull, bidirectional)
    """
    try:
        await self.create_task_log(
            job_type="suitecrm_incremental_sync",
            source="suitecrm",
            metadata={"direction": direction}
        )
        
        if not self.config.is_configured():
            raise ETLTaskError("SuiteCRM not properly configured")
        
        if not self.config.sync_config.enabled:
            raise ETLTaskError("SuiteCRM synchronization is disabled")
        
        # Perform incremental sync
        async with SuiteCRMSyncEngine(self.config) as sync_engine:
            result = await sync_engine.sync_all(
                direction=SyncDirection(direction),
                mode=SyncMode.INCREMENTAL
            )
        
        # Update task log
        await self.update_task_log(
            status="completed" if result.success else "failed",
            records_processed=result.total_processed,
            records_success=result.total_success,
            records_failed=result.total_failed,
            error_message="; ".join(result.errors) if result.errors else None,
            metadata={"sync_result": result.to_dict()}
        )
        
        if not result.success:
            raise ETLTaskError(f"Incremental sync failed: {'; '.join(result.errors)}")
        
        logger.info(
            "SuiteCRM incremental sync completed",
            processed=result.total_processed,
            success=result.total_success,
            failed=result.total_failed
        )
        
        return result.to_dict()
        
    except Exception as e:
        logger.error("SuiteCRM incremental sync failed", error=str(e))
        await self.update_task_log(status="failed", error_message=str(e))
        raise


@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.sync_clinic")
async def sync_clinic_task(self, clinic_id: int, direction: str = "push"):
    """
    Synchronize a specific clinic with SuiteCRM.
    
    Args:
        clinic_id: ClinicLead clinic ID
        direction: Sync direction (push, pull, bidirectional)
    """
    try:
        await self.create_task_log(
            job_type="suitecrm_sync_clinic",
            source="suitecrm",
            metadata={"clinic_id": clinic_id, "direction": direction}
        )
        
        if not self.config.is_configured():
            raise ETLTaskError("SuiteCRM not properly configured")
        
        # Perform clinic sync
        async with SuiteCRMSyncEngine(self.config) as sync_engine:
            result = await sync_engine.sync_clinic(
                clinic_id=clinic_id,
                direction=SyncDirection(direction)
            )
        
        # Update task log
        await self.update_task_log(
            status="completed" if result.success else "failed",
            records_processed=result.total_processed,
            records_success=result.total_success,
            records_failed=result.total_failed,
            error_message="; ".join(result.errors) if result.errors else None,
            metadata={"sync_result": result.to_dict()}
        )
        
        if not result.success:
            raise ETLTaskError(f"Clinic sync failed: {'; '.join(result.errors)}")
        
        logger.info(
            "SuiteCRM clinic sync completed",
            clinic_id=clinic_id,
            processed=result.total_processed,
            success=result.total_success
        )
        
        return result.to_dict()
        
    except Exception as e:
        logger.error("SuiteCRM clinic sync failed", clinic_id=clinic_id, error=str(e))
        await self.update_task_log(status="failed", error_message=str(e))
        raise


# Lead Scoring Integration Tasks

@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.update_lead_scores")
async def update_lead_scores_task(self, clinic_ids: Optional[List[int]] = None):
    """
    Update SuiteCRM leads with latest HBOT scores.
    
    Args:
        clinic_ids: Specific clinic IDs to update (optional)
    """
    try:
        await self.create_task_log(
            job_type="suitecrm_update_lead_scores",
            source="suitecrm",
            metadata={"clinic_ids": clinic_ids}
        )
        
        if not self.config.is_configured():
            raise ETLTaskError("SuiteCRM not properly configured")
        
        updated_count = 0
        error_count = 0
        
        async with SuiteCRMClient(self.config) as client:
            lead_manager = SuiteCRMLeadManager(self.config, client)
            
            async with async_session_maker() as session:
                # Get clinics with recent lead scores
                query = select(LeadScore).join(Clinic)
                
                if clinic_ids:
                    query = query.where(Clinic.id.in_(clinic_ids))
                
                # Get lead scores from last 24 hours or latest for each clinic
                query = query.order_by(LeadScore.clinic_id, LeadScore.calculated_at.desc())
                
                result = await session.execute(query)
                lead_scores = result.scalars().all()
                
                # Group by clinic (get latest score for each)
                clinic_scores = {}
                for score in lead_scores:
                    if score.clinic_id not in clinic_scores:
                        clinic_scores[score.clinic_id] = score
                
                logger.info(f"Updating {len(clinic_scores)} clinic lead scores in SuiteCRM")
                
                for clinic_id, lead_score in clinic_scores.items():
                    try:
                        # Get clinic
                        clinic = await session.get(Clinic, clinic_id)
                        if not clinic:
                            continue
                        
                        # Find existing lead in SuiteCRM
                        existing_lead = await self._find_suitecrm_lead_for_clinic(client, clinic)
                        
                        if existing_lead:
                            # Update existing lead score
                            await lead_manager.update_lead_score(
                                existing_lead["id"], lead_score, clinic
                            )
                            updated_count += 1
                        else:
                            # Create new lead with score
                            await lead_manager.create_lead_from_clinic(clinic, lead_score)
                            updated_count += 1
                        
                        self.record_success()
                        
                    except Exception as e:
                        logger.error(
                            f"Failed to update lead score for clinic {clinic_id}: {str(e)}"
                        )
                        self.record_error(str(e))
                        error_count += 1
        
        # Update task log
        await self.update_task_log(
            status="completed" if error_count == 0 else "failed",
            records_processed=len(clinic_scores),
            records_success=updated_count,
            records_failed=error_count,
            metadata={"updated_leads": updated_count, "errors": error_count}
        )
        
        logger.info(
            "Lead score update completed",
            updated=updated_count,
            errors=error_count
        )
        
        return {
            "updated_leads": updated_count,
            "errors": error_count,
            "total_processed": len(clinic_scores)
        }
        
    except Exception as e:
        logger.error("Lead score update failed", error=str(e))
        await self.update_task_log(status="failed", error_message=str(e))
        raise


# Webhook Processing Tasks

@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.process_webhook")
async def process_suitecrm_webhook(self, event_type: str, webhook_event: Dict[str, Any]):
    """
    Process SuiteCRM webhook event asynchronously.
    
    Args:
        event_type: Type of webhook event
        webhook_event: Webhook event data
    """
    try:
        record_id = webhook_event.get("record_id")
        module = webhook_event.get("module")
        
        await self.create_task_log(
            job_type="suitecrm_webhook_processing",
            source="suitecrm",
            metadata={
                "event_type": event_type,
                "module": module,
                "record_id": record_id
            }
        )
        
        logger.info(
            "Processing SuiteCRM webhook",
            event_type=event_type,
            module=module,
            record_id=record_id
        )
        
        if not self.config.is_configured():
            raise ETLTaskError("SuiteCRM not properly configured")
        
        # Process based on event type
        result = await self._process_webhook_event_by_type(event_type, webhook_event)
        
        # Update task log
        await self.update_task_log(
            status="completed" if result.get("success") else "failed",
            records_processed=1,
            records_success=1 if result.get("success") else 0,
            records_failed=0 if result.get("success") else 1,
            error_message=result.get("error"),
            metadata={"webhook_result": result}
        )
        
        logger.info(
            "Webhook processing completed",
            event_type=event_type,
            success=result.get("success")
        )
        
        return result
        
    except Exception as e:
        logger.error("Webhook processing failed", event_type=event_type, error=str(e))
        await self.update_task_log(status="failed", error_message=str(e))
        raise


async def _process_webhook_event_by_type(event_type: str, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
    """Process webhook event based on its type."""
    try:
        module = webhook_event.get("module")
        record_id = webhook_event.get("record_id")
        
        if event_type.startswith("lead_"):
            return await _process_lead_webhook(event_type, webhook_event)
        elif event_type.startswith("account_"):
            return await _process_account_webhook(event_type, webhook_event)
        elif event_type.startswith("contact_"):
            return await _process_contact_webhook(event_type, webhook_event)
        else:
            logger.warning(f"Unhandled webhook event type: {event_type}")
            return {"success": True, "message": "Event type not handled"}
    
    except Exception as e:
        logger.error(f"Webhook event processing failed: {str(e)}")
        return {"success": False, "error": str(e)}


async def _process_lead_webhook(event_type: str, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
    """Process lead-related webhook events."""
    record_id = webhook_event["record_id"]
    
    try:
        async with SuiteCRMClient(suitecrm_config) as client:
            if event_type == "lead_created":
                # Pull new lead data and create corresponding clinic if needed
                lead_data = await client.get_record("Leads", record_id)
                
                # Check if this should create a new clinic in ClinicLead
                # This would depend on your business logic
                return {"success": True, "message": "Lead creation processed"}
            
            elif event_type == "lead_updated":
                # Handle lead updates - sync changes back to ClinicLead if needed
                lead_data = await client.get_record("Leads", record_id)
                
                # Find corresponding clinic and update if needed
                return {"success": True, "message": "Lead update processed"}
            
            elif event_type == "lead_deleted":
                # Handle lead deletion - mark in ClinicLead or log
                return {"success": True, "message": "Lead deletion processed"}
            
            else:
                return {"success": True, "message": f"Lead event {event_type} not handled"}
    
    except Exception as e:
        logger.error(f"Lead webhook processing failed: {str(e)}")
        return {"success": False, "error": str(e)}


async def _process_account_webhook(event_type: str, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
    """Process account-related webhook events."""
    return {"success": True, "message": "Account webhook processed"}


async def _process_contact_webhook(event_type: str, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
    """Process contact-related webhook events."""
    return {"success": True, "message": "Contact webhook processed"}


# Bulk Operations Tasks

@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.bulk_create_leads")
async def bulk_create_leads_task(self, clinic_ids: List[int]):
    """
    Bulk create SuiteCRM leads for multiple clinics.
    
    Args:
        clinic_ids: List of clinic IDs to create leads for
    """
    try:
        await self.create_task_log(
            job_type="suitecrm_bulk_create_leads",
            source="suitecrm",
            metadata={"clinic_count": len(clinic_ids)}
        )
        
        if not self.config.is_configured():
            raise ETLTaskError("SuiteCRM not properly configured")
        
        created_count = 0
        error_count = 0
        
        async with SuiteCRMClient(self.config) as client:
            lead_manager = SuiteCRMLeadManager(self.config, client)
            
            async with async_session_maker() as session:
                for i, clinic_id in enumerate(clinic_ids):
                    try:
                        # Get clinic and latest lead score
                        clinic = await session.get(Clinic, clinic_id)
                        if not clinic:
                            error_count += 1
                            continue
                        
                        # Get latest lead score
                        lead_score_result = await session.execute(
                            select(LeadScore)
                            .where(LeadScore.clinic_id == clinic_id)
                            .order_by(LeadScore.calculated_at.desc())
                            .limit(1)
                        )
                        lead_score = lead_score_result.scalar_one_or_none()
                        
                        # Create lead
                        await lead_manager.create_lead_from_clinic(clinic, lead_score)
                        created_count += 1
                        self.record_success()
                        
                        # Update progress
                        self.update_progress(i + 1, len(clinic_ids), f"Created lead for clinic {clinic_id}")
                        
                    except Exception as e:
                        logger.error(f"Failed to create lead for clinic {clinic_id}: {str(e)}")
                        self.record_error(str(e))
                        error_count += 1
        
        # Update task log
        await self.update_task_log(
            status="completed" if error_count == 0 else "failed",
            records_processed=len(clinic_ids),
            records_success=created_count,
            records_failed=error_count,
            metadata={"created_leads": created_count, "errors": error_count}
        )
        
        logger.info(
            "Bulk lead creation completed",
            created=created_count,
            errors=error_count
        )
        
        return {
            "created_leads": created_count,
            "errors": error_count,
            "total_processed": len(clinic_ids)
        }
        
    except Exception as e:
        logger.error("Bulk lead creation failed", error=str(e))
        await self.update_task_log(status="failed", error_message=str(e))
        raise


# Monitoring and Maintenance Tasks

@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.health_check")
async def health_check_task(self):
    """Perform SuiteCRM integration health check."""
    try:
        health_status = {
            "timestamp": datetime.utcnow().isoformat(),
            "configuration": {},
            "connectivity": {},
            "sync_stats": {}
        }
        
        # Check configuration
        config_validation = self.config.validate_configuration()
        health_status["configuration"] = config_validation
        
        # Test connectivity
        if config_validation["valid"]:
            connection_test = await self.config.test_connection()
            health_status["connectivity"] = connection_test
        
        # Get sync statistics
        if self.config.is_configured():
            async with SuiteCRMSyncEngine(self.config) as sync_engine:
                sync_stats = await sync_engine.get_sync_status()
                health_status["sync_stats"] = sync_stats
        
        # Determine overall health
        health_status["healthy"] = (
            config_validation["valid"] and 
            health_status.get("connectivity", {}).get("connected", False)
        )
        
        logger.info("SuiteCRM health check completed", healthy=health_status["healthy"])
        return health_status
        
    except Exception as e:
        logger.error("SuiteCRM health check failed", error=str(e))
        return {
            "healthy": False,
            "error": str(e),
            "timestamp": datetime.utcnow().isoformat()
        }


@celery.task(bind=True, base=SuiteCRMTask, name="suitecrm.cleanup_sync_logs")
async def cleanup_sync_logs_task(self, days_to_keep: int = 30):
    """Clean up old SuiteCRM sync logs."""
    try:
        async with SuiteCRMSyncEngine(suitecrm_config) as sync_engine:
            cleaned_count = await sync_engine.cleanup_old_sync_logs(days_to_keep)
        
        logger.info(f"Cleaned up {cleaned_count} old SuiteCRM sync logs")
        return {"cleaned_logs": cleaned_count}
        
    except Exception as e:
        logger.error("SuiteCRM sync log cleanup failed", error=str(e))
        raise


# Helper Functions

async def _find_suitecrm_lead_for_clinic(client: SuiteCRMClient, clinic: Clinic) -> Optional[Dict[str, Any]]:
    """Find existing SuiteCRM lead for a clinic."""
    try:
        # Search by email first
        if clinic.email:
            response = await client.get_records_by_field("Leads", "email1", clinic.email)
            if response.get("data"):
                return response["data"][0]
        
        # Search by phone
        if clinic.phone:
            response = await client.get_records_by_field("Leads", "phone_work", clinic.phone)
            if response.get("data"):
                return response["data"][0]
        
        return None
        
    except Exception as e:
        logger.warning(f"Error finding SuiteCRM lead for clinic {clinic.id}: {str(e)}")
        return None


# Periodic Task Scheduling (would be configured in celery beat)

@celery.task(bind=True, name="suitecrm.scheduled_sync")
async def scheduled_sync_task(self):
    """Scheduled synchronization task (called by celery beat)."""
    try:
        if not suitecrm_config.sync_config.enabled:
            logger.info("SuiteCRM sync is disabled, skipping scheduled sync")
            return {"status": "skipped", "reason": "sync disabled"}
        
        # Run incremental sync
        result = await incremental_sync_task.delay("bidirectional")
        
        logger.info("Scheduled SuiteCRM sync initiated")
        return {"status": "initiated", "task_id": result.id}
        
    except Exception as e:
        logger.error("Scheduled sync failed", error=str(e))
        raise