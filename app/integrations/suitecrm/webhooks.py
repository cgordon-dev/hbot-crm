"""
SuiteCRM Webhook Integration

Real-time webhook endpoints for SuiteCRM events with event processing,
routing, validation, security, and asynchronous handling via Celery.
"""

import asyncio
import hashlib
import hmac
import json
from datetime import datetime
from typing import Any, Dict, List, Optional
from enum import Enum

import structlog
from fastapi import HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import async_session_maker
from app.models.sync import CRMSyncLog, SyncStatus, SyncType
from .config import SuiteCRMConfig

logger = structlog.get_logger(__name__)


class WebhookEventType(str, Enum):
    """SuiteCRM webhook event types."""
    RECORD_CREATED = "record_created"
    RECORD_UPDATED = "record_updated"
    RECORD_DELETED = "record_deleted"
    RELATIONSHIP_CREATED = "relationship_created"
    RELATIONSHIP_DELETED = "relationship_deleted"


class WebhookModuleType(str, Enum):
    """SuiteCRM modules that can trigger webhooks."""
    LEADS = "Leads"
    ACCOUNTS = "Accounts"
    CONTACTS = "Contacts"
    OPPORTUNITIES = "Opportunities"
    ACTIVITIES = "Activities"


class WebhookValidationError(Exception):
    """Webhook validation error."""
    pass


class WebhookProcessingError(Exception):
    """Webhook processing error."""
    pass


class SuiteCRMWebhookHandler:
    """
    Handles incoming SuiteCRM webhooks for real-time synchronization.
    
    Features:
    - Event validation and security verification
    - Asynchronous event processing with Celery
    - Event routing based on module and action
    - Retry mechanisms for failed events
    - Event logging and monitoring
    - Duplicate event detection
    """
    
    def __init__(self, config: SuiteCRMConfig):
        self.config = config
        self._processed_events: Dict[str, datetime] = {}  # Simple in-memory dedup
    
    async def handle_webhook(
        self,
        request: Request,
        event_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Main webhook handler endpoint.
        
        Args:
            request: FastAPI request object
            event_data: Webhook event data
            
        Returns:
            Processing result
        """
        try:
            # Validate webhook security
            await self._validate_webhook_security(request, event_data)
            
            # Parse and validate event
            webhook_event = await self._parse_webhook_event(event_data)
            
            # Check for duplicate events
            if await self._is_duplicate_event(webhook_event):
                logger.info("Duplicate webhook event ignored", event_id=webhook_event.get("id"))
                return {"status": "ignored", "reason": "duplicate"}
            
            # Route event for processing
            result = await self._route_webhook_event(webhook_event)
            
            # Log successful processing
            await self._log_webhook_event(webhook_event, "success")
            
            return result
            
        except WebhookValidationError as e:
            logger.error("Webhook validation failed", error=str(e))
            await self._log_webhook_event(event_data, "validation_failed", str(e))
            raise HTTPException(status_code=400, detail=str(e))
        
        except WebhookProcessingError as e:
            logger.error("Webhook processing failed", error=str(e))
            await self._log_webhook_event(event_data, "processing_failed", str(e))
            raise HTTPException(status_code=500, detail=str(e))
        
        except Exception as e:
            logger.error("Webhook handling failed", error=str(e))
            await self._log_webhook_event(event_data, "error", str(e))
            raise HTTPException(status_code=500, detail="Internal server error")
    
    async def _validate_webhook_security(
        self,
        request: Request,
        event_data: Dict[str, Any]
    ) -> None:
        """Validate webhook security and authenticity."""
        try:
            # Check for required headers
            signature_header = request.headers.get("X-SuiteCRM-Signature")
            timestamp_header = request.headers.get("X-SuiteCRM-Timestamp")
            
            if not signature_header:
                raise WebhookValidationError("Missing signature header")
            
            if not timestamp_header:
                raise WebhookValidationError("Missing timestamp header")
            
            # Validate timestamp (prevent replay attacks)
            try:
                webhook_timestamp = int(timestamp_header)
                current_timestamp = int(datetime.utcnow().timestamp())
                
                # Allow 5 minute window
                if abs(current_timestamp - webhook_timestamp) > 300:
                    raise WebhookValidationError("Webhook timestamp too old")
                    
            except ValueError:
                raise WebhookValidationError("Invalid timestamp format")
            
            # Validate signature (if webhook secret is configured)
            webhook_secret = getattr(self.config.auth_config, 'webhook_secret', None)
            if webhook_secret:
                await self._validate_webhook_signature(
                    signature_header, event_data, webhook_secret, timestamp_header
                )
            
            # Validate source IP (if configured)
            client_ip = request.client.host
            allowed_ips = getattr(self.config, 'webhook_allowed_ips', [])
            if allowed_ips and client_ip not in allowed_ips:
                raise WebhookValidationError(f"IP {client_ip} not allowed")
            
        except WebhookValidationError:
            raise
        except Exception as e:
            raise WebhookValidationError(f"Security validation failed: {str(e)}")
    
    async def _validate_webhook_signature(
        self,
        signature: str,
        event_data: Dict[str, Any],
        secret: str,
        timestamp: str
    ) -> None:
        """Validate webhook HMAC signature."""
        try:
            # Create signature payload
            payload = f"{timestamp}.{json.dumps(event_data, separators=(',', ':'), sort_keys=True)}"
            
            # Calculate expected signature
            expected_signature = hmac.new(
                secret.encode('utf-8'),
                payload.encode('utf-8'),
                hashlib.sha256
            ).hexdigest()
            
            # Compare signatures
            if not hmac.compare_digest(f"sha256={expected_signature}", signature):
                raise WebhookValidationError("Invalid webhook signature")
                
        except Exception as e:
            raise WebhookValidationError(f"Signature validation failed: {str(e)}")
    
    async def _parse_webhook_event(self, event_data: Dict[str, Any]) -> Dict[str, Any]:
        """Parse and validate webhook event data."""
        try:
            # Extract required fields
            event_id = event_data.get("id")
            event_type = event_data.get("event_type")
            module = event_data.get("module")
            record_id = event_data.get("record_id")
            timestamp = event_data.get("timestamp")
            
            # Validate required fields
            if not event_id:
                raise WebhookValidationError("Missing event ID")
            
            if not event_type:
                raise WebhookValidationError("Missing event type")
            
            if not module:
                raise WebhookValidationError("Missing module")
            
            if not record_id:
                raise WebhookValidationError("Missing record ID")
            
            # Validate event type
            try:
                WebhookEventType(event_type)
            except ValueError:
                raise WebhookValidationError(f"Invalid event type: {event_type}")
            
            # Validate module
            try:
                WebhookModuleType(module)
            except ValueError:
                # Log warning but don't fail - might be a module we don't handle
                logger.warning(f"Unknown module in webhook: {module}")
            
            # Parse timestamp
            event_timestamp = None
            if timestamp:
                try:
                    event_timestamp = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
                except ValueError:
                    logger.warning(f"Invalid timestamp format: {timestamp}")
            
            # Return normalized event
            return {
                "id": event_id,
                "event_type": event_type,
                "module": module,
                "record_id": record_id,
                "timestamp": event_timestamp or datetime.utcnow(),
                "data": event_data.get("data", {}),
                "old_data": event_data.get("old_data", {}),
                "raw_event": event_data
            }
            
        except WebhookValidationError:
            raise
        except Exception as e:
            raise WebhookValidationError(f"Event parsing failed: {str(e)}")
    
    async def _is_duplicate_event(self, webhook_event: Dict[str, Any]) -> bool:
        """Check if this webhook event has already been processed."""
        event_id = webhook_event.get("id")
        event_timestamp = webhook_event.get("timestamp")
        
        if not event_id:
            return False
        
        # Check in-memory cache first
        if event_id in self._processed_events:
            cached_timestamp = self._processed_events[event_id]
            # Consider duplicate if within 1 hour
            if abs((event_timestamp - cached_timestamp).total_seconds()) < 3600:
                return True
        
        # Check database for recent events
        try:
            async with async_session_maker() as session:
                # Look for recent sync logs with same event ID
                # This is a simplified check - in production you might want a dedicated webhook log table
                pass
        except Exception as e:
            logger.warning(f"Failed to check duplicate events in database: {str(e)}")
        
        # Store in cache
        self._processed_events[event_id] = event_timestamp
        
        # Clean old entries from cache
        cutoff_time = datetime.utcnow().timestamp() - 3600  # 1 hour ago
        self._processed_events = {
            k: v for k, v in self._processed_events.items()
            if v.timestamp() > cutoff_time
        }
        
        return False
    
    async def _route_webhook_event(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Route webhook event to appropriate handler."""
        event_type = webhook_event["event_type"]
        module = webhook_event["module"]
        
        try:
            # Route based on module and event type
            if module == WebhookModuleType.LEADS.value:
                return await self._handle_lead_event(webhook_event)
            elif module == WebhookModuleType.ACCOUNTS.value:
                return await self._handle_account_event(webhook_event)
            elif module == WebhookModuleType.CONTACTS.value:
                return await self._handle_contact_event(webhook_event)
            elif module == WebhookModuleType.OPPORTUNITIES.value:
                return await self._handle_opportunity_event(webhook_event)
            elif module == WebhookModuleType.ACTIVITIES.value:
                return await self._handle_activity_event(webhook_event)
            else:
                logger.info(f"Unhandled webhook module: {module}")
                return {"status": "ignored", "reason": f"module {module} not handled"}
        
        except Exception as e:
            raise WebhookProcessingError(f"Event routing failed: {str(e)}")
    
    # Module-specific event handlers
    
    async def _handle_lead_event(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle lead-related webhook events."""
        event_type = webhook_event["event_type"]
        record_id = webhook_event["record_id"]
        
        try:
            if event_type == WebhookEventType.RECORD_CREATED.value:
                return await self._handle_lead_created(webhook_event)
            elif event_type == WebhookEventType.RECORD_UPDATED.value:
                return await self._handle_lead_updated(webhook_event)
            elif event_type == WebhookEventType.RECORD_DELETED.value:
                return await self._handle_lead_deleted(webhook_event)
            else:
                return {"status": "ignored", "reason": f"lead event {event_type} not handled"}
                
        except Exception as e:
            logger.error(f"Lead event handling failed: {str(e)}", record_id=record_id)
            raise
    
    async def _handle_lead_created(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle lead creation from SuiteCRM."""
        record_id = webhook_event["record_id"]
        
        # Check if this lead was created by ClinicLead to avoid circular sync
        lead_data = webhook_event.get("data", {})
        custom_fields = self.config.field_mapping.custom_fields
        data_source = lead_data.get(custom_fields.get("data_source", ""), "")
        
        if "ClinicLead" in data_source:
            logger.info("Ignoring lead created by ClinicLead", record_id=record_id)
            return {"status": "ignored", "reason": "created by ClinicLead"}
        
        # Queue for processing via Celery
        try:
            from app.tasks.integrations.suitecrm import process_suitecrm_webhook
            process_suitecrm_webhook.delay("lead_created", webhook_event)
            
            logger.info("Queued lead creation for processing", record_id=record_id)
            return {"status": "queued", "event": "lead_created"}
            
        except Exception as e:
            logger.error(f"Failed to queue lead creation: {str(e)}")
            raise WebhookProcessingError(f"Failed to queue processing: {str(e)}")
    
    async def _handle_lead_updated(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle lead update from SuiteCRM."""
        record_id = webhook_event["record_id"]
        
        # Check for significant changes that require sync
        data = webhook_event.get("data", {})
        old_data = webhook_event.get("old_data", {})
        
        significant_fields = {
            "status", "assigned_user_id", "email1", "phone_work", 
            "primary_address_street", "primary_address_city", "primary_address_state"
        }
        
        has_significant_changes = any(
            data.get(field) != old_data.get(field) for field in significant_fields
        )
        
        if not has_significant_changes:
            logger.info("Lead update has no significant changes", record_id=record_id)
            return {"status": "ignored", "reason": "no significant changes"}
        
        # Queue for processing
        try:
            from app.tasks.integrations.suitecrm import process_suitecrm_webhook
            process_suitecrm_webhook.delay("lead_updated", webhook_event)
            
            logger.info("Queued lead update for processing", record_id=record_id)
            return {"status": "queued", "event": "lead_updated"}
            
        except Exception as e:
            logger.error(f"Failed to queue lead update: {str(e)}")
            raise WebhookProcessingError(f"Failed to queue processing: {str(e)}")
    
    async def _handle_lead_deleted(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle lead deletion from SuiteCRM."""
        record_id = webhook_event["record_id"]
        
        # Queue for processing
        try:
            from app.tasks.integrations.suitecrm import process_suitecrm_webhook
            process_suitecrm_webhook.delay("lead_deleted", webhook_event)
            
            logger.info("Queued lead deletion for processing", record_id=record_id)
            return {"status": "queued", "event": "lead_deleted"}
            
        except Exception as e:
            logger.error(f"Failed to queue lead deletion: {str(e)}")
            raise WebhookProcessingError(f"Failed to queue processing: {str(e)}")
    
    async def _handle_account_event(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle account-related webhook events."""
        event_type = webhook_event["event_type"]
        
        # Queue for processing
        try:
            from app.tasks.integrations.suitecrm import process_suitecrm_webhook
            process_suitecrm_webhook.delay(f"account_{event_type.replace('record_', '')}", webhook_event)
            
            return {"status": "queued", "event": f"account_{event_type}"}
            
        except Exception as e:
            logger.error(f"Failed to queue account event: {str(e)}")
            raise WebhookProcessingError(f"Failed to queue processing: {str(e)}")
    
    async def _handle_contact_event(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle contact-related webhook events."""
        event_type = webhook_event["event_type"]
        
        # Queue for processing
        try:
            from app.tasks.integrations.suitecrm import process_suitecrm_webhook
            process_suitecrm_webhook.delay(f"contact_{event_type.replace('record_', '')}", webhook_event)
            
            return {"status": "queued", "event": f"contact_{event_type}"}
            
        except Exception as e:
            logger.error(f"Failed to queue contact event: {str(e)}")
            raise WebhookProcessingError(f"Failed to queue processing: {str(e)}")
    
    async def _handle_opportunity_event(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle opportunity-related webhook events."""
        # For now, just log opportunities - not directly syncing to ClinicLead
        logger.info("Opportunity webhook received", event=webhook_event)
        return {"status": "logged", "event": "opportunity"}
    
    async def _handle_activity_event(self, webhook_event: Dict[str, Any]) -> Dict[str, Any]:
        """Handle activity-related webhook events."""
        # For now, just log activities - not directly syncing to ClinicLead
        logger.info("Activity webhook received", event=webhook_event)
        return {"status": "logged", "event": "activity"}
    
    async def _log_webhook_event(
        self,
        event_data: Dict[str, Any],
        status: str,
        error_message: Optional[str] = None
    ) -> None:
        """Log webhook event for monitoring and debugging."""
        try:
            # In a production system, you might want a dedicated webhook log table
            # For now, we'll use the existing sync log structure
            
            record_id = event_data.get("record_id")
            if not record_id:
                return
            
            # Try to find associated clinic
            clinic_id = None
            # This would require lookup logic based on SuiteCRM record
            
            async with async_session_maker() as session:
                sync_log = CRMSyncLog(
                    clinic_id=clinic_id or 0,  # Use 0 as placeholder for webhook logs
                    sync_type=SyncType.UPDATE.value,
                    crm_id=record_id,
                    sync_status=SyncStatus.SUCCESS.value if status == "success" else SyncStatus.FAILED.value,
                    error_message=error_message,
                    sync_data={
                        "webhook_event": True,
                        "event_type": event_data.get("event_type"),
                        "module": event_data.get("module"),
                        "status": status,
                        "timestamp": datetime.utcnow().isoformat()
                    }
                )
                
                session.add(sync_log)
                await session.commit()
                
        except Exception as e:
            logger.error(f"Failed to log webhook event: {str(e)}")
    
    # Health and Monitoring
    
    async def health_check(self) -> Dict[str, Any]:
        """Health check for webhook service."""
        return {
            "status": "healthy",
            "webhook_config": {
                "security_enabled": hasattr(self.config.auth_config, 'webhook_secret'),
                "modules_handled": [module.value for module in WebhookModuleType],
                "events_handled": [event.value for event in WebhookEventType]
            },
            "processed_events_cache_size": len(self._processed_events),
            "timestamp": datetime.utcnow().isoformat()
        }
    
    async def get_webhook_stats(self, hours: int = 24) -> Dict[str, Any]:
        """Get webhook processing statistics."""
        try:
            cutoff_time = datetime.utcnow() - timedelta(hours=hours)
            
            async with async_session_maker() as session:
                # Get webhook-related sync logs from the last N hours
                # This is a simplified query - in production you'd have a dedicated webhook log table
                stats = {
                    "time_period_hours": hours,
                    "total_webhooks": 0,
                    "successful_webhooks": 0,
                    "failed_webhooks": 0,
                    "by_module": {},
                    "by_event_type": {},
                    "recent_errors": []
                }
                
                return stats
                
        except Exception as e:
            logger.error(f"Failed to get webhook stats: {str(e)}")
            return {"error": str(e)}


# Factory function for easy instantiation

def create_webhook_handler(config: SuiteCRMConfig) -> SuiteCRMWebhookHandler:
    """Create a SuiteCRM webhook handler."""
    return SuiteCRMWebhookHandler(config)