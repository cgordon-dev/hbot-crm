"""
Lead Event Types and Handlers

Lead-specific event types, handlers, and real-time update notifications
for scoring changes, status updates, activity tracking, and HBOT scoring.
"""

import time
from enum import Enum
from typing import Any, Dict, List, Optional, Set
from dataclasses import dataclass

from app.core.logging import get_logger
from app.models.lead import Lead
from .event_broadcaster import EventCategory, EventPriority, event_broadcaster


logger = get_logger(__name__)


class LeadEventTypes(str, Enum):
    """Lead-specific event types."""
    
    # Core lead events
    LEAD_CREATED = "lead_created"
    LEAD_UPDATED = "lead_updated"
    LEAD_DELETED = "lead_deleted"
    LEAD_ASSIGNED = "lead_assigned"
    LEAD_UNASSIGNED = "lead_unassigned"
    
    # Status and lifecycle events
    STATUS_CHANGED = "lead_status_changed"
    STAGE_CHANGED = "lead_stage_changed"
    PRIORITY_CHANGED = "lead_priority_changed"
    
    # Scoring events
    SCORE_UPDATED = "lead_score_updated"
    HBOT_SCORE_UPDATED = "hbot_score_updated"
    TIER_CHANGED = "lead_tier_changed"
    CONVERSION_PROBABILITY_UPDATED = "conversion_probability_updated"
    
    # Activity events
    ACTIVITY_ADDED = "lead_activity_added"
    NOTE_ADDED = "lead_note_added"
    TASK_CREATED = "lead_task_created"
    TASK_COMPLETED = "lead_task_completed"
    EMAIL_SENT = "lead_email_sent"
    CALL_LOGGED = "lead_call_logged"
    
    # Interaction events
    EMAIL_OPENED = "lead_email_opened"
    EMAIL_CLICKED = "lead_email_clicked"
    WEBSITE_VISIT = "lead_website_visit"
    FORM_SUBMITTED = "lead_form_submitted"
    
    # Data enrichment events
    DATA_ENRICHED = "lead_data_enriched"
    GEOCODED = "lead_geocoded"
    VALIDATION_COMPLETED = "lead_validation_completed"
    DUPLICATE_DETECTED = "lead_duplicate_detected"
    
    # Bulk operation events
    BULK_IMPORT_STARTED = "leads_bulk_import_started"
    BULK_IMPORT_PROGRESS = "leads_bulk_import_progress"
    BULK_IMPORT_COMPLETED = "leads_bulk_import_completed"
    BULK_UPDATE_STARTED = "leads_bulk_update_started"
    BULK_UPDATE_PROGRESS = "leads_bulk_update_progress"
    BULK_UPDATE_COMPLETED = "leads_bulk_update_completed"
    
    # SuiteCRM sync events
    SUITECRM_SYNC_STARTED = "lead_suitecrm_sync_started"
    SUITECRM_SYNC_COMPLETED = "lead_suitecrm_sync_completed"
    SUITECRM_SYNC_FAILED = "lead_suitecrm_sync_failed"


@dataclass
class LeadEventData:
    """Base class for lead event data."""
    lead_id: str
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()


@dataclass
class LeadCreatedData(LeadEventData):
    """Data for lead creation events."""
    lead_data: Dict[str, Any]
    source: str
    user_id: Optional[str] = None


@dataclass 
class LeadUpdatedData(LeadEventData):
    """Data for lead update events."""
    changes: Dict[str, Dict[str, Any]]  # field -> {old: value, new: value}
    user_id: Optional[str] = None


@dataclass
class LeadStatusChangedData(LeadEventData):
    """Data for lead status change events."""
    old_status: str
    new_status: str
    reason: Optional[str] = None
    user_id: Optional[str] = None


@dataclass
class LeadScoreUpdatedData(LeadEventData):
    """Data for lead score update events."""
    old_score: Optional[float]
    new_score: float
    score_breakdown: Dict[str, Any]
    score_type: str = "composite"  # composite, hbot, conversion_probability


@dataclass
class LeadActivityData(LeadEventData):
    """Data for lead activity events."""
    activity_type: str
    activity_data: Dict[str, Any]
    user_id: Optional[str] = None


@dataclass
class BulkOperationData:
    """Data for bulk operation events."""
    operation_id: str
    operation_type: str
    total_records: int
    processed_records: int = 0
    failed_records: int = 0
    progress_percentage: float = 0.0
    status: str = "started"  # started, in_progress, completed, failed
    error_summary: Optional[List[str]] = None
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()


class LeadEventHandler:
    """
    Lead event handler for publishing real-time lead updates.
    
    Features:
    - Lead lifecycle event publishing
    - HBOT scoring update notifications
    - Activity tracking and notifications
    - Bulk operation progress updates
    - SuiteCRM synchronization events
    - User-specific event targeting
    """
    
    def __init__(self):
        self.logger = get_logger(f"{__name__}.LeadEventHandler")
    
    async def publish_lead_created(
        self,
        lead: Lead,
        source: str,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish lead creation event.
        
        Args:
            lead: Created lead instance
            source: Data source (e.g., 'manual', 'import', 'api')
            user_id: Optional user who created the lead
            
        Returns:
            str: Event ID
        """
        event_data = LeadCreatedData(
            lead_id=str(lead.id),
            lead_data={
                "name": getattr(lead, 'name', ''),
                "email": getattr(lead, 'email', ''),
                "phone": getattr(lead, 'phone', ''),
                "status": getattr(lead, 'status', ''),
                "hbot_score": getattr(lead, 'hbot_score', None),
                "tier": getattr(lead, 'tier', ''),
                "created_at": getattr(lead, 'created_at', time.time())
            },
            source=source,
            user_id=user_id
        )
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.LEAD_CREATED,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.NORMAL,
            user_id=user_id
        )
    
    async def publish_lead_updated(
        self,
        lead_id: str,
        changes: Dict[str, Dict[str, Any]],
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish lead update event.
        
        Args:
            lead_id: Lead ID
            changes: Field changes in format {field: {old: value, new: value}}
            user_id: Optional user who made the update
            
        Returns:
            str: Event ID
        """
        event_data = LeadUpdatedData(
            lead_id=lead_id,
            changes=changes,
            user_id=user_id
        )
        
        # Determine priority based on changes
        priority = EventPriority.NORMAL
        critical_fields = {"status", "tier", "hbot_score", "assigned_to"}
        if any(field in critical_fields for field in changes.keys()):
            priority = EventPriority.HIGH
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.LEAD_UPDATED,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=priority,
            user_id=user_id
        )
    
    async def publish_status_changed(
        self,
        lead_id: str,
        old_status: str,
        new_status: str,
        reason: Optional[str] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish lead status change event.
        
        Args:
            lead_id: Lead ID
            old_status: Previous status
            new_status: New status
            reason: Optional reason for status change
            user_id: Optional user who changed the status
            
        Returns:
            str: Event ID
        """
        event_data = LeadStatusChangedData(
            lead_id=lead_id,
            old_status=old_status,
            new_status=new_status,
            reason=reason,
            user_id=user_id
        )
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.STATUS_CHANGED,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.HIGH,
            user_id=user_id
        )
    
    async def publish_score_updated(
        self,
        lead_id: str,
        old_score: Optional[float],
        new_score: float,
        score_breakdown: Dict[str, Any],
        score_type: str = "composite",
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish lead score update event.
        
        Args:
            lead_id: Lead ID
            old_score: Previous score
            new_score: New score
            score_breakdown: Detailed score breakdown
            score_type: Type of score (composite, hbot, conversion_probability)
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        event_data = LeadScoreUpdatedData(
            lead_id=lead_id,
            old_score=old_score,
            new_score=new_score,
            score_breakdown=score_breakdown,
            score_type=score_type
        )
        
        # Use specific event type for HBOT scores
        event_type = LeadEventTypes.HBOT_SCORE_UPDATED if score_type == "hbot" else LeadEventTypes.SCORE_UPDATED
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.HIGH,
            user_id=user_id
        )
    
    async def publish_tier_changed(
        self,
        lead_id: str,
        old_tier: str,
        new_tier: str,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish lead tier change event.
        
        Args:
            lead_id: Lead ID
            old_tier: Previous tier
            new_tier: New tier
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        event_data = {
            "lead_id": lead_id,
            "old_tier": old_tier,
            "new_tier": new_tier,
            "timestamp": time.time()
        }
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.TIER_CHANGED,
            category=EventCategory.LEAD,
            data=event_data,
            priority=EventPriority.HIGH,
            user_id=user_id
        )
    
    async def publish_activity_added(
        self,
        lead_id: str,
        activity_type: str,
        activity_data: Dict[str, Any],
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish lead activity event.
        
        Args:
            lead_id: Lead ID
            activity_type: Type of activity (note, call, email, etc.)
            activity_data: Activity details
            user_id: Optional user who created the activity
            
        Returns:
            str: Event ID
        """
        event_data = LeadActivityData(
            lead_id=lead_id,
            activity_type=activity_type,
            activity_data=activity_data,
            user_id=user_id
        )
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.ACTIVITY_ADDED,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.NORMAL,
            user_id=user_id
        )
    
    async def publish_lead_assigned(
        self,
        lead_id: str,
        assigned_to: str,
        assigned_by: Optional[str] = None
    ) -> str:
        """
        Publish lead assignment event.
        
        Args:
            lead_id: Lead ID
            assigned_to: User ID lead was assigned to
            assigned_by: Optional user ID who made the assignment
            
        Returns:
            str: Event ID
        """
        event_data = {
            "lead_id": lead_id,
            "assigned_to": assigned_to,
            "assigned_by": assigned_by,
            "timestamp": time.time()
        }
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.LEAD_ASSIGNED,
            category=EventCategory.LEAD,
            data=event_data,
            priority=EventPriority.HIGH,
            user_id=assigned_to  # Notify the assignee
        )
    
    async def publish_bulk_operation_started(
        self,
        operation_id: str,
        operation_type: str,
        total_records: int,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish bulk operation started event.
        
        Args:
            operation_id: Unique operation identifier
            operation_type: Type of operation (import, update, delete)
            total_records: Total number of records to process
            user_id: Optional user who started the operation
            
        Returns:
            str: Event ID
        """
        event_data = BulkOperationData(
            operation_id=operation_id,
            operation_type=operation_type,
            total_records=total_records,
            status="started"
        )
        
        event_type = (LeadEventTypes.BULK_IMPORT_STARTED 
                     if operation_type == "import" 
                     else LeadEventTypes.BULK_UPDATE_STARTED)
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.NORMAL,
            user_id=user_id
        )
    
    async def publish_bulk_operation_progress(
        self,
        operation_id: str,
        operation_type: str,
        total_records: int,
        processed_records: int,
        failed_records: int = 0,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish bulk operation progress event.
        
        Args:
            operation_id: Unique operation identifier
            operation_type: Type of operation
            total_records: Total number of records
            processed_records: Number of processed records
            failed_records: Number of failed records
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        progress_percentage = (processed_records / total_records * 100) if total_records > 0 else 0
        
        event_data = BulkOperationData(
            operation_id=operation_id,
            operation_type=operation_type,
            total_records=total_records,
            processed_records=processed_records,
            failed_records=failed_records,
            progress_percentage=progress_percentage,
            status="in_progress"
        )
        
        event_type = (LeadEventTypes.BULK_IMPORT_PROGRESS 
                     if operation_type == "import" 
                     else LeadEventTypes.BULK_UPDATE_PROGRESS)
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.NORMAL,
            user_id=user_id,
            ttl_seconds=300  # Progress events expire after 5 minutes
        )
    
    async def publish_bulk_operation_completed(
        self,
        operation_id: str,
        operation_type: str,
        total_records: int,
        processed_records: int,
        failed_records: int = 0,
        error_summary: Optional[List[str]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish bulk operation completed event.
        
        Args:
            operation_id: Unique operation identifier
            operation_type: Type of operation
            total_records: Total number of records
            processed_records: Number of successfully processed records
            failed_records: Number of failed records
            error_summary: Optional list of error messages
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        event_data = BulkOperationData(
            operation_id=operation_id,
            operation_type=operation_type,
            total_records=total_records,
            processed_records=processed_records,
            failed_records=failed_records,
            progress_percentage=100.0,
            status="completed" if failed_records == 0 else "completed_with_errors",
            error_summary=error_summary
        )
        
        event_type = (LeadEventTypes.BULK_IMPORT_COMPLETED 
                     if operation_type == "import" 
                     else LeadEventTypes.BULK_UPDATE_COMPLETED)
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.LEAD,
            data=event_data.__dict__,
            priority=EventPriority.HIGH,
            user_id=user_id
        )
    
    async def publish_suitecrm_sync_event(
        self,
        lead_id: str,
        event_type: LeadEventTypes,
        sync_data: Dict[str, Any],
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish SuiteCRM sync event.
        
        Args:
            lead_id: Lead ID
            event_type: Sync event type
            sync_data: Synchronization details
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        event_data = {
            "lead_id": lead_id,
            "sync_data": sync_data,
            "timestamp": time.time()
        }
        
        priority = EventPriority.NORMAL
        if event_type == LeadEventTypes.SUITECRM_SYNC_FAILED:
            priority = EventPriority.HIGH
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.SUITECRM,
            data=event_data,
            priority=priority,
            user_id=user_id
        )
    
    async def publish_data_enrichment_event(
        self,
        lead_id: str,
        enrichment_type: str,
        enriched_data: Dict[str, Any],
        source: str,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish data enrichment event.
        
        Args:
            lead_id: Lead ID
            enrichment_type: Type of enrichment (geocoding, validation, etc.)
            enriched_data: Enriched data details
            source: Data source for enrichment
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        event_data = {
            "lead_id": lead_id,
            "enrichment_type": enrichment_type,
            "enriched_data": enriched_data,
            "source": source,
            "timestamp": time.time()
        }
        
        return await event_broadcaster.publish_event(
            event_type=LeadEventTypes.DATA_ENRICHED,
            category=EventCategory.LEAD,
            data=event_data,
            priority=EventPriority.NORMAL,
            user_id=user_id
        )


# Global lead event handler instance
lead_event_handler = LeadEventHandler()