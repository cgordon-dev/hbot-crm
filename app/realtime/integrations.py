"""
Real-time Integration Layer

Integration layer for ETL pipeline events, SuiteCRM sync triggers,
database change detection, Celery task notifications, and external API
status updates with the real-time event system.
"""

import asyncio
import time
from typing import Any, Dict, List, Optional, Set
from contextlib import asynccontextmanager

from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.pool import Pool

from app.core.config import settings
from app.core.logging import get_logger
from app.models.lead import Lead
from app.models.etl import ETLRun, ETLStage
from app.models.sync import SuiteCRMSyncRecord
from .event_broadcaster import EventCategory, EventPriority, event_broadcaster
from .lead_events import lead_event_handler, LeadEventTypes
from .dashboard_events import dashboard_event_handler, DashboardEventTypes


logger = get_logger(__name__)


class DatabaseChangeDetector:
    """
    Database change detector for triggering real-time events.
    
    Uses SQLAlchemy events to detect changes to models and
    automatically publish real-time events.
    """
    
    def __init__(self):
        self.is_enabled = getattr(settings, 'SSE_DATABASE_EVENTS_ENABLED', True)
        self.tracked_models = {Lead, ETLRun, ETLStage, SuiteCRMSyncRecord}
        self.change_buffer = {}
        self.flush_interval = 1.0  # Batch changes for 1 second
        self.background_task = None
        
        if self.is_enabled:
            self.setup_event_listeners()
            logger.info("Database change detector initialized")
    
    def setup_event_listeners(self):
        """Setup SQLAlchemy event listeners."""
        # Listen to after_insert events
        for model in self.tracked_models:
            event.listen(model, 'after_insert', self._handle_insert)
            event.listen(model, 'after_update', self._handle_update)
            event.listen(model, 'after_delete', self._handle_delete)
        
        # Listen to session events for batching
        from app.db.session import SessionLocal
        event.listen(SessionLocal, 'after_commit', self._handle_commit)
        event.listen(SessionLocal, 'after_rollback', self._handle_rollback)
    
    def _handle_insert(self, mapper, connection, target):
        """Handle model insertion."""
        if not self.is_enabled:
            return
            
        model_name = target.__class__.__name__
        record_id = getattr(target, 'id', None)
        
        if not record_id:
            return
        
        self._buffer_change('insert', model_name, record_id, target)
    
    def _handle_update(self, mapper, connection, target):
        """Handle model update."""
        if not self.is_enabled:
            return
            
        model_name = target.__class__.__name__
        record_id = getattr(target, 'id', None)
        
        if not record_id:
            return
        
        # Get changed fields
        changes = {}
        history = {}
        
        for attr in mapper.attrs:
            hist = getattr(target, f'_{attr.key}_history', None)
            if hist and hist.has_changes():
                old_value = hist.deleted[0] if hist.deleted else None
                new_value = hist.added[0] if hist.added else getattr(target, attr.key, None)
                changes[attr.key] = {'old': old_value, 'new': new_value}
        
        if changes:
            self._buffer_change('update', model_name, record_id, target, changes)
    
    def _handle_delete(self, mapper, connection, target):
        """Handle model deletion."""
        if not self.is_enabled:
            return
            
        model_name = target.__class__.__name__
        record_id = getattr(target, 'id', None)
        
        if not record_id:
            return
        
        self._buffer_change('delete', model_name, record_id, target)
    
    def _buffer_change(self, operation: str, model_name: str, record_id: Any, target: Any, changes: Optional[Dict] = None):
        """Buffer database change for batch processing."""
        change_key = f"{model_name}:{record_id}"
        
        self.change_buffer[change_key] = {
            'operation': operation,
            'model_name': model_name,
            'record_id': record_id,
            'target': target,
            'changes': changes,
            'timestamp': time.time()
        }
    
    def _handle_commit(self, session):
        """Handle session commit - process buffered changes."""
        if not self.change_buffer:
            return
        
        # Process all buffered changes
        asyncio.create_task(self._process_buffered_changes())
    
    def _handle_rollback(self, session):
        """Handle session rollback - clear buffered changes."""
        self.change_buffer.clear()
    
    async def _process_buffered_changes(self):
        """Process buffered database changes."""
        if not self.change_buffer:
            return
        
        changes = dict(self.change_buffer)
        self.change_buffer.clear()
        
        for change_key, change_data in changes.items():
            try:
                await self._process_model_change(change_data)
            except Exception as e:
                logger.error("Error processing database change",
                           change_key=change_key,
                           error=str(e))
    
    async def _process_model_change(self, change_data: Dict[str, Any]):
        """Process individual model change."""
        operation = change_data['operation']
        model_name = change_data['model_name']
        record_id = change_data['record_id']
        target = change_data['target']
        changes = change_data.get('changes', {})
        
        # Handle Lead model changes
        if model_name == 'Lead':
            await self._handle_lead_change(operation, record_id, target, changes)
        
        # Handle ETL model changes
        elif model_name in ['ETLRun', 'ETLStage']:
            await self._handle_etl_change(operation, model_name, record_id, target, changes)
        
        # Handle SuiteCRM sync changes
        elif model_name == 'SuiteCRMSyncRecord':
            await self._handle_sync_change(operation, record_id, target, changes)
    
    async def _handle_lead_change(self, operation: str, record_id: Any, target: Any, changes: Dict[str, Any]):
        """Handle Lead model changes."""
        lead_id = str(record_id)
        
        if operation == 'insert':
            await lead_event_handler.publish_lead_created(
                lead=target,
                source='database',
                user_id=getattr(target, 'created_by', None)
            )
        
        elif operation == 'update' and changes:
            await lead_event_handler.publish_lead_updated(
                lead_id=lead_id,
                changes=changes,
                user_id=getattr(target, 'updated_by', None)
            )
            
            # Handle specific field changes
            if 'status' in changes:
                await lead_event_handler.publish_status_changed(
                    lead_id=lead_id,
                    old_status=changes['status']['old'],
                    new_status=changes['status']['new'],
                    user_id=getattr(target, 'updated_by', None)
                )
            
            if 'hbot_score' in changes:
                await lead_event_handler.publish_score_updated(
                    lead_id=lead_id,
                    old_score=changes['hbot_score']['old'],
                    new_score=changes['hbot_score']['new'],
                    score_breakdown=getattr(target, 'score_breakdown', {}),
                    score_type='hbot',
                    user_id=getattr(target, 'updated_by', None)
                )
            
            if 'tier' in changes:
                await lead_event_handler.publish_tier_changed(
                    lead_id=lead_id,
                    old_tier=changes['tier']['old'],
                    new_tier=changes['tier']['new'],
                    user_id=getattr(target, 'updated_by', None)
                )
        
        elif operation == 'delete':
            await event_broadcaster.publish_event(
                event_type=LeadEventTypes.LEAD_DELETED,
                category=EventCategory.LEAD,
                data={
                    'lead_id': lead_id,
                    'deleted_at': time.time()
                },
                priority=EventPriority.NORMAL
            )
    
    async def _handle_etl_change(self, operation: str, model_name: str, record_id: Any, target: Any, changes: Dict[str, Any]):
        """Handle ETL model changes."""
        if model_name == 'ETLRun' and operation in ['insert', 'update']:
            pipeline_id = str(getattr(target, 'pipeline_id', record_id))
            pipeline_name = getattr(target, 'pipeline_name', 'Unknown Pipeline')
            status = getattr(target, 'status', 'unknown')
            
            if operation == 'insert' or (changes and 'status' in changes):
                if status == 'running':
                    await dashboard_event_handler.publish_etl_progress(
                        pipeline_id=pipeline_id,
                        pipeline_name=pipeline_name,
                        stage='Starting',
                        total_stages=getattr(target, 'total_stages', 1),
                        current_stage=0,
                        records_processed=0,
                        total_records=getattr(target, 'total_records', 0),
                        status='started'
                    )
                elif status in ['completed', 'failed']:
                    await dashboard_event_handler.publish_etl_progress(
                        pipeline_id=pipeline_id,
                        pipeline_name=pipeline_name,
                        stage='Finished',
                        total_stages=getattr(target, 'total_stages', 1),
                        current_stage=getattr(target, 'total_stages', 1),
                        records_processed=getattr(target, 'records_processed', 0),
                        total_records=getattr(target, 'total_records', 0),
                        status=status,
                        error_count=getattr(target, 'error_count', 0)
                    )
        
        elif model_name == 'ETLStage' and operation in ['insert', 'update']:
            if changes and 'status' in changes:
                stage_name = getattr(target, 'stage_name', 'Unknown Stage')
                status = changes['status']['new']
                
                if status == 'completed':
                    await event_broadcaster.publish_event(
                        event_type=DashboardEventTypes.ETL_STAGE_COMPLETED,
                        category=EventCategory.ETL,
                        data={
                            'stage_name': stage_name,
                            'records_processed': getattr(target, 'records_processed', 0),
                            'duration': getattr(target, 'duration_seconds', 0),
                            'timestamp': time.time()
                        },
                        priority=EventPriority.NORMAL
                    )
    
    async def _handle_sync_change(self, operation: str, record_id: Any, target: Any, changes: Dict[str, Any]):
        """Handle SuiteCRM sync record changes."""
        if operation in ['insert', 'update']:
            sync_type = getattr(target, 'entity_type', 'unknown')
            status = getattr(target, 'status', 'unknown')
            entity_id = getattr(target, 'entity_id', None)
            
            if operation == 'insert' or (changes and 'status' in changes):
                if status == 'syncing':
                    event_type = DashboardEventTypes.SUITECRM_SYNC_STATUS
                elif status == 'completed':
                    event_type = DashboardEventTypes.SUITECRM_SYNC_STATUS
                elif status == 'failed':
                    event_type = DashboardEventTypes.SUITECRM_ERROR
                else:
                    return
                
                await dashboard_event_handler.publish_suitecrm_sync_status(
                    sync_type=sync_type,
                    status=status,
                    records_synced=1 if status == 'completed' else 0,
                    total_records=1,
                    error_count=1 if status == 'failed' else 0,
                    sync_details={
                        'entity_id': entity_id,
                        'sync_record_id': str(record_id),
                        'error_message': getattr(target, 'error_message', None) if status == 'failed' else None
                    }
                )


class CeleryTaskEventIntegration:
    """
    Integration with Celery tasks for progress notifications.
    
    Provides methods to publish task progress events and integrate
    with the existing Celery task infrastructure.
    """
    
    def __init__(self):
        self.logger = get_logger(f"{__name__}.CeleryTaskEventIntegration")
    
    async def publish_task_started(
        self,
        task_id: str,
        task_name: str,
        task_args: Optional[Dict[str, Any]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish task started event.
        
        Args:
            task_id: Celery task ID
            task_name: Human-readable task name
            task_args: Optional task arguments
            user_id: Optional user who initiated the task
            
        Returns:
            str: Event ID
        """
        return await event_broadcaster.publish_event(
            event_type="task_started",
            category=EventCategory.SYSTEM,
            data={
                'task_id': task_id,
                'task_name': task_name,
                'task_args': task_args or {},
                'started_at': time.time()
            },
            priority=EventPriority.NORMAL,
            user_id=user_id
        )
    
    async def publish_task_progress(
        self,
        task_id: str,
        task_name: str,
        current: int,
        total: int,
        status: str = "in_progress",
        message: Optional[str] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish task progress event.
        
        Args:
            task_id: Celery task ID
            task_name: Human-readable task name
            current: Current progress count
            total: Total items to process
            status: Task status
            message: Optional status message
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        progress_percentage = (current / total * 100) if total > 0 else 0
        
        return await event_broadcaster.publish_event(
            event_type="task_progress",
            category=EventCategory.SYSTEM,
            data={
                'task_id': task_id,
                'task_name': task_name,
                'current': current,
                'total': total,
                'progress_percentage': progress_percentage,
                'status': status,
                'message': message,
                'updated_at': time.time()
            },
            priority=EventPriority.NORMAL,
            user_id=user_id,
            ttl_seconds=300  # Task progress expires after 5 minutes
        )
    
    async def publish_task_completed(
        self,
        task_id: str,
        task_name: str,
        result: Optional[Dict[str, Any]] = None,
        duration: Optional[float] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish task completed event.
        
        Args:
            task_id: Celery task ID
            task_name: Human-readable task name
            result: Optional task result data
            duration: Optional task duration in seconds
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        return await event_broadcaster.publish_event(
            event_type="task_completed",
            category=EventCategory.SYSTEM,
            data={
                'task_id': task_id,
                'task_name': task_name,
                'result': result or {},
                'duration': duration,
                'completed_at': time.time()
            },
            priority=EventPriority.NORMAL,
            user_id=user_id
        )
    
    async def publish_task_failed(
        self,
        task_id: str,
        task_name: str,
        error: str,
        traceback: Optional[str] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish task failed event.
        
        Args:
            task_id: Celery task ID
            task_name: Human-readable task name
            error: Error message
            traceback: Optional error traceback
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        return await event_broadcaster.publish_event(
            event_type="task_failed",
            category=EventCategory.SYSTEM,
            data={
                'task_id': task_id,
                'task_name': task_name,
                'error': error,
                'traceback': traceback,
                'failed_at': time.time()
            },
            priority=EventPriority.HIGH,
            user_id=user_id
        )


class ExternalAPIEventIntegration:
    """
    Integration for external API status and performance events.
    
    Monitors external API health and publishes status updates
    and performance metrics.
    """
    
    def __init__(self):
        self.logger = get_logger(f"{__name__}.ExternalAPIEventIntegration")
        self.api_status_cache = {}
    
    async def publish_api_status_change(
        self,
        api_name: str,
        old_status: str,
        new_status: str,
        response_time: Optional[float] = None,
        error_details: Optional[str] = None
    ) -> str:
        """
        Publish API status change event.
        
        Args:
            api_name: Name of the external API
            old_status: Previous status
            new_status: New status
            response_time: Optional API response time
            error_details: Optional error details if status is 'error'
            
        Returns:
            str: Event ID
        """
        severity = 'critical' if new_status == 'error' else 'warning' if new_status == 'degraded' else 'info'
        
        return await event_broadcaster.publish_event(
            event_type="api_status_changed",
            category=EventCategory.SYSTEM,
            data={
                'api_name': api_name,
                'old_status': old_status,
                'new_status': new_status,
                'response_time': response_time,
                'error_details': error_details,
                'timestamp': time.time()
            },
            priority=EventPriority.HIGH if severity == 'critical' else EventPriority.NORMAL
        )
    
    async def publish_api_performance_metrics(
        self,
        api_name: str,
        metrics: Dict[str, Any],
        threshold_breaches: Optional[List[str]] = None
    ) -> str:
        """
        Publish API performance metrics.
        
        Args:
            api_name: Name of the external API
            metrics: Performance metrics dictionary
            threshold_breaches: Optional list of threshold breaches
            
        Returns:
            str: Event ID
        """
        return await event_broadcaster.publish_event(
            event_type="api_performance_metrics",
            category=EventCategory.PERFORMANCE,
            data={
                'api_name': api_name,
                'metrics': metrics,
                'threshold_breaches': threshold_breaches or [],
                'timestamp': time.time()
            },
            priority=EventPriority.HIGH if threshold_breaches else EventPriority.LOW,
            ttl_seconds=300  # Performance metrics expire after 5 minutes
        )


class RealtimeIntegrationManager:
    """
    Central manager for all real-time integrations.
    
    Coordinates database change detection, Celery task events,
    external API monitoring, and other integration components.
    """
    
    def __init__(self):
        self.db_change_detector = DatabaseChangeDetector()
        self.celery_integration = CeleryTaskEventIntegration()
        self.api_integration = ExternalAPIEventIntegration()
        self.is_running = False
        
        logger.info("Realtime integration manager initialized")
    
    async def start(self):
        """Start all integration components."""
        if self.is_running:
            return
        
        self.is_running = True
        logger.info("Realtime integration manager started")
    
    async def stop(self):
        """Stop all integration components."""
        self.is_running = False
        logger.info("Realtime integration manager stopped")
    
    def get_celery_integration(self) -> CeleryTaskEventIntegration:
        """Get Celery task integration."""
        return self.celery_integration
    
    def get_api_integration(self) -> ExternalAPIEventIntegration:
        """Get external API integration."""
        return self.api_integration
    
    def get_db_detector(self) -> DatabaseChangeDetector:
        """Get database change detector."""
        return self.db_change_detector


# Global integration manager instance
integration_manager = RealtimeIntegrationManager()