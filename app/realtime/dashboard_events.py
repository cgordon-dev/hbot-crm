"""
Dashboard Event Integration

Real-time KPI updates, performance metrics streaming, ETL pipeline notifications,
and live chart data updates for dashboard widgets and visualizations.
"""

import time
from enum import Enum
from typing import Any, Dict, List, Optional, Union
from dataclasses import dataclass

from app.core.logging import get_logger
from .event_broadcaster import EventCategory, EventPriority, event_broadcaster


logger = get_logger(__name__)


class DashboardEventTypes(str, Enum):
    """Dashboard-specific event types."""
    
    # KPI Updates
    KPI_UPDATED = "kpi_updated"
    KPI_ALERT_TRIGGERED = "kpi_alert_triggered"
    KPI_THRESHOLD_BREACHED = "kpi_threshold_breached"
    
    # Chart and Widget Updates
    CHART_DATA_UPDATED = "chart_data_updated"
    WIDGET_REFRESHED = "widget_refreshed"
    DASHBOARD_REFRESHED = "dashboard_refreshed"
    
    # ETL Pipeline Events
    ETL_STARTED = "etl_started"
    ETL_PROGRESS = "etl_progress"
    ETL_COMPLETED = "etl_completed"
    ETL_FAILED = "etl_failed"
    ETL_STAGE_COMPLETED = "etl_stage_completed"
    
    # Data Processing Events
    DATA_PROCESSING_STARTED = "data_processing_started"
    DATA_PROCESSING_PROGRESS = "data_processing_progress"
    DATA_PROCESSING_COMPLETED = "data_processing_completed"
    DATA_QUALITY_ALERT = "data_quality_alert"
    
    # System Performance Events
    PERFORMANCE_ALERT = "performance_alert"
    SYSTEM_HEALTH_UPDATE = "system_health_update"
    RESOURCE_UTILIZATION_UPDATE = "resource_utilization_update"
    
    # SuiteCRM Integration Events
    SUITECRM_SYNC_STATUS = "suitecrm_sync_status"
    SUITECRM_SYNC_PROGRESS = "suitecrm_sync_progress"
    SUITECRM_ERROR = "suitecrm_error"
    
    # User Activity Events
    USER_ACTIVITY_SUMMARY = "user_activity_summary"
    CONCURRENT_USERS_UPDATE = "concurrent_users_update"
    
    # Alert and Notification Events
    ALERT_CREATED = "alert_created"
    ALERT_RESOLVED = "alert_resolved"
    NOTIFICATION_SENT = "notification_sent"
    
    # Report Generation Events
    REPORT_GENERATION_STARTED = "report_generation_started"
    REPORT_GENERATION_COMPLETED = "report_generation_completed"
    REPORT_READY = "report_ready"


class KPIType(str, Enum):
    """KPI metric types."""
    LEADS_COUNT = "leads_count"
    LEADS_TODAY = "leads_today"
    LEADS_THIS_WEEK = "leads_this_week"
    LEADS_THIS_MONTH = "leads_this_month"
    CONVERSION_RATE = "conversion_rate"
    AVERAGE_HBOT_SCORE = "average_hbot_score"
    HIGH_TIER_LEADS = "high_tier_leads"
    PIPELINE_VALUE = "pipeline_value"
    ACTIVITY_COUNT = "activity_count"
    DATA_QUALITY_SCORE = "data_quality_score"
    ETL_SUCCESS_RATE = "etl_success_rate"
    SYSTEM_PERFORMANCE = "system_performance"


class AlertSeverity(str, Enum):
    """Alert severity levels."""
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


@dataclass
class KPIUpdateData:
    """Data for KPI update events."""
    kpi_type: KPIType
    current_value: Union[int, float, str]
    previous_value: Optional[Union[int, float, str]] = None
    change_percentage: Optional[float] = None
    trend: Optional[str] = None  # up, down, stable
    threshold_config: Optional[Dict[str, Any]] = None
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()
        
        # Calculate change percentage if both values are numeric
        if (self.previous_value is not None and 
            isinstance(self.current_value, (int, float)) and 
            isinstance(self.previous_value, (int, float)) and
            self.previous_value != 0):
            
            self.change_percentage = ((self.current_value - self.previous_value) / self.previous_value) * 100
            
            # Determine trend
            if self.change_percentage > 0:
                self.trend = "up"
            elif self.change_percentage < 0:
                self.trend = "down"
            else:
                self.trend = "stable"


@dataclass
class ChartUpdateData:
    """Data for chart update events."""
    chart_id: str
    chart_type: str
    data: Dict[str, Any]
    labels: Optional[List[str]] = None
    datasets: Optional[List[Dict[str, Any]]] = None
    options: Optional[Dict[str, Any]] = None
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()


@dataclass
class ETLProgressData:
    """Data for ETL progress events."""
    pipeline_id: str
    pipeline_name: str
    stage: str
    total_stages: int
    current_stage: int
    records_processed: int
    total_records: int
    progress_percentage: float
    status: str
    error_count: int = 0
    warnings: Optional[List[str]] = None
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()


@dataclass
class AlertData:
    """Data for alert events."""
    alert_id: str
    alert_type: str
    severity: AlertSeverity
    title: str
    message: str
    source: str
    affected_entity: Optional[str] = None
    threshold_value: Optional[Union[int, float]] = None
    current_value: Optional[Union[int, float]] = None
    actions_required: Optional[List[str]] = None
    timestamp: float = None
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()


class DashboardEventHandler:
    """
    Dashboard event handler for real-time KPI updates and system notifications.
    
    Features:
    - KPI monitoring and threshold alerting
    - Real-time chart data updates
    - ETL pipeline progress tracking
    - System performance monitoring
    - SuiteCRM integration status updates
    - User activity tracking
    - Alert and notification management
    """
    
    def __init__(self):
        self.logger = get_logger(f"{__name__}.DashboardEventHandler")
        self.kpi_cache: Dict[KPIType, KPIUpdateData] = {}
    
    async def publish_kpi_update(
        self,
        kpi_type: KPIType,
        current_value: Union[int, float, str],
        threshold_config: Optional[Dict[str, Any]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish KPI update event with threshold checking.
        
        Args:
            kpi_type: Type of KPI metric
            current_value: Current KPI value
            threshold_config: Optional threshold configuration
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        # Get previous value from cache
        previous_data = self.kpi_cache.get(kpi_type)
        previous_value = previous_data.current_value if previous_data else None
        
        # Create KPI update data
        kpi_data = KPIUpdateData(
            kpi_type=kpi_type,
            current_value=current_value,
            previous_value=previous_value,
            threshold_config=threshold_config
        )
        
        # Cache the data
        self.kpi_cache[kpi_type] = kpi_data
        
        # Check for threshold breaches
        await self._check_kpi_thresholds(kpi_data, user_id)
        
        return await event_broadcaster.publish_event(
            event_type=DashboardEventTypes.KPI_UPDATED,
            category=EventCategory.DASHBOARD,
            data=kpi_data.__dict__,
            priority=EventPriority.NORMAL,
            user_id=user_id,
            ttl_seconds=3600  # KPI updates expire after 1 hour
        )
    
    async def _check_kpi_thresholds(
        self,
        kpi_data: KPIUpdateData,
        user_id: Optional[str] = None
    ):
        """Check KPI thresholds and trigger alerts if needed."""
        if not kpi_data.threshold_config:
            return
        
        threshold_config = kpi_data.threshold_config
        current_value = kpi_data.current_value
        
        # Skip threshold checking for non-numeric values
        if not isinstance(current_value, (int, float)):
            return
        
        # Check various threshold types
        alert_triggered = False
        alert_severity = AlertSeverity.INFO
        alert_message = ""
        
        if "critical_max" in threshold_config and current_value >= threshold_config["critical_max"]:
            alert_severity = AlertSeverity.CRITICAL
            alert_message = f"KPI {kpi_data.kpi_type} exceeded critical maximum threshold"
            alert_triggered = True
        elif "critical_min" in threshold_config and current_value <= threshold_config["critical_min"]:
            alert_severity = AlertSeverity.CRITICAL
            alert_message = f"KPI {kpi_data.kpi_type} fell below critical minimum threshold"
            alert_triggered = True
        elif "warning_max" in threshold_config and current_value >= threshold_config["warning_max"]:
            alert_severity = AlertSeverity.WARNING
            alert_message = f"KPI {kpi_data.kpi_type} exceeded warning threshold"
            alert_triggered = True
        elif "warning_min" in threshold_config and current_value <= threshold_config["warning_min"]:
            alert_severity = AlertSeverity.WARNING
            alert_message = f"KPI {kpi_data.kpi_type} fell below warning threshold"
            alert_triggered = True
        
        if alert_triggered:
            await self.publish_alert(
                alert_type="kpi_threshold",
                severity=alert_severity,
                title=f"KPI Threshold Alert: {kpi_data.kpi_type}",
                message=alert_message,
                source="dashboard_kpi_monitor",
                threshold_value=threshold_config.get("warning_max") or threshold_config.get("critical_max"),
                current_value=current_value,
                user_id=user_id
            )
    
    async def publish_chart_update(
        self,
        chart_id: str,
        chart_type: str,
        data: Dict[str, Any],
        labels: Optional[List[str]] = None,
        datasets: Optional[List[Dict[str, Any]]] = None,
        options: Optional[Dict[str, Any]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish chart data update event.
        
        Args:
            chart_id: Unique chart identifier
            chart_type: Type of chart (line, bar, pie, etc.)
            data: Chart data
            labels: Optional chart labels
            datasets: Optional chart datasets
            options: Optional chart configuration options
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        chart_data = ChartUpdateData(
            chart_id=chart_id,
            chart_type=chart_type,
            data=data,
            labels=labels,
            datasets=datasets,
            options=options
        )
        
        return await event_broadcaster.publish_event(
            event_type=DashboardEventTypes.CHART_DATA_UPDATED,
            category=EventCategory.DASHBOARD,
            data=chart_data.__dict__,
            priority=EventPriority.NORMAL,
            user_id=user_id,
            ttl_seconds=1800  # Chart updates expire after 30 minutes
        )
    
    async def publish_etl_progress(
        self,
        pipeline_id: str,
        pipeline_name: str,
        stage: str,
        total_stages: int,
        current_stage: int,
        records_processed: int,
        total_records: int,
        status: str,
        error_count: int = 0,
        warnings: Optional[List[str]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish ETL pipeline progress event.
        
        Args:
            pipeline_id: Unique pipeline identifier
            pipeline_name: Human-readable pipeline name
            stage: Current stage name
            total_stages: Total number of stages
            current_stage: Current stage number
            records_processed: Number of records processed
            total_records: Total number of records to process
            status: Pipeline status (running, completed, failed)
            error_count: Number of errors encountered
            warnings: Optional list of warning messages
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        progress_percentage = (records_processed / total_records * 100) if total_records > 0 else 0
        
        etl_data = ETLProgressData(
            pipeline_id=pipeline_id,
            pipeline_name=pipeline_name,
            stage=stage,
            total_stages=total_stages,
            current_stage=current_stage,
            records_processed=records_processed,
            total_records=total_records,
            progress_percentage=progress_percentage,
            status=status,
            error_count=error_count,
            warnings=warnings
        )
        
        # Determine event type based on status
        if status == "completed":
            event_type = DashboardEventTypes.ETL_COMPLETED
            priority = EventPriority.HIGH
        elif status == "failed":
            event_type = DashboardEventTypes.ETL_FAILED
            priority = EventPriority.HIGH
        elif current_stage < total_stages:
            event_type = DashboardEventTypes.ETL_PROGRESS
            priority = EventPriority.NORMAL
        else:
            event_type = DashboardEventTypes.ETL_STAGE_COMPLETED
            priority = EventPriority.NORMAL
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.ETL,
            data=etl_data.__dict__,
            priority=priority,
            user_id=user_id,
            ttl_seconds=600  # ETL progress expires after 10 minutes
        )
    
    async def publish_suitecrm_sync_status(
        self,
        sync_type: str,
        status: str,
        records_synced: int = 0,
        total_records: int = 0,
        error_count: int = 0,
        sync_details: Optional[Dict[str, Any]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish SuiteCRM sync status event.
        
        Args:
            sync_type: Type of sync (leads, contacts, activities)
            status: Sync status (started, in_progress, completed, failed)
            records_synced: Number of records synced
            total_records: Total number of records to sync
            error_count: Number of sync errors
            sync_details: Optional additional sync details
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        progress_percentage = (records_synced / total_records * 100) if total_records > 0 else 0
        
        sync_data = {
            "sync_type": sync_type,
            "status": status,
            "records_synced": records_synced,
            "total_records": total_records,
            "error_count": error_count,
            "progress_percentage": progress_percentage,
            "sync_details": sync_details or {},
            "timestamp": time.time()
        }
        
        # Determine event type and priority
        if status == "in_progress":
            event_type = DashboardEventTypes.SUITECRM_SYNC_PROGRESS
            priority = EventPriority.NORMAL
        elif status == "failed" or error_count > 0:
            event_type = DashboardEventTypes.SUITECRM_ERROR
            priority = EventPriority.HIGH
        else:
            event_type = DashboardEventTypes.SUITECRM_SYNC_STATUS
            priority = EventPriority.NORMAL
        
        return await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.SUITECRM,
            data=sync_data,
            priority=priority,
            user_id=user_id,
            ttl_seconds=1800  # Sync status expires after 30 minutes
        )
    
    async def publish_performance_alert(
        self,
        metric_name: str,
        current_value: Union[int, float],
        threshold_value: Union[int, float],
        severity: AlertSeverity = AlertSeverity.WARNING,
        additional_data: Optional[Dict[str, Any]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish system performance alert.
        
        Args:
            metric_name: Name of the performance metric
            current_value: Current metric value
            threshold_value: Threshold that was breached
            severity: Alert severity level
            additional_data: Optional additional performance data
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        alert_data = {
            "metric_name": metric_name,
            "current_value": current_value,
            "threshold_value": threshold_value,
            "severity": severity,
            "additional_data": additional_data or {},
            "timestamp": time.time()
        }
        
        return await event_broadcaster.publish_event(
            event_type=DashboardEventTypes.PERFORMANCE_ALERT,
            category=EventCategory.PERFORMANCE,
            data=alert_data,
            priority=EventPriority.HIGH if severity in [AlertSeverity.ERROR, AlertSeverity.CRITICAL] else EventPriority.NORMAL,
            user_id=user_id
        )
    
    async def publish_alert(
        self,
        alert_type: str,
        severity: AlertSeverity,
        title: str,
        message: str,
        source: str,
        affected_entity: Optional[str] = None,
        threshold_value: Optional[Union[int, float]] = None,
        current_value: Optional[Union[int, float]] = None,
        actions_required: Optional[List[str]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish generic alert event.
        
        Args:
            alert_type: Type of alert
            severity: Alert severity level
            title: Alert title
            message: Alert message
            source: Alert source system
            affected_entity: Optional affected entity identifier
            threshold_value: Optional threshold value that was breached
            current_value: Optional current value
            actions_required: Optional list of required actions
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        alert_data = AlertData(
            alert_id=f"alert_{int(time.time())}_{hash(title) % 10000}",
            alert_type=alert_type,
            severity=severity,
            title=title,
            message=message,
            source=source,
            affected_entity=affected_entity,
            threshold_value=threshold_value,
            current_value=current_value,
            actions_required=actions_required
        )
        
        priority_mapping = {
            AlertSeverity.INFO: EventPriority.LOW,
            AlertSeverity.WARNING: EventPriority.NORMAL,
            AlertSeverity.ERROR: EventPriority.HIGH,
            AlertSeverity.CRITICAL: EventPriority.CRITICAL
        }
        
        return await event_broadcaster.publish_event(
            event_type=DashboardEventTypes.ALERT_CREATED,
            category=EventCategory.SYSTEM,
            data=alert_data.__dict__,
            priority=priority_mapping.get(severity, EventPriority.NORMAL),
            user_id=user_id
        )
    
    async def publish_user_activity_summary(
        self,
        active_users: int,
        concurrent_sessions: int,
        recent_actions: List[Dict[str, Any]],
        activity_period: str = "last_hour",
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish user activity summary event.
        
        Args:
            active_users: Number of active users
            concurrent_sessions: Number of concurrent sessions
            recent_actions: List of recent user actions
            activity_period: Period for activity summary
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        activity_data = {
            "active_users": active_users,
            "concurrent_sessions": concurrent_sessions,
            "recent_actions": recent_actions,
            "activity_period": activity_period,
            "timestamp": time.time()
        }
        
        return await event_broadcaster.publish_event(
            event_type=DashboardEventTypes.USER_ACTIVITY_SUMMARY,
            category=EventCategory.USER,
            data=activity_data,
            priority=EventPriority.LOW,
            user_id=user_id,
            ttl_seconds=3600  # Activity summaries expire after 1 hour
        )
    
    async def publish_dashboard_refresh(
        self,
        dashboard_id: str,
        refresh_reason: str = "scheduled",
        widgets_updated: Optional[List[str]] = None,
        user_id: Optional[str] = None
    ) -> str:
        """
        Publish dashboard refresh event.
        
        Args:
            dashboard_id: Dashboard identifier
            refresh_reason: Reason for refresh (scheduled, manual, triggered)
            widgets_updated: Optional list of updated widget IDs
            user_id: Optional user context
            
        Returns:
            str: Event ID
        """
        refresh_data = {
            "dashboard_id": dashboard_id,
            "refresh_reason": refresh_reason,
            "widgets_updated": widgets_updated or [],
            "timestamp": time.time()
        }
        
        return await event_broadcaster.publish_event(
            event_type=DashboardEventTypes.DASHBOARD_REFRESHED,
            category=EventCategory.DASHBOARD,
            data=refresh_data,
            priority=EventPriority.NORMAL,
            user_id=user_id,
            ttl_seconds=300  # Dashboard refresh events expire after 5 minutes
        )
    
    def get_kpi_cache(self) -> Dict[KPIType, Dict[str, Any]]:
        """Get current KPI cache state."""
        return {
            kpi_type: kpi_data.__dict__
            for kpi_type, kpi_data in self.kpi_cache.items()
        }
    
    async def clear_kpi_cache(self, kpi_types: Optional[List[KPIType]] = None):
        """
        Clear KPI cache.
        
        Args:
            kpi_types: Optional specific KPI types to clear, or None to clear all
        """
        if kpi_types:
            for kpi_type in kpi_types:
                self.kpi_cache.pop(kpi_type, None)
        else:
            self.kpi_cache.clear()
        
        logger.info("KPI cache cleared", 
                   cleared_types=kpi_types or "all")


# Global dashboard event handler instance
dashboard_event_handler = DashboardEventHandler()