"""
Celery Application Configuration for ClinicLead CRM

Enhanced Celery configuration with Redis broker, PostgreSQL result backend,
task routing, priority queues, auto-scaling, monitoring, and performance optimization.
"""

import os
from typing import Dict, List, Optional

from celery import Celery
from celery.signals import task_prerun, task_postrun, task_failure
from kombu import Queue
from kombu.common import Broadcast

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)

def create_celery_app(app_name: str = "cliniclead-crm") -> Celery:
    """
    Create and configure Celery application with comprehensive settings.
    
    Args:
        app_name: Application name for Celery
        
    Returns:
        Configured Celery application instance
    """
    settings = get_settings()
    
    celery_app = Celery(app_name)
    
    # Core configuration
    celery_app.conf.update(
        # Broker and Backend Configuration
        broker_url=str(settings.REDIS_URL),
        result_backend=f"db+{str(settings.DATABASE_URL)}",  # PostgreSQL result backend
        
        # Serialization
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        
        # Timezone
        timezone="UTC",
        enable_utc=True,
        
        # Task routing with priority queues
        task_routes={
            # ETL tasks - high priority, dedicated queue
            "app.tasks.ingestion.*": {"queue": "etl_high_priority", "priority": 9},
            "app.tasks.processing.*": {"queue": "etl_processing", "priority": 7},
            
            # External API calls - separate queue to avoid blocking
            "app.tasks.external_api.*": {"queue": "api_calls", "priority": 5},
            "app.tasks.geocoding.*": {"queue": "geocoding", "priority": 6},
            
            # Maintenance and cleanup - low priority
            "app.tasks.maintenance.*": {"queue": "maintenance", "priority": 3},
            "app.tasks.monitoring.*": {"queue": "monitoring", "priority": 4},
            
            # Notifications - fast lane
            "app.tasks.notifications.*": {"queue": "notifications", "priority": 8},
        },
        
        # Queue configuration with priority support
        task_default_queue="default",
        task_queues=(
            # Default queue
            Queue("default", routing_key="default", queue_arguments={"x-max-priority": 10}),
            
            # ETL queues with priority
            Queue("etl_high_priority", routing_key="etl_high_priority", 
                  queue_arguments={"x-max-priority": 10}),
            Queue("etl_processing", routing_key="etl_processing", 
                  queue_arguments={"x-max-priority": 10}),
            
            # API and external service queues
            Queue("api_calls", routing_key="api_calls", 
                  queue_arguments={"x-max-priority": 10}),
            Queue("geocoding", routing_key="geocoding", 
                  queue_arguments={"x-max-priority": 10}),
            
            # Maintenance queues
            Queue("maintenance", routing_key="maintenance", 
                  queue_arguments={"x-max-priority": 10}),
            Queue("monitoring", routing_key="monitoring", 
                  queue_arguments={"x-max-priority": 10}),
            
            # Notification queue - fast processing
            Queue("notifications", routing_key="notifications", 
                  queue_arguments={"x-max-priority": 10}),
            
            # Broadcast queue for control tasks
            Broadcast("broadcast_tasks"),
        ),
        
        # Task execution configuration
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,  # Important for priority queues
        task_default_priority=5,
        
        # Result backend configuration
        result_expires=7200,  # 2 hours
        result_backend_transport_options={
            "master_name": "mymaster",
            "retry_on_timeout": True,
        },
        result_persistent=True,  # Store results in database
        
        # Database result backend specific settings
        database_short_lived_sessions=True,
        database_engine_options={
            "pool_pre_ping": True,
            "pool_recycle": 3600,
            "echo": settings.DEBUG,
        },
        
        # Monitoring and events
        worker_send_task_events=True,
        task_send_sent_event=True,
        
        # Performance optimization
        task_compression="gzip",
        result_compression="gzip",
        worker_max_tasks_per_child=1000,  # Restart workers after 1000 tasks
        worker_max_memory_per_child=200000,  # 200MB memory limit per child
        
        # Error handling and retry configuration
        task_retry_jitter=True,
        task_retry_jitter_max=5.0,
        task_acks_on_failure_or_timeout=True,
        
        # Security
        worker_hijack_root_logger=False,
        worker_log_color=False,
        
        # Auto-scaling configuration
        worker_autoscaler="celery.worker.autoscale:Autoscaler",
        worker_autoscale_max=settings.DATA_PROCESSING_WORKERS * 2,
        worker_autoscale_min=1,
        
        # Beat schedule for periodic tasks
        beat_schedule={
            # Maintenance tasks
            "cleanup-old-task-logs": {
                "task": "app.tasks.maintenance.cleanup_old_task_logs",
                "schedule": 3600.0,  # Every hour
                "options": {"queue": "maintenance", "priority": 2},
            },
            "cleanup-old-result-backend": {
                "task": "app.tasks.maintenance.cleanup_old_results",
                "schedule": 7200.0,  # Every 2 hours
                "options": {"queue": "maintenance", "priority": 2},
            },
            
            # Health checks and monitoring
            "health-check-workers": {
                "task": "app.tasks.monitoring.health_check_workers",
                "schedule": 300.0,  # Every 5 minutes
                "options": {"queue": "monitoring", "priority": 4},
            },
            "collect-performance-metrics": {
                "task": "app.tasks.monitoring.collect_performance_metrics",
                "schedule": 60.0,  # Every minute
                "options": {"queue": "monitoring", "priority": 3},
            },
            
            # ETL data updates
            "update-nppes-data": {
                "task": "app.tasks.ingestion.update_nppes_data",
                "schedule": 86400.0,  # Daily at midnight UTC
                "options": {"queue": "etl_high_priority", "priority": 9},
            },
            "sync-cms-data": {
                "task": "app.tasks.ingestion.sync_cms_data",
                "schedule": 43200.0,  # Every 12 hours
                "options": {"queue": "etl_processing", "priority": 8},
            },
            
            # External API refresh tasks
            "refresh-google-places-data": {
                "task": "app.tasks.external_api.refresh_google_places_data",
                "schedule": 21600.0,  # Every 6 hours
                "options": {"queue": "api_calls", "priority": 6},
            },
            "refresh-yelp-reviews": {
                "task": "app.tasks.external_api.refresh_yelp_reviews",
                "schedule": 28800.0,  # Every 8 hours
                "options": {"queue": "api_calls", "priority": 5},
            },
            
            # Geocoding batches
            "process-pending-geocoding": {
                "task": "app.tasks.geocoding.process_pending_geocoding",
                "schedule": 1800.0,  # Every 30 minutes
                "options": {"queue": "geocoding", "priority": 6},
            },
        },
        
        # Chord configuration
        task_chord_propagate=True,
        
        # Canvas configuration
        task_always_eager=False,  # Never run tasks synchronously
        task_eager_propagates=True,
        
        # Logging
        worker_log_format="[%(asctime)s: %(levelname)s/%(processName)s] %(message)s",
        worker_task_log_format="[%(asctime)s: %(levelname)s/%(processName)s][%(task_name)s(%(task_id)s)] %(message)s",
        
        # Additional optimizations for large datasets
        task_soft_time_limit=3600,  # 1 hour soft limit
        task_time_limit=7200,      # 2 hour hard limit
        worker_disable_rate_limits=True,  # Disable rate limits for better performance
    )
    
    # Configure task discovery
    celery_app.autodiscover_tasks([
        "app.tasks.ingestion",
        "app.tasks.processing", 
        "app.tasks.external_api",
        "app.tasks.geocoding",
        "app.tasks.maintenance",
        "app.tasks.monitoring",
        "app.tasks.notifications",
    ])
    
    # Register signal handlers
    register_task_signals(celery_app)
    
    return celery_app


def register_task_signals(celery_app: Celery) -> None:
    """Register Celery signal handlers for monitoring and logging."""
    
    @task_prerun.connect
    def task_prerun_handler(sender=None, task_id=None, task=None, args=None, kwargs=None, **kwds):
        """Handle task start events."""
        logger.info(f"Task {task.name}[{task_id}] started with args={args}, kwargs={kwargs}")
    
    @task_postrun.connect
    def task_postrun_handler(sender=None, task_id=None, task=None, args=None, kwargs=None, 
                           retval=None, state=None, **kwds):
        """Handle task completion events."""
        logger.info(f"Task {task.name}[{task_id}] completed with state={state}")
    
    @task_failure.connect
    def task_failure_handler(sender=None, task_id=None, exception=None, traceback=None, einfo=None, **kwds):
        """Handle task failure events."""
        logger.error(f"Task {sender.name}[{task_id}] failed with exception: {exception}")


# Global Celery app instance
celery_app = create_celery_app()


def get_queue_lengths() -> Dict[str, int]:
    """Get current queue lengths for monitoring."""
    inspect = celery_app.control.inspect()
    active_queues = inspect.active_queues()
    
    queue_lengths = {}
    for worker, queues in (active_queues or {}).items():
        for queue_info in queues:
            queue_name = queue_info["name"]
            # This is a simplified approach - in production you'd query Redis directly
            queue_lengths[queue_name] = queue_lengths.get(queue_name, 0)
    
    return queue_lengths


def get_worker_stats() -> Dict[str, any]:
    """Get worker statistics for monitoring."""
    inspect = celery_app.control.inspect()
    
    return {
        "active_workers": len(inspect.active() or {}),
        "active_tasks": inspect.active(),
        "scheduled_tasks": inspect.scheduled(),
        "reserved_tasks": inspect.reserved(),
        "stats": inspect.stats(),
    }


def scale_workers(queue: str, min_workers: int = 1, max_workers: int = 10) -> Dict[str, any]:
    """Dynamically scale workers based on queue load."""
    queue_lengths = get_queue_lengths()
    current_length = queue_lengths.get(queue, 0)
    
    # Simple scaling logic - can be enhanced with more sophisticated algorithms
    if current_length > 100:
        target_workers = min(max_workers, current_length // 20)
    elif current_length > 50:
        target_workers = min(max_workers, current_length // 10)
    else:
        target_workers = min_workers
    
    # This would integrate with your container orchestration system
    logger.info(f"Scaling {queue} queue to {target_workers} workers (current load: {current_length})")
    
    return {
        "queue": queue,
        "current_load": current_length,
        "target_workers": target_workers,
        "action": "scaling"
    }


# Worker startup configuration
def start_worker(
    queues: Optional[List[str]] = None,
    concurrency: int = 4,
    loglevel: str = "info"
) -> None:
    """Start Celery worker with optimal configuration."""
    
    worker_args = [
        "worker",
        f"--loglevel={loglevel}",
        f"--concurrency={concurrency}",
        "--pool=prefork",
        "--optimization=fair",
        "-E",  # Enable events
        "--without-gossip",
        "--without-mingle",
        "--without-heartbeat",
        "--max-tasks-per-child=1000",
        "--max-memory-per-child=200000",
    ]
    
    if queues:
        worker_args.extend(["-Q", ",".join(queues)])
    
    celery_app.worker_main(worker_args)


if __name__ == "__main__":
    start_worker()