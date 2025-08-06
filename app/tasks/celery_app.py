"""
Celery Application Configuration

Celery app factory with Redis broker configuration, task discovery,
and monitoring integration.
"""

from celery import Celery
from kombu import Queue

from app.core.config import get_settings


def create_celery_app(app_name: str = "clinicleadcrm") -> Celery:
    """
    Create and configure Celery application.
    
    Args:
        app_name: Application name for Celery
        
    Returns:
        Configured Celery application instance
    """
    settings = get_settings()
    
    celery_app = Celery(app_name)
    
    # Basic configuration
    celery_app.conf.update(
        broker_url=str(settings.REDIS_URL),
        result_backend=str(settings.REDIS_URL),
        task_serializer="json",
        accept_content=["json"],
        result_serializer="json",
        timezone="UTC",
        enable_utc=True,
        
        # Task routing configuration
        task_routes={
            "app.tasks.etl.*": {"queue": "etl"},
            "app.tasks.external_api.*": {"queue": "api_calls"},
            "app.tasks.notifications.*": {"queue": "notifications"},
            "app.tasks.cleanup.*": {"queue": "maintenance"},
        },
        
        # Queue configuration
        task_default_queue="default",
        task_queues=(
            Queue("default", routing_key="default"),
            Queue("etl", routing_key="etl"),
            Queue("api_calls", routing_key="api_calls"),
            Queue("notifications", routing_key="notifications"),
            Queue("maintenance", routing_key="maintenance"),
        ),
        
        # Task execution configuration
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        
        # Result backend settings
        result_expires=3600,  # 1 hour
        result_backend_transport_options={
            "master_name": "mymaster",
        },
        
        # Monitoring and logging
        worker_send_task_events=True,
        task_send_sent_event=True,
        
        # Security
        worker_hijack_root_logger=False,
        worker_log_color=False,
        
        # Performance tuning
        task_compression="gzip",
        result_compression="gzip",
        
        # Beat schedule for periodic tasks
        beat_schedule={
            "cleanup-old-logs": {
                "task": "app.tasks.cleanup.cleanup_old_logs",
                "schedule": 3600.0,  # Every hour
            },
            "update-nppes-data": {
                "task": "app.tasks.etl.update_nppes_data",
                "schedule": 86400.0,  # Daily
            },
            "refresh-external-reviews": {
                "task": "app.tasks.external_api.refresh_reviews",
                "schedule": 21600.0,  # Every 6 hours
            },
        },
    )
    
    # Task discovery
    celery_app.autodiscover_tasks([
        "app.tasks.etl",
        "app.tasks.external_api",
        "app.tasks.notifications",
        "app.tasks.cleanup",
    ])
    
    return celery_app


# Global Celery app instance
celery_app = create_celery_app()


# Worker startup script
def start_worker() -> None:
    """Start Celery worker with optimal configuration."""
    celery_app.worker_main([
        "worker",
        "--loglevel=info",
        "--concurrency=4",
        "--pool=prefork",
        "-E",  # Enable events
        "--without-gossip",
        "--without-mingle",
        "--without-heartbeat",
    ])


if __name__ == "__main__":
    start_worker()