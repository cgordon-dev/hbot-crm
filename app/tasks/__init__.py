"""
Celery Task Package

Background tasks for data processing, ETL operations, and scheduled jobs.
"""

from app.tasks.celery_app import celery_app

__all__ = ["celery_app"]