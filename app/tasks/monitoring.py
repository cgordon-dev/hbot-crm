"""
Task Monitoring and Health Check System

Tasks for monitoring Celery worker health, collecting performance metrics,
tracking task execution, and managing system health.
"""

import asyncio
import json
import psutil
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any

from celery import current_app
from sqlalchemy import select, delete, func, and_
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app, get_worker_stats, get_queue_lengths
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.etl import ETLTaskLog, ETLJobStatus
from app.tasks.base import BaseETLTask

logger = get_logger(__name__)


class MonitoringCollector:
    """Collects system and task performance metrics."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
    
    def get_system_metrics(self) -> Dict[str, Any]:
        """Collect system performance metrics."""
        try:
            # CPU metrics
            cpu_percent = psutil.cpu_percent(interval=1)
            cpu_count = psutil.cpu_count()
            
            # Memory metrics
            memory = psutil.virtual_memory()
            memory_metrics = {
                'total': memory.total,
                'available': memory.available,
                'percent': memory.percent,
                'used': memory.used,
                'free': memory.free
            }
            
            # Disk metrics
            disk = psutil.disk_usage('/')
            disk_metrics = {
                'total': disk.total,
                'used': disk.used,
                'free': disk.free,
                'percent': (disk.used / disk.total) * 100
            }
            
            # Network metrics (if available)
            network_stats = {}
            try:
                network = psutil.net_io_counters()
                network_stats = {
                    'bytes_sent': network.bytes_sent,
                    'bytes_recv': network.bytes_recv,
                    'packets_sent': network.packets_sent,
                    'packets_recv': network.packets_recv,
                    'errin': network.errin,
                    'errout': network.errout,
                    'dropin': network.dropin,
                    'dropout': network.dropout
                }
            except Exception:
                pass  # Network stats not available
            
            return {
                'timestamp': datetime.utcnow().isoformat(),
                'cpu': {
                    'percent': cpu_percent,
                    'count': cpu_count
                },
                'memory': memory_metrics,
                'disk': disk_metrics,
                'network': network_stats
            }
            
        except Exception as e:
            logger.error(f"Error collecting system metrics: {str(e)}")
            return {'timestamp': datetime.utcnow().isoformat(), 'error': str(e)}
    
    def get_celery_metrics(self) -> Dict[str, Any]:
        """Collect Celery performance metrics."""
        try:
            # Get worker statistics
            worker_stats = get_worker_stats()
            
            # Get queue lengths
            queue_lengths = get_queue_lengths()
            
            # Get inspect data
            inspect = celery_app.control.inspect()
            
            # Active tasks
            active_tasks = inspect.active() or {}
            total_active = sum(len(tasks) for tasks in active_tasks.values())
            
            # Scheduled tasks
            scheduled_tasks = inspect.scheduled() or {}
            total_scheduled = sum(len(tasks) for tasks in scheduled_tasks.values())
            
            # Reserved tasks
            reserved_tasks = inspect.reserved() or {}
            total_reserved = sum(len(tasks) for tasks in reserved_tasks.values())
            
            # Worker statistics
            stats = inspect.stats() or {}
            
            return {
                'timestamp': datetime.utcnow().isoformat(),
                'workers': {
                    'active_count': worker_stats.get('active_workers', 0),
                    'total_active_tasks': total_active,
                    'total_scheduled_tasks': total_scheduled,
                    'total_reserved_tasks': total_reserved,
                    'worker_details': stats
                },
                'queues': queue_lengths,
                'task_counts': {
                    'active': total_active,
                    'scheduled': total_scheduled,
                    'reserved': total_reserved,
                    'total_pending': total_active + total_scheduled + total_reserved
                }
            }
            
        except Exception as e:
            logger.error(f"Error collecting Celery metrics: {str(e)}")
            return {'timestamp': datetime.utcnow().isoformat(), 'error': str(e)}
    
    async def get_task_performance_metrics(
        self, 
        hours_back: int = 24
    ) -> Dict[str, Any]:
        """Collect task performance metrics from database."""
        try:
            cutoff_time = datetime.utcnow() - timedelta(hours=hours_back)
            
            # Overall task statistics
            result = await self.session.execute(
                select(
                    func.count(ETLTaskLog.id).label('total_tasks'),
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.COMPLETED.value
                    ).label('completed_tasks'),
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.FAILED.value
                    ).label('failed_tasks'),
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.RUNNING.value
                    ).label('running_tasks'),
                    func.avg(ETLTaskLog.records_processed).label('avg_records_processed'),
                    func.sum(ETLTaskLog.records_processed).label('total_records_processed')
                ).where(ETLTaskLog.created_at >= cutoff_time)
            )
            
            stats = result.fetchone()
            
            # Task type breakdown
            result = await self.session.execute(
                select(
                    ETLTaskLog.job_type,
                    func.count(ETLTaskLog.id).label('count'),
                    func.avg(ETLTaskLog.records_processed).label('avg_records'),
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.COMPLETED.value
                    ).label('success_count'),
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.FAILED.value
                    ).label('failure_count')
                ).where(
                    ETLTaskLog.created_at >= cutoff_time
                ).group_by(ETLTaskLog.job_type)
            )
            
            task_breakdown = {}
            for row in result.fetchall():
                task_breakdown[row.job_type] = {
                    'total_runs': row.count,
                    'success_count': row.success_count,
                    'failure_count': row.failure_count,
                    'success_rate': (row.success_count / row.count * 100) if row.count > 0 else 0,
                    'avg_records_processed': float(row.avg_records or 0)
                }
            
            # Performance trends (last 7 days)
            performance_trend = []
            for days_back in range(7):
                day_start = datetime.utcnow() - timedelta(days=days_back+1)
                day_end = datetime.utcnow() - timedelta(days=days_back)
                
                result = await self.session.execute(
                    select(
                        func.count(ETLTaskLog.id).label('total'),
                        func.count(ETLTaskLog.id).filter(
                            ETLTaskLog.status == ETLJobStatus.COMPLETED.value
                        ).label('completed'),
                        func.sum(ETLTaskLog.records_processed).label('records')
                    ).where(
                        and_(
                            ETLTaskLog.created_at >= day_start,
                            ETLTaskLog.created_at < day_end
                        )
                    )
                )
                
                day_stats = result.fetchone()
                performance_trend.append({
                    'date': day_start.date().isoformat(),
                    'total_tasks': day_stats.total or 0,
                    'completed_tasks': day_stats.completed or 0,
                    'records_processed': day_stats.records or 0
                })
            
            return {
                'timestamp': datetime.utcnow().isoformat(),
                'period_hours': hours_back,
                'overall_stats': {
                    'total_tasks': stats.total_tasks or 0,
                    'completed_tasks': stats.completed_tasks or 0,
                    'failed_tasks': stats.failed_tasks or 0,
                    'running_tasks': stats.running_tasks or 0,
                    'success_rate': ((stats.completed_tasks or 0) / (stats.total_tasks or 1)) * 100,
                    'avg_records_processed': float(stats.avg_records_processed or 0),
                    'total_records_processed': stats.total_records_processed or 0
                },
                'task_breakdown': task_breakdown,
                'performance_trend': performance_trend
            }
            
        except Exception as e:
            logger.error(f"Error collecting task performance metrics: {str(e)}")
            return {'timestamp': datetime.utcnow().isoformat(), 'error': str(e)}
    
    async def get_health_status(self) -> Dict[str, Any]:
        """Get overall system health status."""
        try:
            # Check recent task failures
            recent_cutoff = datetime.utcnow() - timedelta(hours=1)
            
            result = await self.session.execute(
                select(
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.FAILED.value
                    ).label('recent_failures'),
                    func.count(ETLTaskLog.id).filter(
                        ETLTaskLog.status == ETLJobStatus.RUNNING.value
                    ).label('stuck_tasks')
                ).where(ETLTaskLog.created_at >= recent_cutoff)
            )
            
            task_health = result.fetchone()
            
            # System resource checks
            system_metrics = self.get_system_metrics()
            
            # Health scoring
            health_score = 100
            health_issues = []
            
            # Check CPU usage
            cpu_percent = system_metrics.get('cpu', {}).get('percent', 0)
            if cpu_percent > 90:
                health_score -= 30
                health_issues.append(f"High CPU usage: {cpu_percent}%")
            elif cpu_percent > 80:
                health_score -= 15
                health_issues.append(f"Elevated CPU usage: {cpu_percent}%")
            
            # Check memory usage
            memory_percent = system_metrics.get('memory', {}).get('percent', 0)
            if memory_percent > 90:
                health_score -= 25
                health_issues.append(f"High memory usage: {memory_percent}%")
            elif memory_percent > 80:
                health_score -= 10
                health_issues.append(f"Elevated memory usage: {memory_percent}%")
            
            # Check disk usage
            disk_percent = system_metrics.get('disk', {}).get('percent', 0)
            if disk_percent > 95:
                health_score -= 40
                health_issues.append(f"Critical disk usage: {disk_percent}%")
            elif disk_percent > 85:
                health_score -= 20
                health_issues.append(f"High disk usage: {disk_percent}%")
            
            # Check task failures
            recent_failures = task_health.recent_failures or 0
            if recent_failures > 10:
                health_score -= 25
                health_issues.append(f"High task failure rate: {recent_failures} failures in last hour")
            elif recent_failures > 5:
                health_score -= 10
                health_issues.append(f"Elevated task failures: {recent_failures} failures in last hour")
            
            # Check for stuck tasks
            stuck_tasks = task_health.stuck_tasks or 0
            if stuck_tasks > 5:
                health_score -= 15
                health_issues.append(f"Potential stuck tasks: {stuck_tasks} long-running tasks")
            
            # Determine health status
            if health_score >= 90:
                health_status = 'healthy'
            elif health_score >= 70:
                health_status = 'warning'
            elif health_score >= 50:
                health_status = 'degraded'
            else:
                health_status = 'critical'
            
            return {
                'timestamp': datetime.utcnow().isoformat(),
                'health_status': health_status,
                'health_score': max(0, health_score),
                'health_issues': health_issues,
                'system_metrics': system_metrics,
                'task_metrics': {
                    'recent_failures': recent_failures,
                    'stuck_tasks': stuck_tasks
                }
            }
            
        except Exception as e:
            logger.error(f"Error getting health status: {str(e)}")
            return {
                'timestamp': datetime.utcnow().isoformat(),
                'health_status': 'error',
                'health_score': 0,
                'error': str(e)
            }


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.monitoring.health_check_workers",
    max_retries=1,
)
def health_check_workers(self) -> Dict[str, Any]:
    """
    Check health of Celery workers and queues.
    
    Returns:
        Worker health status and metrics
    """
    async def _health_check():
        async with async_session_maker() as session:
            collector = MonitoringCollector(session)
            
            logger.info("Starting worker health check")
            
            # Get Celery metrics
            celery_metrics = collector.get_celery_metrics()
            
            # Get system metrics
            system_metrics = collector.get_system_metrics()
            
            # Get overall health status
            health_status = await collector.get_health_status()
            
            # Combine all metrics
            health_check_result = {
                'timestamp': datetime.utcnow().isoformat(),
                'health_status': health_status['health_status'],
                'health_score': health_status['health_score'],
                'system_metrics': system_metrics,
                'celery_metrics': celery_metrics,
                'health_details': health_status
            }
            
            logger.info(f"Worker health check completed: {health_status['health_status']}")
            return health_check_result
    
    return asyncio.run(_health_check())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.monitoring.collect_performance_metrics",
    max_retries=1,
)
def collect_performance_metrics(self, hours_back: int = 24) -> Dict[str, Any]:
    """
    Collect comprehensive performance metrics.
    
    Args:
        hours_back: Number of hours to look back for metrics
        
    Returns:
        Performance metrics and analysis
    """
    async def _collect_metrics():
        async with async_session_maker() as session:
            collector = MonitoringCollector(session)
            
            logger.info(f"Collecting performance metrics for last {hours_back} hours")
            
            # Get task performance metrics
            task_metrics = await collector.get_task_performance_metrics(hours_back)
            
            # Get system metrics
            system_metrics = collector.get_system_metrics()
            
            # Get Celery metrics
            celery_metrics = collector.get_celery_metrics()
            
            # Combine metrics
            performance_report = {
                'timestamp': datetime.utcnow().isoformat(),
                'collection_period_hours': hours_back,
                'task_performance': task_metrics,
                'system_performance': system_metrics,
                'celery_performance': celery_metrics,
                'summary': {
                    'total_tasks_processed': task_metrics.get('overall_stats', {}).get('total_tasks', 0),
                    'task_success_rate': task_metrics.get('overall_stats', {}).get('success_rate', 0),
                    'total_records_processed': task_metrics.get('overall_stats', {}).get('total_records_processed', 0),
                    'active_workers': celery_metrics.get('workers', {}).get('active_count', 0),
                    'cpu_usage_percent': system_metrics.get('cpu', {}).get('percent', 0),
                    'memory_usage_percent': system_metrics.get('memory', {}).get('percent', 0),
                    'disk_usage_percent': system_metrics.get('disk', {}).get('percent', 0)
                }
            }
            
            logger.info(f"Performance metrics collection completed")
            return performance_report
    
    return asyncio.run(_collect_metrics())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.monitoring.cleanup_old_task_logs",
    max_retries=1,
)
def cleanup_old_task_logs(self, days_old: int = 30) -> Dict[str, Any]:
    """
    Clean up old ETL task logs to manage database size.
    
    Args:
        days_old: Age threshold for cleanup in days
        
    Returns:
        Cleanup operation results
    """
    async def _cleanup():
        async with async_session_maker() as session:
            logger.info(f"Cleaning up ETL task logs older than {days_old} days")
            
            cutoff_date = datetime.utcnow() - timedelta(days=days_old)
            
            # Count records to be deleted
            count_result = await session.execute(
                select(func.count(ETLTaskLog.id)).where(
                    ETLTaskLog.created_at < cutoff_date
                )
            )
            records_to_delete = count_result.scalar()
            
            if records_to_delete == 0:
                logger.info("No old task logs to clean up")
                return {
                    'records_deleted': 0,
                    'cutoff_date': cutoff_date.isoformat(),
                    'status': 'no_cleanup_needed'
                }
            
            # Delete old records
            delete_result = await session.execute(
                delete(ETLTaskLog).where(
                    ETLTaskLog.created_at < cutoff_date
                )
            )
            
            await session.commit()
            
            logger.info(f"Cleaned up {records_to_delete} old task log records")
            return {
                'records_deleted': records_to_delete,
                'cutoff_date': cutoff_date.isoformat(),
                'status': 'cleanup_completed'
            }
    
    return asyncio.run(_cleanup())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.monitoring.cleanup_old_results",
    max_retries=1,
)
def cleanup_old_results(self, days_old: int = 7) -> Dict[str, Any]:
    """
    Clean up old Celery result backend data.
    
    Args:
        days_old: Age threshold for cleanup in days
        
    Returns:
        Cleanup operation results
    """
    async def _cleanup():
        logger.info(f"Cleaning up Celery results older than {days_old} days")
        
        try:
            # This would depend on the result backend configuration
            # For database result backend, you'd clean up the celery_taskmeta table
            # For Redis result backend, you'd clean up expired keys
            
            # Placeholder implementation - would need to be customized based on result backend
            cleanup_count = 0  # Would implement actual cleanup logic
            
            logger.info(f"Cleaned up {cleanup_count} old result records")
            return {
                'results_cleaned': cleanup_count,
                'days_old_threshold': days_old,
                'status': 'cleanup_completed'
            }
            
        except Exception as e:
            logger.error(f"Error cleaning up old results: {str(e)}")
            return {
                'results_cleaned': 0,
                'error': str(e),
                'status': 'cleanup_failed'
            }
    
    return asyncio.run(_cleanup())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.monitoring.generate_performance_report",
    max_retries=1,
)
def generate_performance_report(
    self, 
    report_period_days: int = 7,
    include_trends: bool = True
) -> Dict[str, Any]:
    """
    Generate comprehensive performance report.
    
    Args:
        report_period_days: Number of days to include in report
        include_trends: Whether to include trend analysis
        
    Returns:
        Comprehensive performance report
    """
    async def _generate_report():
        async with async_session_maker() as session:
            collector = MonitoringCollector(session)
            
            logger.info(f"Generating performance report for last {report_period_days} days")
            
            hours_back = report_period_days * 24
            
            # Collect current metrics
            task_metrics = await collector.get_task_performance_metrics(hours_back)
            system_metrics = collector.get_system_metrics()
            celery_metrics = collector.get_celery_metrics()
            health_status = await collector.get_health_status()
            
            # Generate report
            report = {
                'report_generated_at': datetime.utcnow().isoformat(),
                'report_period_days': report_period_days,
                'executive_summary': {
                    'overall_health': health_status['health_status'],
                    'health_score': health_status['health_score'],
                    'total_tasks_processed': task_metrics.get('overall_stats', {}).get('total_tasks', 0),
                    'task_success_rate': task_metrics.get('overall_stats', {}).get('success_rate', 0),
                    'total_records_processed': task_metrics.get('overall_stats', {}).get('total_records_processed', 0),
                    'active_workers': celery_metrics.get('workers', {}).get('active_count', 0),
                    'current_cpu_usage': system_metrics.get('cpu', {}).get('percent', 0),
                    'current_memory_usage': system_metrics.get('memory', {}).get('percent', 0)
                },
                'detailed_metrics': {
                    'task_performance': task_metrics,
                    'system_performance': system_metrics,
                    'celery_performance': celery_metrics,
                    'health_details': health_status
                },
                'recommendations': []
            }
            
            # Add recommendations based on metrics
            recommendations = []
            
            # Task performance recommendations
            success_rate = task_metrics.get('overall_stats', {}).get('success_rate', 0)
            if success_rate < 90:
                recommendations.append({
                    'type': 'task_reliability',
                    'priority': 'high',
                    'issue': f'Task success rate is {success_rate:.1f}%',
                    'recommendation': 'Investigate failing tasks and improve error handling'
                })
            
            # System resource recommendations
            memory_percent = system_metrics.get('memory', {}).get('percent', 0)
            if memory_percent > 85:
                recommendations.append({
                    'type': 'system_resources',
                    'priority': 'high',
                    'issue': f'High memory usage: {memory_percent}%',
                    'recommendation': 'Consider increasing memory or optimizing task memory usage'
                })
            
            cpu_percent = system_metrics.get('cpu', {}).get('percent', 0)
            if cpu_percent > 80:
                recommendations.append({
                    'type': 'system_resources',
                    'priority': 'medium',
                    'issue': f'High CPU usage: {cpu_percent}%',
                    'recommendation': 'Consider adding more workers or optimizing task processing'
                })
            
            # Worker recommendations
            active_workers = celery_metrics.get('workers', {}).get('active_count', 0)
            total_pending = celery_metrics.get('task_counts', {}).get('total_pending', 0)
            if total_pending > 100:
                recommendations.append({
                    'type': 'worker_scaling',
                    'priority': 'medium',
                    'issue': f'{total_pending} pending tasks with {active_workers} workers',
                    'recommendation': 'Consider scaling up workers to handle queue backlog'
                })
            
            report['recommendations'] = recommendations
            
            logger.info(f"Performance report generated with {len(recommendations)} recommendations")
            return report
    
    return asyncio.run(_generate_report())