"""
Maintenance Tasks

Tasks for system maintenance including cleanup operations, database optimization,
and periodic maintenance tasks.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any

from sqlalchemy import select, delete, update, func, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.etl import ETLTaskLog, ETLJobStatus
from app.models.clinic import Clinic
from app.tasks.base import BaseETLTask

logger = get_logger(__name__)


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.maintenance.cleanup_old_task_logs",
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
            
            # Count records to be deleted (excluding running tasks)
            count_result = await session.execute(
                select(func.count(ETLTaskLog.id)).where(
                    ETLTaskLog.created_at < cutoff_date,
                    ETLTaskLog.status != ETLJobStatus.RUNNING.value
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
            
            # Delete old records (preserve running tasks)
            delete_result = await session.execute(
                delete(ETLTaskLog).where(
                    ETLTaskLog.created_at < cutoff_date,
                    ETLTaskLog.status != ETLJobStatus.RUNNING.value
                )
            )
            
            deleted_count = delete_result.rowcount
            await session.commit()
            
            logger.info(f"Cleaned up {deleted_count} old task log records")
            return {
                'records_deleted': deleted_count,
                'cutoff_date': cutoff_date.isoformat(),
                'status': 'cleanup_completed'
            }
    
    return asyncio.run(_cleanup())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.maintenance.cleanup_old_results",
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
        async with async_session_maker() as session:
            logger.info(f"Cleaning up Celery results older than {days_old} days")
            
            try:
                # Clean up celery result tables if using database backend
                cutoff_date = datetime.utcnow() - timedelta(days=days_old)
                
                # This assumes database result backend - adjust for your setup
                cleanup_queries = [
                    "DELETE FROM celery_taskmeta WHERE date_done < :cutoff_date",
                    "DELETE FROM celery_tasksetmeta WHERE date_done < :cutoff_date"
                ]
                
                total_cleaned = 0
                
                for query in cleanup_queries:
                    try:
                        result = await session.execute(
                            text(query),
                            {'cutoff_date': cutoff_date}
                        )
                        total_cleaned += result.rowcount
                    except Exception as e:
                        logger.warning(f"Could not execute cleanup query '{query}': {str(e)}")
                
                await session.commit()
                
                logger.info(f"Cleaned up {total_cleaned} old result records")
                return {
                    'results_cleaned': total_cleaned,
                    'days_old_threshold': days_old,
                    'cutoff_date': cutoff_date.isoformat(),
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
    name="app.tasks.maintenance.optimize_database",
    max_retries=1,
)
def optimize_database(self) -> Dict[str, Any]:
    """
    Perform database optimization operations.
    
    Returns:
        Optimization operation results
    """
    async def _optimize():
        async with async_session_maker() as session:
            logger.info("Starting database optimization")
            
            optimization_results = {
                'vacuum_operations': [],
                'reindex_operations': [],
                'analyze_operations': [],
                'total_time_seconds': 0
            }
            
            start_time = datetime.utcnow()
            
            try:
                # List of tables to optimize
                tables_to_optimize = [
                    'clinics',
                    'etl_task_logs',
                    'data_sources',
                    'reviews'
                ]
                
                for table in tables_to_optimize:
                    try:
                        # Vacuum table
                        logger.info(f"Vacuuming table: {table}")
                        await session.execute(text(f"VACUUM ANALYZE {table}"))
                        optimization_results['vacuum_operations'].append({
                            'table': table,
                            'operation': 'vacuum_analyze',
                            'status': 'completed'
                        })
                        
                    except Exception as e:
                        logger.error(f"Error optimizing table {table}: {str(e)}")
                        optimization_results['vacuum_operations'].append({
                            'table': table,
                            'operation': 'vacuum_analyze',
                            'status': 'failed',
                            'error': str(e)
                        })
                
                # Update table statistics
                try:
                    logger.info("Updating database statistics")
                    await session.execute(text("ANALYZE"))
                    optimization_results['analyze_operations'].append({
                        'operation': 'global_analyze',
                        'status': 'completed'
                    })
                except Exception as e:
                    logger.error(f"Error updating statistics: {str(e)}")
                    optimization_results['analyze_operations'].append({
                        'operation': 'global_analyze',
                        'status': 'failed',
                        'error': str(e)
                    })
                
                await session.commit()
                
                end_time = datetime.utcnow()
                optimization_results['total_time_seconds'] = (end_time - start_time).total_seconds()
                
                logger.info(f"Database optimization completed in {optimization_results['total_time_seconds']} seconds")
                return optimization_results
                
            except Exception as e:
                logger.error(f"Database optimization failed: {str(e)}")
                return {
                    'error': str(e),
                    'status': 'failed',
                    'total_time_seconds': (datetime.utcnow() - start_time).total_seconds()
                }
    
    return asyncio.run(_optimize())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.maintenance.cleanup_duplicate_records",
    max_retries=1,
)
def cleanup_duplicate_records(self, dry_run: bool = True) -> Dict[str, Any]:
    """
    Clean up duplicate clinic records that may have been missed by deduplication.
    
    Args:
        dry_run: If True, only identify duplicates without deleting
        
    Returns:
        Cleanup operation results
    """
    async def _cleanup():
        async with async_session_maker() as session:
            logger.info(f"Cleaning up duplicate records (dry_run={dry_run})")
            
            # Find potential duplicates by NPI
            duplicates_query = """
            SELECT npi, COUNT(*) as count, array_agg(id) as clinic_ids
            FROM clinics 
            WHERE is_active = true 
            GROUP BY npi 
            HAVING COUNT(*) > 1
            ORDER BY count DESC
            """
            
            result = await session.execute(text(duplicates_query))
            duplicate_groups = result.fetchall()
            
            cleanup_stats = {
                'duplicate_groups_found': len(duplicate_groups),
                'total_duplicate_records': 0,
                'records_to_cleanup': 0,
                'records_cleaned': 0,
                'dry_run': dry_run,
                'duplicate_details': []
            }
            
            for group in duplicate_groups:
                npi = group.npi
                count = group.count
                clinic_ids = group.clinic_ids
                
                cleanup_stats['total_duplicate_records'] += count
                cleanup_stats['records_to_cleanup'] += (count - 1)  # Keep one record
                
                # Get details for the duplicate group
                clinics_result = await session.execute(
                    select(Clinic).where(Clinic.id.in_(clinic_ids))
                )
                clinics = clinics_result.scalars().all()
                
                # Sort by creation date to keep the oldest
                clinics_sorted = sorted(clinics, key=lambda c: c.created_at)
                
                primary_clinic = clinics_sorted[0]  # Keep the first/oldest
                duplicates_to_remove = clinics_sorted[1:]  # Remove the rest
                
                duplicate_detail = {
                    'npi': npi,
                    'total_count': count,
                    'primary_clinic_id': primary_clinic.id,
                    'primary_clinic_name': primary_clinic.name,
                    'duplicate_ids': [c.id for c in duplicates_to_remove],
                    'duplicate_names': [c.name for c in duplicates_to_remove]
                }
                
                cleanup_stats['duplicate_details'].append(duplicate_detail)
                
                # Perform cleanup if not dry run
                if not dry_run:
                    for duplicate in duplicates_to_remove:
                        # Mark as inactive instead of deleting to preserve referential integrity
                        await session.execute(
                            update(Clinic)
                            .where(Clinic.id == duplicate.id)
                            .values(
                                is_active=False,
                                archived_at=datetime.utcnow(),
                                archived_reason='duplicate_cleanup',
                                merged_into_clinic_id=primary_clinic.id
                            )
                        )
                        cleanup_stats['records_cleaned'] += 1
            
            if not dry_run:
                await session.commit()
                logger.info(f"Cleaned up {cleanup_stats['records_cleaned']} duplicate records")
            else:
                logger.info(f"Found {cleanup_stats['records_to_cleanup']} duplicate records to clean up")
            
            return cleanup_stats
    
    return asyncio.run(_cleanup())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.maintenance.update_clinic_statistics",
    max_retries=1,
)
def update_clinic_statistics(self) -> Dict[str, Any]:
    """
    Update clinic-related statistics and derived fields.
    
    Returns:
        Statistics update results
    """
    async def _update_stats():
        async with async_session_maker() as session:
            logger.info("Updating clinic statistics")
            
            stats = {
                'total_clinics': 0,
                'active_clinics': 0,
                'geocoded_clinics': 0,
                'scored_clinics': 0,
                'high_potential_clinics': 0,
                'state_distribution': {},
                'specialty_distribution': {},
                'quality_distribution': {}
            }
            
            try:
                # Basic clinic statistics
                total_result = await session.execute(
                    select(func.count(Clinic.id))
                )
                stats['total_clinics'] = total_result.scalar()
                
                active_result = await session.execute(
                    select(func.count(Clinic.id)).where(Clinic.is_active == True)
                )
                stats['active_clinics'] = active_result.scalar()
                
                geocoded_result = await session.execute(
                    select(func.count(Clinic.id)).where(
                        Clinic.is_active == True,
                        Clinic.latitude.is_not(None),
                        Clinic.longitude.is_not(None)
                    )
                )
                stats['geocoded_clinics'] = geocoded_result.scalar()
                
                scored_result = await session.execute(
                    select(func.count(Clinic.id)).where(
                        Clinic.is_active == True,
                        Clinic.hbot_potential_score.is_not(None)
                    )
                )
                stats['scored_clinics'] = scored_result.scalar()
                
                high_potential_result = await session.execute(
                    select(func.count(Clinic.id)).where(
                        Clinic.is_active == True,
                        Clinic.hbot_potential_score >= 0.7
                    )
                )
                stats['high_potential_clinics'] = high_potential_result.scalar()
                
                # State distribution
                state_result = await session.execute(
                    select(
                        Clinic.state,
                        func.count(Clinic.id).label('count')
                    ).where(
                        Clinic.is_active == True,
                        Clinic.state.is_not(None)
                    ).group_by(Clinic.state).order_by(func.count(Clinic.id).desc())
                )
                
                for row in state_result.fetchall():
                    stats['state_distribution'][row.state] = row.count
                
                # Specialty distribution (top 10)
                specialty_result = await session.execute(
                    select(
                        Clinic.primary_taxonomy,
                        func.count(Clinic.id).label('count')
                    ).where(
                        Clinic.is_active == True,
                        Clinic.primary_taxonomy.is_not(None)
                    ).group_by(Clinic.primary_taxonomy).order_by(func.count(Clinic.id).desc()).limit(10)
                )
                
                for row in specialty_result.fetchall():
                    stats['specialty_distribution'][row.primary_taxonomy] = row.count
                
                # Quality grade distribution
                quality_result = await session.execute(
                    select(
                        Clinic.quality_grade,
                        func.count(Clinic.id).label('count')
                    ).where(
                        Clinic.is_active == True,
                        Clinic.quality_grade.is_not(None)
                    ).group_by(Clinic.quality_grade).order_by(Clinic.quality_grade)
                )
                
                for row in quality_result.fetchall():
                    stats['quality_distribution'][row.quality_grade] = row.count
                
                logger.info(f"Clinic statistics updated: {stats}")
                return stats
                
            except Exception as e:
                logger.error(f"Error updating clinic statistics: {str(e)}")
                return {'error': str(e), 'status': 'failed'}
    
    return asyncio.run(_update_stats())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.maintenance.archive_old_data",
    max_retries=1,
)
def archive_old_data(self, days_old: int = 365) -> Dict[str, Any]:
    """
    Archive very old data that's no longer actively needed.
    
    Args:
        days_old: Age threshold for archiving in days
        
    Returns:
        Archival operation results
    """
    async def _archive():
        async with async_session_maker() as session:
            logger.info(f"Archiving data older than {days_old} days")
            
            cutoff_date = datetime.utcnow() - timedelta(days=days_old)
            
            archive_stats = {
                'cutoff_date': cutoff_date.isoformat(),
                'task_logs_archived': 0,
                'inactive_clinics_archived': 0,
                'total_archived': 0
            }
            
            try:
                # Archive very old completed task logs
                old_logs_result = await session.execute(
                    update(ETLTaskLog)
                    .where(
                        ETLTaskLog.completed_at < cutoff_date,
                        ETLTaskLog.status.in_([
                            ETLJobStatus.COMPLETED.value,
                            ETLJobStatus.FAILED.value,
                            ETLJobStatus.CANCELLED.value
                        ])
                    )
                    .values(
                        metadata=func.jsonb_set(
                            ETLTaskLog.metadata,
                            '{archived}',
                            'true'
                        )
                    )
                )
                archive_stats['task_logs_archived'] = old_logs_result.rowcount
                
                # Archive old inactive clinic records
                old_clinics_result = await session.execute(
                    update(Clinic)
                    .where(
                        Clinic.is_active == False,
                        Clinic.updated_at < cutoff_date
                    )
                    .values(
                        metadata=func.jsonb_set(
                            Clinic.metadata,
                            '{archived}',
                            'true'
                        )
                    )
                )
                archive_stats['inactive_clinics_archived'] = old_clinics_result.rowcount
                
                archive_stats['total_archived'] = (
                    archive_stats['task_logs_archived'] + 
                    archive_stats['inactive_clinics_archived']
                )
                
                await session.commit()
                
                logger.info(f"Archived {archive_stats['total_archived']} old records")
                return archive_stats
                
            except Exception as e:
                logger.error(f"Error archiving old data: {str(e)}")
                return {
                    'error': str(e),
                    'status': 'failed',
                    'cutoff_date': cutoff_date.isoformat()
                }
    
    return asyncio.run(_archive())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.maintenance.system_health_check",
    max_retries=1,
)
def system_health_check(self) -> Dict[str, Any]:
    """
    Comprehensive system health check.
    
    Returns:
        System health status and recommendations
    """
    async def _health_check():
        async with async_session_maker() as session:
            logger.info("Starting comprehensive system health check")
            
            health_report = {
                'timestamp': datetime.utcnow().isoformat(),
                'overall_status': 'healthy',
                'checks': {},
                'issues': [],
                'recommendations': []
            }
            
            try:
                # Database connectivity check
                try:
                    await session.execute(text("SELECT 1"))
                    health_report['checks']['database_connectivity'] = {
                        'status': 'healthy',
                        'message': 'Database connection successful'
                    }
                except Exception as e:
                    health_report['checks']['database_connectivity'] = {
                        'status': 'critical',
                        'message': f'Database connection failed: {str(e)}'
                    }
                    health_report['overall_status'] = 'critical'
                    health_report['issues'].append('Database connectivity failure')
                
                # Recent task failures check
                recent_cutoff = datetime.utcnow() - timedelta(hours=24)
                failure_result = await session.execute(
                    select(func.count(ETLTaskLog.id)).where(
                        ETLTaskLog.created_at >= recent_cutoff,
                        ETLTaskLog.status == ETLJobStatus.FAILED.value
                    )
                )
                recent_failures = failure_result.scalar()
                
                if recent_failures < 5:
                    health_report['checks']['recent_task_failures'] = {
                        'status': 'healthy',
                        'message': f'{recent_failures} task failures in last 24 hours'
                    }
                elif recent_failures < 20:
                    health_report['checks']['recent_task_failures'] = {
                        'status': 'warning',
                        'message': f'{recent_failures} task failures in last 24 hours'
                    }
                    if health_report['overall_status'] == 'healthy':
                        health_report['overall_status'] = 'warning'
                    health_report['issues'].append(f'Elevated task failure rate: {recent_failures} failures')
                else:
                    health_report['checks']['recent_task_failures'] = {
                        'status': 'critical',
                        'message': f'{recent_failures} task failures in last 24 hours'
                    }
                    health_report['overall_status'] = 'critical'
                    health_report['issues'].append(f'High task failure rate: {recent_failures} failures')
                
                # Data freshness check
                latest_task_result = await session.execute(
                    select(func.max(ETLTaskLog.created_at)).where(
                        ETLTaskLog.status == ETLJobStatus.COMPLETED.value
                    )
                )
                latest_task_time = latest_task_result.scalar()
                
                if latest_task_time:
                    hours_since_last_task = (datetime.utcnow() - latest_task_time).total_seconds() / 3600
                    
                    if hours_since_last_task < 24:
                        health_report['checks']['data_freshness'] = {
                            'status': 'healthy',
                            'message': f'Last successful task: {hours_since_last_task:.1f} hours ago'
                        }
                    elif hours_since_last_task < 72:
                        health_report['checks']['data_freshness'] = {
                            'status': 'warning',
                            'message': f'Last successful task: {hours_since_last_task:.1f} hours ago'
                        }
                        if health_report['overall_status'] == 'healthy':
                            health_report['overall_status'] = 'warning'
                        health_report['issues'].append('Data may be stale')
                    else:
                        health_report['checks']['data_freshness'] = {
                            'status': 'critical',
                            'message': f'Last successful task: {hours_since_last_task:.1f} hours ago'
                        }
                        health_report['overall_status'] = 'critical'
                        health_report['issues'].append('Data is stale')
                
                # Generate recommendations
                if health_report['issues']:
                    if 'Database connectivity failure' in health_report['issues']:
                        health_report['recommendations'].append('Check database server status and network connectivity')
                    
                    if any('task failure' in issue for issue in health_report['issues']):
                        health_report['recommendations'].append('Review failed task logs and implement error handling improvements')
                    
                    if 'Data is stale' in health_report['issues']:
                        health_report['recommendations'].append('Check scheduled task execution and worker availability')
                
                logger.info(f"System health check completed: {health_report['overall_status']}")
                return health_report
                
            except Exception as e:
                logger.error(f"System health check failed: {str(e)}")
                return {
                    'timestamp': datetime.utcnow().isoformat(),
                    'overall_status': 'error',
                    'error': str(e),
                    'checks': {},
                    'issues': ['Health check execution failed'],
                    'recommendations': ['Investigate health check system']
                }
    
    return asyncio.run(_health_check())