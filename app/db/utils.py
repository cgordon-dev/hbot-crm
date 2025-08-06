"""Database Utilities for ClinicLead CRM

This module provides utility functions for database operations, backup,
maintenance, and monitoring.
"""

import asyncio
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import engine, get_database_url
from app.db.session import get_transaction_session


class DatabaseBackupManager:
    """Manages database backup operations with retention policies."""
    
    def __init__(self, backup_dir: str = "/app/backups"):
        """Initialize backup manager.
        
        Args:
            backup_dir: Directory to store backup files
        """
        self.backup_dir = Path(backup_dir)
        self.backup_dir.mkdir(parents=True, exist_ok=True)
    
    def create_backup(
        self,
        backup_name: Optional[str] = None,
        include_data: bool = True,
        compress: bool = True
    ) -> str:
        """Create a database backup.
        
        Args:
            backup_name: Custom backup name (auto-generated if None)
            include_data: Whether to include data or schema only
            compress: Whether to compress the backup file
            
        Returns:
            Path to the created backup file
            
        Raises:
            subprocess.CalledProcessError: If backup command fails
        """
        if backup_name is None:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            backup_name = f"cliniclead_backup_{timestamp}"
        
        # Add appropriate file extension
        if compress:
            backup_file = self.backup_dir / f"{backup_name}.sql.gz"
            compress_flag = "--compress=9"
        else:
            backup_file = self.backup_dir / f"{backup_name}.sql"
            compress_flag = None
        
        # Parse database URL for pg_dump
        db_url = get_database_url()
        if db_url.startswith("postgresql+asyncpg://"):
            db_url = db_url.replace("postgresql+asyncpg://", "postgresql://", 1)
        
        # Build pg_dump command
        cmd = ["pg_dump", db_url, "--verbose", "--no-owner", "--no-acl"]
        
        if not include_data:
            cmd.append("--schema-only")
        
        if compress_flag:
            cmd.append(compress_flag)
        
        cmd.extend(["-f", str(backup_file)])
        
        # Execute backup
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                check=True
            )
            print(f"Backup created successfully: {backup_file}")
            if result.stderr:
                print(f"pg_dump messages: {result.stderr}")
            
            return str(backup_file)
        
        except subprocess.CalledProcessError as e:
            error_msg = f"Backup failed: {e.stderr if e.stderr else str(e)}"
            print(error_msg)
            raise
    
    def restore_backup(self, backup_file: str, drop_existing: bool = False) -> None:
        """Restore database from backup file.
        
        Args:
            backup_file: Path to backup file
            drop_existing: Whether to drop existing database first
            
        Raises:
            subprocess.CalledProcessError: If restore command fails
            FileNotFoundError: If backup file doesn't exist
        """
        backup_path = Path(backup_file)
        if not backup_path.exists():
            raise FileNotFoundError(f"Backup file not found: {backup_file}")
        
        # Parse database URL for psql
        db_url = get_database_url()
        if db_url.startswith("postgresql+asyncpg://"):
            db_url = db_url.replace("postgresql+asyncpg://", "postgresql://", 1)
        
        # Drop existing database if requested
        if drop_existing:
            print("Dropping existing database...")
            # This would typically be done with dropdb command
            # For safety, we'll skip this in the example
        
        # Build restore command
        if backup_file.endswith('.gz'):
            cmd = ["gunzip", "-c", str(backup_path)]
            restore_cmd = ["psql", db_url, "--quiet"]
            
            # Use shell pipeline for compressed files
            full_cmd = f"gunzip -c {backup_path} | psql {db_url} --quiet"
            result = subprocess.run(
                full_cmd,
                shell=True,
                capture_output=True,
                text=True,
                check=True
            )
        else:
            cmd = ["psql", db_url, "--quiet", "-f", str(backup_path)]
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                check=True
            )
        
        print(f"Database restored from: {backup_file}")
        if result.stderr:
            print(f"psql messages: {result.stderr}")
    
    def cleanup_old_backups(self, keep_days: int = 30) -> List[str]:
        """Remove backup files older than specified days.
        
        Args:
            keep_days: Number of days to retain backups
            
        Returns:
            List of deleted backup file paths
        """
        cutoff_date = datetime.now() - timedelta(days=keep_days)
        deleted_files = []
        
        for backup_file in self.backup_dir.glob("*.sql*"):
            if backup_file.stat().st_mtime < cutoff_date.timestamp():
                backup_file.unlink()
                deleted_files.append(str(backup_file))
                print(f"Deleted old backup: {backup_file}")
        
        return deleted_files
    
    def list_backups(self) -> List[Dict[str, str]]:
        """List all available backup files.
        
        Returns:
            List of backup information dictionaries
        """
        backups = []
        
        for backup_file in sorted(self.backup_dir.glob("*.sql*")):
            stat = backup_file.stat()
            backups.append({
                "name": backup_file.name,
                "path": str(backup_file),
                "size": stat.st_size,
                "created": datetime.fromtimestamp(stat.st_mtime).isoformat(),
            })
        
        return backups


class DatabaseMaintenanceManager:
    """Manages database maintenance operations."""
    
    async def analyze_tables(self, session: AsyncSession, tables: Optional[List[str]] = None) -> Dict[str, str]:
        """Run ANALYZE on specified tables to update statistics.
        
        Args:
            session: Database session
            tables: List of table names (all tables if None)
            
        Returns:
            Dictionary of table names and operation results
        """
        results = {}
        
        if tables is None:
            # Get all table names
            table_query = text("""
                SELECT tablename 
                FROM pg_tables 
                WHERE schemaname = 'public'
                ORDER BY tablename
            """)
            result = await session.execute(table_query)
            tables = [row[0] for row in result.fetchall()]
        
        for table in tables:
            try:
                analyze_query = text(f"ANALYZE {table}")
                await session.execute(analyze_query)
                await session.commit()
                results[table] = "success"
                print(f"Analyzed table: {table}")
            except Exception as e:
                results[table] = f"error: {str(e)}"
                print(f"Failed to analyze table {table}: {e}")
        
        return results
    
    async def vacuum_tables(
        self,
        session: AsyncSession,
        tables: Optional[List[str]] = None,
        full: bool = False
    ) -> Dict[str, str]:
        """Run VACUUM on specified tables to reclaim space.
        
        Args:
            session: Database session
            tables: List of table names (all tables if None)
            full: Whether to run VACUUM FULL (locks table)
            
        Returns:
            Dictionary of table names and operation results
        """
        results = {}
        vacuum_type = "VACUUM FULL" if full else "VACUUM"
        
        if tables is None:
            # Get all table names
            table_query = text("""
                SELECT tablename 
                FROM pg_tables 
                WHERE schemaname = 'public'
                ORDER BY tablename
            """)
            result = await session.execute(table_query)
            tables = [row[0] for row in result.fetchall()]
        
        for table in tables:
            try:
                # VACUUM requires autocommit mode
                await session.commit()
                vacuum_query = text(f"{vacuum_type} {table}")
                await session.execute(vacuum_query)
                results[table] = "success"
                print(f"Vacuumed table: {table}")
            except Exception as e:
                results[table] = f"error: {str(e)}"
                print(f"Failed to vacuum table {table}: {e}")
        
        return results
    
    async def reindex_tables(self, session: AsyncSession, tables: Optional[List[str]] = None) -> Dict[str, str]:
        """Rebuild indexes on specified tables.
        
        Args:
            session: Database session
            tables: List of table names (all tables if None)
            
        Returns:
            Dictionary of table names and operation results
        """
        results = {}
        
        if tables is None:
            # Get all table names
            table_query = text("""
                SELECT tablename 
                FROM pg_tables 
                WHERE schemaname = 'public'
                ORDER BY tablename
            """)
            result = await session.execute(table_query)
            tables = [row[0] for row in result.fetchall()]
        
        for table in tables:
            try:
                reindex_query = text(f"REINDEX TABLE {table}")
                await session.execute(reindex_query)
                await session.commit()
                results[table] = "success"
                print(f"Reindexed table: {table}")
            except Exception as e:
                results[table] = f"error: {str(e)}"
                print(f"Failed to reindex table {table}: {e}")
        
        return results
    
    async def update_table_statistics(self, session: AsyncSession) -> Dict[str, any]:
        """Update database statistics for query optimization.
        
        Args:
            session: Database session
            
        Returns:
            Statistics update results
        """
        try:
            # Update all table statistics
            await session.execute(text("ANALYZE"))
            await session.commit()
            
            # Get updated statistics
            stats_query = text("""
                SELECT 
                    schemaname,
                    tablename,
                    n_tup_ins as inserts,
                    n_tup_upd as updates,
                    n_tup_del as deletes,
                    n_live_tup as live_tuples,
                    n_dead_tup as dead_tuples,
                    last_analyze,
                    last_autoanalyze
                FROM pg_stat_user_tables
                WHERE schemaname = 'public'
                ORDER BY tablename
            """)
            
            result = await session.execute(stats_query)
            stats = []
            for row in result.fetchall():
                stats.append(dict(row._mapping))
            
            return {
                "status": "success",
                "tables_analyzed": len(stats),
                "table_stats": stats
            }
            
        except Exception as e:
            return {
                "status": "error",
                "error": str(e)
            }


class DatabaseMonitor:
    """Monitors database performance and health."""
    
    async def get_connection_stats(self, session: AsyncSession) -> Dict[str, any]:
        """Get database connection statistics.
        
        Args:
            session: Database session
            
        Returns:
            Connection statistics
        """
        stats_query = text("""
            SELECT 
                datname as database_name,
                numbackends as active_connections,
                xact_commit as transactions_committed,
                xact_rollback as transactions_rolled_back,
                blks_read as blocks_read,
                blks_hit as blocks_hit,
                tup_returned as tuples_returned,
                tup_fetched as tuples_fetched,
                tup_inserted as tuples_inserted,
                tup_updated as tuples_updated,
                tup_deleted as tuples_deleted,
                stats_reset
            FROM pg_stat_database 
            WHERE datname = current_database()
        """)
        
        result = await session.execute(stats_query)
        row = result.fetchone()
        
        if row:
            stats = dict(row._mapping)
            
            # Calculate cache hit ratio
            blocks_read = stats.get('blocks_read', 0)
            blocks_hit = stats.get('blocks_hit', 0)
            total_blocks = blocks_read + blocks_hit
            
            if total_blocks > 0:
                stats['cache_hit_ratio'] = (blocks_hit / total_blocks) * 100
            else:
                stats['cache_hit_ratio'] = 0
            
            return stats
        
        return {}
    
    async def get_table_sizes(self, session: AsyncSession) -> List[Dict[str, any]]:
        """Get size information for all tables.
        
        Args:
            session: Database session
            
        Returns:
            List of table size information
        """
        size_query = text("""
            SELECT 
                tablename,
                pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) as total_size,
                pg_total_relation_size(schemaname||'.'||tablename) as total_size_bytes,
                pg_size_pretty(pg_relation_size(schemaname||'.'||tablename)) as table_size,
                pg_relation_size(schemaname||'.'||tablename) as table_size_bytes
            FROM pg_tables 
            WHERE schemaname = 'public'
            ORDER BY pg_total_relation_size(schemaname||'.'||tablename) DESC
        """)
        
        result = await session.execute(size_query)
        return [dict(row._mapping) for row in result.fetchall()]
    
    async def get_index_usage(self, session: AsyncSession) -> List[Dict[str, any]]:
        """Get index usage statistics.
        
        Args:
            session: Database session
            
        Returns:
            List of index usage information
        """
        index_query = text("""
            SELECT 
                schemaname,
                tablename,
                indexname,
                idx_tup_read as index_tuples_read,
                idx_tup_fetch as index_tuples_fetched,
                idx_scan as index_scans,
                pg_size_pretty(pg_relation_size(indexrelid)) as index_size
            FROM pg_stat_user_indexes
            WHERE schemaname = 'public'
            ORDER BY idx_scan DESC, tablename, indexname
        """)
        
        result = await session.execute(index_query)
        return [dict(row._mapping) for row in result.fetchall()]
    
    async def get_slow_queries(self, session: AsyncSession, limit: int = 10) -> List[Dict[str, any]]:
        """Get slow query statistics (requires pg_stat_statements).
        
        Args:
            session: Database session
            limit: Number of queries to return
            
        Returns:
            List of slow query information
        """
        try:
            slow_query = text(f"""
                SELECT 
                    query,
                    calls,
                    total_time,
                    mean_time,
                    max_time,
                    stddev_time,
                    rows
                FROM pg_stat_statements
                ORDER BY mean_time DESC
                LIMIT {limit}
            """)
            
            result = await session.execute(slow_query)
            return [dict(row._mapping) for row in result.fetchall()]
            
        except Exception:
            # pg_stat_statements extension not available
            return []


# Utility functions for common operations
async def run_maintenance(
    analyze: bool = True,
    vacuum: bool = False,
    reindex: bool = False,
    vacuum_full: bool = False
) -> Dict[str, any]:
    """Run database maintenance operations.
    
    Args:
        analyze: Whether to run ANALYZE
        vacuum: Whether to run VACUUM
        reindex: Whether to reindex tables
        vacuum_full: Whether to run VACUUM FULL (locks tables)
        
    Returns:
        Maintenance operation results
    """
    maintenance_mgr = DatabaseMaintenanceManager()
    results = {}
    
    async with get_transaction_session() as session:
        if analyze:
            print("Running ANALYZE on all tables...")
            results['analyze'] = await maintenance_mgr.analyze_tables(session)
        
        if vacuum or vacuum_full:
            print(f"Running {'VACUUM FULL' if vacuum_full else 'VACUUM'} on all tables...")
            results['vacuum'] = await maintenance_mgr.vacuum_tables(
                session, full=vacuum_full
            )
        
        if reindex:
            print("Reindexing all tables...")
            results['reindex'] = await maintenance_mgr.reindex_tables(session)
    
    return results


async def health_check() -> Dict[str, any]:
    """Perform comprehensive database health check.
    
    Returns:
        Health check results
    """
    monitor = DatabaseMonitor()
    health_status = {
        "timestamp": datetime.now().isoformat(),
        "status": "healthy",
        "issues": []
    }
    
    try:
        async with get_transaction_session() as session:
            # Check basic connectivity
            await session.execute(text("SELECT 1"))
            
            # Get connection stats
            conn_stats = await monitor.get_connection_stats(session)
            health_status["connection_stats"] = conn_stats
            
            # Check cache hit ratio
            if conn_stats.get('cache_hit_ratio', 0) < 95:
                health_status["issues"].append(
                    f"Low cache hit ratio: {conn_stats.get('cache_hit_ratio', 0):.2f}%"
                )
            
            # Get table sizes
            table_sizes = await monitor.get_table_sizes(session)
            health_status["table_sizes"] = table_sizes[:5]  # Top 5 tables
            
            # Check for very large tables
            for table in table_sizes:
                if table['total_size_bytes'] > 1_000_000_000:  # 1GB
                    health_status["issues"].append(
                        f"Large table detected: {table['tablename']} ({table['total_size']})"
                    )
            
            # Get index usage
            index_usage = await monitor.get_index_usage(session)
            unused_indexes = [idx for idx in index_usage if idx['index_scans'] == 0]
            
            if unused_indexes:
                health_status["unused_indexes"] = len(unused_indexes)
                health_status["issues"].append(
                    f"{len(unused_indexes)} unused indexes detected"
                )
    
    except Exception as e:
        health_status["status"] = "unhealthy"
        health_status["error"] = str(e)
    
    if health_status["issues"]:
        health_status["status"] = "warning"
    
    return health_status