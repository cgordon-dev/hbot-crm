#!/usr/bin/env python3
"""Database Administration Script for ClinicLead CRM

This script provides command-line tools for database administration including:
- Backup and restore operations
- Database maintenance (VACUUM, ANALYZE, REINDEX)
- Health monitoring and diagnostics
- Migration management
- Performance tuning recommendations

Usage:
    python scripts/db_admin.py backup [--compress] [--name BACKUP_NAME]
    python scripts/db_admin.py restore BACKUP_FILE [--drop-existing]
    python scripts/db_admin.py maintenance [--analyze] [--vacuum] [--reindex]
    python scripts/db_admin.py health
    python scripts/db_admin.py migrate [--upgrade|--downgrade] [--revision REV]
    python scripts/db_admin.py monitor
"""

import argparse
import asyncio
import os
import sys
from pathlib import Path

# Add the project root to the Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from app.db.utils import (
    DatabaseBackupManager,
    DatabaseMaintenanceManager, 
    DatabaseMonitor,
    health_check,
    run_maintenance
)
from app.db.session import get_transaction_session


async def backup_command(args):
    """Execute backup command."""
    backup_mgr = DatabaseBackupManager()
    
    try:
        backup_file = backup_mgr.create_backup(
            backup_name=args.name,
            include_data=not args.schema_only,
            compress=args.compress
        )
        print(f"✅ Backup completed: {backup_file}")
        
        # Optional: cleanup old backups
        if args.cleanup:
            deleted = backup_mgr.cleanup_old_backups(keep_days=args.keep_days)
            if deleted:
                print(f"🗑️  Cleaned up {len(deleted)} old backup files")
        
    except Exception as e:
        print(f"❌ Backup failed: {e}")
        sys.exit(1)


async def restore_command(args):
    """Execute restore command."""
    backup_mgr = DatabaseBackupManager()
    
    if not Path(args.backup_file).exists():
        print(f"❌ Backup file not found: {args.backup_file}")
        sys.exit(1)
    
    # Confirmation prompt for destructive operation
    if not args.yes:
        response = input(f"⚠️  This will restore from {args.backup_file}. Continue? (y/N): ")
        if response.lower() != 'y':
            print("Restore cancelled.")
            return
    
    try:
        backup_mgr.restore_backup(
            backup_file=args.backup_file,
            drop_existing=args.drop_existing
        )
        print(f"✅ Database restored from: {args.backup_file}")
        
    except Exception as e:
        print(f"❌ Restore failed: {e}")
        sys.exit(1)


async def maintenance_command(args):
    """Execute maintenance command."""
    print("🔧 Starting database maintenance...")
    
    try:
        results = await run_maintenance(
            analyze=args.analyze or args.all,
            vacuum=args.vacuum or args.all,
            reindex=args.reindex or args.all,
            vacuum_full=args.vacuum_full
        )
        
        # Report results
        for operation, table_results in results.items():
            successful = sum(1 for result in table_results.values() if result == "success")
            total = len(table_results)
            print(f"✅ {operation.upper()}: {successful}/{total} tables processed successfully")
            
            # Show any errors
            errors = {table: result for table, result in table_results.items() 
                     if result != "success"}
            if errors:
                for table, error in errors.items():
                    print(f"   ❌ {table}: {error}")
        
        print("🔧 Maintenance completed!")
        
    except Exception as e:
        print(f"❌ Maintenance failed: {e}")
        sys.exit(1)


async def health_command(args):
    """Execute health check command."""
    print("🏥 Running database health check...")
    
    try:
        health_status = await health_check()
        
        # Display results
        print(f"Status: {'✅ ' + health_status['status'].upper() if health_status['status'] == 'healthy' else '⚠️ ' + health_status['status'].upper()}")
        print(f"Timestamp: {health_status['timestamp']}")
        
        # Connection statistics
        if 'connection_stats' in health_status:
            stats = health_status['connection_stats']
            print(f"\n📊 Connection Statistics:")
            print(f"  Active connections: {stats.get('active_connections', 'N/A')}")
            print(f"  Cache hit ratio: {stats.get('cache_hit_ratio', 0):.2f}%")
            print(f"  Transactions committed: {stats.get('transactions_committed', 'N/A'):,}")
            print(f"  Transactions rolled back: {stats.get('transactions_rolled_back', 'N/A'):,}")
        
        # Table sizes
        if 'table_sizes' in health_status:
            print(f"\n📋 Largest Tables:")
            for table in health_status['table_sizes']:
                print(f"  {table['tablename']}: {table['total_size']}")
        
        # Issues
        if health_status.get('issues'):
            print(f"\n⚠️  Issues Found:")
            for issue in health_status['issues']:
                print(f"  • {issue}")
        
        # Unused indexes
        if 'unused_indexes' in health_status:
            print(f"\n🗂️  Unused indexes: {health_status['unused_indexes']}")
        
        if health_status['status'] != 'healthy':
            sys.exit(1)
        
    except Exception as e:
        print(f"❌ Health check failed: {e}")
        sys.exit(1)


async def monitor_command(args):
    """Execute monitoring command."""
    monitor = DatabaseMonitor()
    
    try:
        async with get_transaction_session() as session:
            print("📈 Database Performance Monitor\n")
            
            # Connection stats
            conn_stats = await monitor.get_connection_stats(session)
            print("📊 Connection Statistics:")
            print(f"  Database: {conn_stats.get('database_name', 'N/A')}")
            print(f"  Active connections: {conn_stats.get('active_connections', 'N/A')}")
            print(f"  Cache hit ratio: {conn_stats.get('cache_hit_ratio', 0):.2f}%")
            print(f"  Tuples inserted: {conn_stats.get('tuples_inserted', 'N/A'):,}")
            print(f"  Tuples updated: {conn_stats.get('tuples_updated', 'N/A'):,}")
            print(f"  Tuples deleted: {conn_stats.get('tuples_deleted', 'N/A'):,}")
            
            # Table sizes
            print(f"\n📋 Table Sizes:")
            table_sizes = await monitor.get_table_sizes(session)
            for table in table_sizes[:10]:  # Top 10 tables
                print(f"  {table['tablename']:<20} {table['total_size']:>10}")
            
            # Index usage
            print(f"\n🗂️  Index Usage (Top 10):")
            index_usage = await monitor.get_index_usage(session)
            for idx in index_usage[:10]:
                scans = idx['index_scans'] or 0
                print(f"  {idx['tablename']}.{idx['indexname']:<30} {scans:>8} scans")
            
            # Unused indexes
            unused = [idx for idx in index_usage if idx['index_scans'] == 0]
            if unused:
                print(f"\n🚫 Unused Indexes ({len(unused)}):")
                for idx in unused[:5]:  # Show first 5
                    print(f"  {idx['tablename']}.{idx['indexname']}")
                if len(unused) > 5:
                    print(f"  ... and {len(unused) - 5} more")
            
            # Slow queries
            slow_queries = await monitor.get_slow_queries(session, limit=5)
            if slow_queries:
                print(f"\n🐌 Slow Queries:")
                for i, query in enumerate(slow_queries, 1):
                    print(f"  {i}. Mean time: {query['mean_time']:.2f}ms, Calls: {query['calls']}")
                    print(f"     {query['query'][:80]}...")
    
    except Exception as e:
        print(f"❌ Monitoring failed: {e}")
        sys.exit(1)


def migrate_command(args):
    """Execute migration command."""
    import subprocess
    
    try:
        if args.upgrade:
            cmd = ["alembic", "upgrade", args.revision or "head"]
        elif args.downgrade:
            if not args.revision:
                print("❌ Revision required for downgrade")
                sys.exit(1)
            cmd = ["alembic", "downgrade", args.revision]
        else:
            # Default: show current revision
            cmd = ["alembic", "current"]
        
        print(f"🗄️  Running: {' '.join(cmd)}")
        result = subprocess.run(cmd, capture_output=True, text=True)
        
        if result.stdout:
            print(result.stdout)
        if result.stderr:
            print(result.stderr)
        
        if result.returncode != 0:
            print(f"❌ Migration failed with exit code {result.returncode}")
            sys.exit(1)
        else:
            print("✅ Migration completed successfully")
    
    except Exception as e:
        print(f"❌ Migration failed: {e}")
        sys.exit(1)


def list_backups_command(args):
    """List available backups."""
    backup_mgr = DatabaseBackupManager()
    backups = backup_mgr.list_backups()
    
    if not backups:
        print("No backups found.")
        return
    
    print(f"📦 Available Backups ({len(backups)}):\n")
    for backup in backups:
        size_mb = backup['size'] / (1024 * 1024)
        print(f"  {backup['name']:<40} {size_mb:>8.1f}MB  {backup['created']}")


def main():
    """Main command-line interface."""
    parser = argparse.ArgumentParser(
        description="ClinicLead CRM Database Administration Tool",
        formatter_class=argparse.RawDescriptionHelpFormatter
    )
    
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Backup command
    backup_parser = subparsers.add_parser('backup', help='Create database backup')
    backup_parser.add_argument('--name', help='Custom backup name')
    backup_parser.add_argument('--compress', action='store_true', help='Compress backup file')
    backup_parser.add_argument('--schema-only', action='store_true', help='Backup schema only')
    backup_parser.add_argument('--cleanup', action='store_true', help='Clean up old backups')
    backup_parser.add_argument('--keep-days', type=int, default=30, help='Days to keep backups')
    
    # Restore command
    restore_parser = subparsers.add_parser('restore', help='Restore database from backup')
    restore_parser.add_argument('backup_file', help='Path to backup file')
    restore_parser.add_argument('--drop-existing', action='store_true', help='Drop existing database')
    restore_parser.add_argument('-y', '--yes', action='store_true', help='Skip confirmation prompt')
    
    # Maintenance command
    maint_parser = subparsers.add_parser('maintenance', help='Run database maintenance')
    maint_parser.add_argument('--analyze', action='store_true', help='Run ANALYZE')
    maint_parser.add_argument('--vacuum', action='store_true', help='Run VACUUM')
    maint_parser.add_argument('--vacuum-full', action='store_true', help='Run VACUUM FULL')
    maint_parser.add_argument('--reindex', action='store_true', help='Rebuild indexes')
    maint_parser.add_argument('--all', action='store_true', help='Run all maintenance operations')
    
    # Health command
    subparsers.add_parser('health', help='Check database health')
    
    # Monitor command
    subparsers.add_parser('monitor', help='Show database performance metrics')
    
    # Migration command
    migrate_parser = subparsers.add_parser('migrate', help='Run database migrations')
    migrate_parser.add_argument('--upgrade', action='store_true', help='Upgrade to latest migration')
    migrate_parser.add_argument('--downgrade', action='store_true', help='Downgrade migration')
    migrate_parser.add_argument('--revision', help='Target revision')
    
    # List backups command
    subparsers.add_parser('list-backups', help='List available backups')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        sys.exit(1)
    
    # Async commands
    if args.command in ['backup', 'restore', 'maintenance', 'health', 'monitor']:
        command_map = {
            'backup': backup_command,
            'restore': restore_command,
            'maintenance': maintenance_command,
            'health': health_command,
            'monitor': monitor_command,
        }
        asyncio.run(command_map[args.command](args))
    
    # Sync commands
    elif args.command == 'migrate':
        migrate_command(args)
    elif args.command == 'list-backups':
        list_backups_command(args)


if __name__ == '__main__':
    main()