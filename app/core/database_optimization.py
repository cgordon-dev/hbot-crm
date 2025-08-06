"""Database Query Optimization for ClinicLead CRM

This module provides query analysis, optimization recommendations, index management,
connection pooling optimization, and performance monitoring for PostgreSQL.
"""

import asyncio
import time
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple, Union

from sqlalchemy import Index, MetaData, Table, create_engine, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Query
from sqlalchemy.sql import Select

from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.base import Base
from app.db.session import async_session_maker

logger = get_logger(__name__)
settings = get_settings()


class QueryStats:
    """Track query performance statistics."""
    
    def __init__(self):
        self.query_times: Dict[str, List[float]] = defaultdict(list)
        self.query_counts: Dict[str, int] = defaultdict(int)
        self.slow_queries: List[Dict[str, Any]] = []
        self.index_usage: Dict[str, int] = defaultdict(int)
        self.table_stats: Dict[str, Dict[str, Any]] = defaultdict(dict)
    
    def record_query(
        self,
        query: str,
        execution_time: float,
        rows_returned: int = 0,
        execution_plan: Optional[str] = None,
    ) -> None:
        """Record query execution statistics."""
        query_hash = self._hash_query(query)
        
        self.query_times[query_hash].append(execution_time)
        self.query_counts[query_hash] += 1
        
        # Track slow queries (> 100ms)
        if execution_time > 0.1:
            self.slow_queries.append({
                "query": query,
                "execution_time": execution_time,
                "rows_returned": rows_returned,
                "timestamp": datetime.utcnow(),
                "execution_plan": execution_plan,
            })
            
            # Keep only last 1000 slow queries
            if len(self.slow_queries) > 1000:
                self.slow_queries = self.slow_queries[-1000:]
    
    def _hash_query(self, query: str) -> str:
        """Generate hash for query normalization."""
        # Remove values to normalize similar queries
        import re
        normalized = re.sub(r'\b\d+\b', '?', query)
        normalized = re.sub(r"'[^']*'", '?', normalized)
        return normalized[:200]  # Truncate for hash
    
    def get_top_slow_queries(self, limit: int = 10) -> List[Dict[str, Any]]:
        """Get top slow queries by average execution time."""
        query_stats = []
        
        for query_hash, times in self.query_times.items():
            if times:
                avg_time = sum(times) / len(times)
                query_stats.append({
                    "query": query_hash,
                    "avg_time": avg_time,
                    "count": self.query_counts[query_hash],
                    "total_time": sum(times),
                })
        
        # Sort by total time spent
        query_stats.sort(key=lambda x: x["total_time"], reverse=True)
        return query_stats[:limit]


class DatabaseOptimizer:
    """Database query optimization and performance monitoring."""
    
    def __init__(self):
        self.stats = QueryStats()
        self._monitoring_enabled = False
        self._optimization_cache: Dict[str, Dict[str, Any]] = {}
    
    async def analyze_query(
        self,
        session: AsyncSession,
        query: Union[str, Select],
        explain_analyze: bool = True,
    ) -> Dict[str, Any]:
        """
        Analyze query performance and provide optimization recommendations.
        
        Args:
            session: Database session
            query: SQL query or SQLAlchemy select
            explain_analyze: Run EXPLAIN ANALYZE (executes query)
        
        Returns:
            Analysis results with recommendations
        """
        # Convert SQLAlchemy query to SQL if needed
        if not isinstance(query, str):
            query_str = str(query.compile(
                dialect=postgresql.dialect(),
                compile_kwargs={"literal_binds": True}
            ))
        else:
            query_str = query
        
        analysis = {
            "query": query_str,
            "execution_plan": None,
            "recommendations": [],
            "estimated_cost": None,
            "actual_time": None,
            "index_suggestions": [],
            "statistics": {},
        }
        
        try:
            # Get query execution plan
            explain_query = f"EXPLAIN (ANALYZE {'true' if explain_analyze else 'false'}, BUFFERS true, FORMAT JSON) {query_str}"
            result = await session.execute(text(explain_query))
            plan_data = result.scalar()
            
            if plan_data and len(plan_data) > 0:
                plan = plan_data[0]["Plan"]
                analysis["execution_plan"] = plan
                analysis["estimated_cost"] = plan.get("Total Cost")
                
                if explain_analyze:
                    analysis["actual_time"] = plan.get("Actual Total Time")
                
                # Analyze plan for optimization opportunities
                self._analyze_plan(plan, analysis)
            
            # Get table statistics
            tables = self._extract_tables(query_str)
            for table in tables:
                stats = await self._get_table_stats(session, table)
                analysis["statistics"][table] = stats
            
            # Generate recommendations
            analysis["recommendations"] = self._generate_recommendations(analysis)
            
            # Record stats
            if explain_analyze and analysis["actual_time"]:
                self.stats.record_query(
                    query_str,
                    analysis["actual_time"] / 1000,  # Convert to seconds
                    plan.get("Actual Rows", 0),
                    str(plan),
                )
            
        except Exception as e:
            logger.error(f"Query analysis error: {e}")
            analysis["error"] = str(e)
        
        return analysis
    
    def _analyze_plan(self, plan: Dict[str, Any], analysis: Dict[str, Any]) -> None:
        """Analyze execution plan for issues."""
        issues = []
        
        # Check for sequential scans on large tables
        if plan.get("Node Type") == "Seq Scan":
            if plan.get("Total Cost", 0) > 1000:
                issues.append({
                    "type": "sequential_scan",
                    "table": plan.get("Relation Name"),
                    "cost": plan.get("Total Cost"),
                    "rows": plan.get("Plan Rows"),
                })
        
        # Check for missing indexes
        if "Filter" in plan:
            filter_cond = plan["Filter"]
            if "Index Cond" not in plan:
                issues.append({
                    "type": "missing_index",
                    "condition": filter_cond,
                    "table": plan.get("Relation Name"),
                })
        
        # Check for nested loops on large datasets
        if plan.get("Node Type") == "Nested Loop":
            if plan.get("Total Cost", 0) > 10000:
                issues.append({
                    "type": "expensive_nested_loop",
                    "cost": plan.get("Total Cost"),
                })
        
        # Recursive analysis for child plans
        for child in plan.get("Plans", []):
            self._analyze_plan(child, analysis)
        
        # Add issues to analysis
        for issue in issues:
            if issue["type"] == "sequential_scan":
                analysis["recommendations"].append(
                    f"Consider adding an index on {issue['table']} to avoid sequential scan"
                )
            elif issue["type"] == "missing_index":
                analysis["index_suggestions"].append({
                    "table": issue["table"],
                    "columns": self._extract_columns(issue["condition"]),
                })
    
    def _extract_tables(self, query: str) -> Set[str]:
        """Extract table names from query."""
        tables = set()
        
        # Simple extraction - in production, use proper SQL parser
        import re
        
        # Match FROM and JOIN clauses
        from_pattern = r'FROM\s+(\w+)'
        join_pattern = r'JOIN\s+(\w+)'
        
        for match in re.finditer(from_pattern, query, re.IGNORECASE):
            tables.add(match.group(1))
        
        for match in re.finditer(join_pattern, query, re.IGNORECASE):
            tables.add(match.group(1))
        
        return tables
    
    def _extract_columns(self, condition: str) -> List[str]:
        """Extract column names from condition."""
        columns = []
        
        # Simple extraction - in production, use proper SQL parser
        import re
        
        # Match column names (simplified)
        pattern = r'(\w+)\s*[=<>]'
        for match in re.finditer(pattern, condition):
            columns.append(match.group(1))
        
        return columns
    
    async def _get_table_stats(
        self,
        session: AsyncSession,
        table_name: str,
    ) -> Dict[str, Any]:
        """Get table statistics."""
        stats = {}
        
        try:
            # Get row count estimate
            result = await session.execute(
                text(f"SELECT reltuples FROM pg_class WHERE relname = :table"),
                {"table": table_name}
            )
            row_count = result.scalar()
            if row_count:
                stats["estimated_rows"] = int(row_count)
            
            # Get table size
            result = await session.execute(
                text(f"SELECT pg_size_pretty(pg_total_relation_size(:table))"),
                {"table": table_name}
            )
            stats["total_size"] = result.scalar()
            
            # Get index information
            result = await session.execute(
                text("""
                    SELECT indexname, indexdef
                    FROM pg_indexes
                    WHERE tablename = :table
                """),
                {"table": table_name}
            )
            stats["indexes"] = [
                {"name": row[0], "definition": row[1]}
                for row in result
            ]
            
        except Exception as e:
            logger.error(f"Failed to get stats for {table_name}: {e}")
        
        return stats
    
    def _generate_recommendations(self, analysis: Dict[str, Any]) -> List[str]:
        """Generate optimization recommendations."""
        recommendations = analysis.get("recommendations", [])
        
        # Add recommendations based on statistics
        for table, stats in analysis["statistics"].items():
            if stats.get("estimated_rows", 0) > 100000:
                if len(stats.get("indexes", [])) < 2:
                    recommendations.append(
                        f"Table {table} has {stats['estimated_rows']} rows but few indexes. "
                        "Consider adding indexes for frequently queried columns."
                    )
        
        # Check execution time
        if analysis.get("actual_time", 0) > 1000:  # > 1 second
            recommendations.append(
                "Query execution time is high. Consider query optimization or caching."
            )
        
        return recommendations
    
    async def suggest_indexes(
        self,
        session: AsyncSession,
        table_name: str,
        sample_queries: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Suggest indexes based on table usage patterns.
        
        Args:
            session: Database session
            table_name: Table to analyze
            sample_queries: Sample queries for analysis
        
        Returns:
            List of index suggestions
        """
        suggestions = []
        
        try:
            # Get column statistics
            result = await session.execute(
                text("""
                    SELECT
                        attname as column_name,
                        n_distinct,
                        null_frac,
                        avg_width
                    FROM pg_stats
                    WHERE tablename = :table
                    ORDER BY n_distinct DESC
                """),
                {"table": table_name}
            )
            
            column_stats = {
                row[0]: {
                    "n_distinct": row[1],
                    "null_frac": row[2],
                    "avg_width": row[3],
                }
                for row in result
            }
            
            # Analyze sample queries if provided
            if sample_queries:
                for query in sample_queries:
                    analysis = await self.analyze_query(session, query, explain_analyze=False)
                    suggestions.extend(analysis.get("index_suggestions", []))
            
            # Suggest indexes for high-cardinality columns
            for column, stats in column_stats.items():
                if stats["n_distinct"] > 100 and stats["null_frac"] < 0.5:
                    suggestions.append({
                        "table": table_name,
                        "columns": [column],
                        "type": "btree",
                        "reason": f"High cardinality column ({stats['n_distinct']} distinct values)",
                    })
            
            # Remove duplicates
            seen = set()
            unique_suggestions = []
            for suggestion in suggestions:
                key = (suggestion["table"], tuple(suggestion["columns"]))
                if key not in seen:
                    seen.add(key)
                    unique_suggestions.append(suggestion)
            
            return unique_suggestions
            
        except Exception as e:
            logger.error(f"Index suggestion error: {e}")
            return []
    
    async def create_indexes(
        self,
        session: AsyncSession,
        suggestions: List[Dict[str, Any]],
        concurrent: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        Create suggested indexes.
        
        Args:
            session: Database session
            suggestions: Index suggestions to create
            concurrent: Create indexes concurrently
        
        Returns:
            Results of index creation
        """
        results = []
        
        for suggestion in suggestions:
            table = suggestion["table"]
            columns = suggestion["columns"]
            index_type = suggestion.get("type", "btree")
            
            index_name = f"idx_{table}_{'_'.join(columns)}"
            
            try:
                # Build CREATE INDEX statement
                columns_str = ", ".join(columns)
                sql = f"""
                    CREATE INDEX {'CONCURRENTLY' if concurrent else ''}
                    {index_name} ON {table} USING {index_type} ({columns_str})
                """
                
                await session.execute(text(sql))
                await session.commit()
                
                results.append({
                    "index": index_name,
                    "status": "created",
                    "suggestion": suggestion,
                })
                
                logger.info(f"Created index {index_name}")
                
            except Exception as e:
                logger.error(f"Failed to create index {index_name}: {e}")
                results.append({
                    "index": index_name,
                    "status": "failed",
                    "error": str(e),
                    "suggestion": suggestion,
                })
        
        return results
    
    async def analyze_table_usage(
        self,
        session: AsyncSession,
        days: int = 7,
    ) -> Dict[str, Any]:
        """
        Analyze table usage patterns from PostgreSQL statistics.
        
        Args:
            session: Database session
            days: Number of days to analyze
        
        Returns:
            Table usage analysis
        """
        analysis = {
            "most_accessed_tables": [],
            "unused_indexes": [],
            "table_bloat": [],
            "recommendations": [],
        }
        
        try:
            # Get most accessed tables
            result = await session.execute(
                text("""
                    SELECT
                        schemaname,
                        tablename,
                        seq_scan,
                        seq_tup_read,
                        idx_scan,
                        idx_tup_fetch,
                        n_tup_ins,
                        n_tup_upd,
                        n_tup_del
                    FROM pg_stat_user_tables
                    ORDER BY seq_tup_read + idx_tup_fetch DESC
                    LIMIT 20
                """)
            )
            
            for row in result:
                table_info = {
                    "schema": row[0],
                    "table": row[1],
                    "seq_scans": row[2],
                    "seq_rows_read": row[3],
                    "index_scans": row[4],
                    "index_rows_read": row[5],
                    "inserts": row[6],
                    "updates": row[7],
                    "deletes": row[8],
                }
                
                analysis["most_accessed_tables"].append(table_info)
                
                # Add recommendations
                if row[2] > 1000 and row[4] < row[2]:
                    analysis["recommendations"].append(
                        f"Table {row[1]} has high sequential scan rate. Consider adding indexes."
                    )
            
            # Find unused indexes
            result = await session.execute(
                text("""
                    SELECT
                        schemaname,
                        tablename,
                        indexname,
                        idx_scan,
                        idx_tup_read,
                        idx_tup_fetch
                    FROM pg_stat_user_indexes
                    WHERE idx_scan = 0
                    AND indexname NOT LIKE 'pg_%'
                """)
            )
            
            for row in result:
                analysis["unused_indexes"].append({
                    "schema": row[0],
                    "table": row[1],
                    "index": row[2],
                })
            
            # Check table bloat
            result = await session.execute(
                text("""
                    SELECT
                        tablename,
                        pg_size_pretty(pg_total_relation_size(tablename::regclass)) as total_size,
                        pg_size_pretty(pg_relation_size(tablename::regclass)) as table_size,
                        round(100 * pg_relation_size(tablename::regclass) / 
                              pg_total_relation_size(tablename::regclass)) as table_percent
                    FROM pg_tables
                    WHERE schemaname = 'public'
                    AND pg_total_relation_size(tablename::regclass) > 1000000
                    ORDER BY pg_total_relation_size(tablename::regclass) DESC
                """)
            )
            
            for row in result:
                if row[3] < 50:  # Table is less than 50% of total size
                    analysis["table_bloat"].append({
                        "table": row[0],
                        "total_size": row[1],
                        "table_size": row[2],
                        "table_percent": row[3],
                    })
                    
                    analysis["recommendations"].append(
                        f"Table {row[0]} may have bloat. Consider running VACUUM FULL."
                    )
            
        except Exception as e:
            logger.error(f"Table usage analysis error: {e}")
        
        return analysis
    
    async def optimize_connection_pool(
        self,
        current_pool_size: int,
        current_max_overflow: int,
        usage_stats: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Recommend optimal connection pool settings.
        
        Args:
            current_pool_size: Current pool size
            current_max_overflow: Current max overflow
            usage_stats: Connection usage statistics
        
        Returns:
            Optimization recommendations
        """
        recommendations = {
            "suggested_pool_size": current_pool_size,
            "suggested_max_overflow": current_max_overflow,
            "reasoning": [],
        }
        
        # Analyze usage patterns
        avg_active = usage_stats.get("avg_active_connections", 0)
        peak_active = usage_stats.get("peak_active_connections", 0)
        wait_time = usage_stats.get("avg_wait_time", 0)
        
        # Suggest pool size based on average usage
        if avg_active > current_pool_size * 0.8:
            suggested_size = int(avg_active * 1.5)
            recommendations["suggested_pool_size"] = suggested_size
            recommendations["reasoning"].append(
                f"High average connection usage ({avg_active}/{current_pool_size}). "
                f"Increasing pool size to {suggested_size}."
            )
        elif avg_active < current_pool_size * 0.3:
            suggested_size = max(5, int(avg_active * 2))
            recommendations["suggested_pool_size"] = suggested_size
            recommendations["reasoning"].append(
                f"Low average connection usage ({avg_active}/{current_pool_size}). "
                f"Decreasing pool size to {suggested_size}."
            )
        
        # Suggest overflow based on peaks
        if peak_active > current_pool_size + current_max_overflow * 0.8:
            suggested_overflow = int((peak_active - current_pool_size) * 1.5)
            recommendations["suggested_max_overflow"] = suggested_overflow
            recommendations["reasoning"].append(
                f"Peak usage exceeds capacity. Increasing overflow to {suggested_overflow}."
            )
        
        # Check wait times
        if wait_time > 0.1:  # 100ms
            recommendations["reasoning"].append(
                f"High connection wait time ({wait_time:.2f}s). Consider increasing pool size."
            )
        
        return recommendations
    
    async def vacuum_analyze(
        self,
        session: AsyncSession,
        tables: Optional[List[str]] = None,
        full: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Run VACUUM ANALYZE on tables.
        
        Args:
            session: Database session
            tables: Specific tables to vacuum (all if None)
            full: Run VACUUM FULL
        
        Returns:
            Vacuum results
        """
        results = []
        
        # Get tables if not specified
        if not tables:
            result = await session.execute(
                text("""
                    SELECT tablename
                    FROM pg_tables
                    WHERE schemaname = 'public'
                """)
            )
            tables = [row[0] for row in result]
        
        for table in tables:
            try:
                start_time = time.time()
                
                # Run VACUUM
                vacuum_cmd = f"VACUUM {'FULL' if full else ''} ANALYZE {table}"
                await session.execute(text(vacuum_cmd))
                await session.commit()
                
                elapsed = time.time() - start_time
                
                results.append({
                    "table": table,
                    "status": "success",
                    "duration": elapsed,
                    "type": "full" if full else "standard",
                })
                
                logger.info(f"Vacuumed {table} in {elapsed:.2f}s")
                
            except Exception as e:
                logger.error(f"Vacuum failed for {table}: {e}")
                results.append({
                    "table": table,
                    "status": "failed",
                    "error": str(e),
                })
        
        return results
    
    def get_optimization_report(self) -> Dict[str, Any]:
        """Generate comprehensive optimization report."""
        return {
            "query_statistics": {
                "total_queries": sum(self.stats.query_counts.values()),
                "unique_queries": len(self.stats.query_counts),
                "slow_queries": len(self.stats.slow_queries),
                "top_slow_queries": self.stats.get_top_slow_queries(),
            },
            "recommendations": self._generate_global_recommendations(),
            "timestamp": datetime.utcnow(),
        }
    
    def _generate_global_recommendations(self) -> List[str]:
        """Generate global optimization recommendations."""
        recommendations = []
        
        # Check for repeated slow queries
        slow_query_patterns = defaultdict(int)
        for query in self.stats.slow_queries:
            pattern = self.stats._hash_query(query["query"])
            slow_query_patterns[pattern] += 1
        
        for pattern, count in slow_query_patterns.items():
            if count > 10:
                recommendations.append(
                    f"Query pattern '{pattern[:50]}...' is frequently slow ({count} times). "
                    "Consider optimization or caching."
                )
        
        return recommendations


# Global optimizer instance
db_optimizer = DatabaseOptimizer()


async def monitor_query_performance(
    func: Callable,
    *args,
    **kwargs,
) -> Any:
    """
    Decorator to monitor query performance.
    
    Example:
        @monitor_query_performance
        async def get_clinics(session: AsyncSession):
            return await session.execute(select(Clinic))
    """
    start_time = time.time()
    
    try:
        result = await func(*args, **kwargs)
        execution_time = time.time() - start_time
        
        # Log slow queries
        if execution_time > 0.1:  # 100ms
            logger.warning(
                f"Slow query in {func.__name__}: {execution_time:.3f}s"
            )
        
        return result
        
    except Exception as e:
        execution_time = time.time() - start_time
        logger.error(
            f"Query error in {func.__name__}: {e} (after {execution_time:.3f}s)"
        )
        raise