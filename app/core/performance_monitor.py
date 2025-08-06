"""Performance Monitoring for ClinicLead CRM

This module provides real-time performance metrics collection, monitoring,
alerting, and analytics for database queries, API endpoints, and system resources.
"""

import asyncio
import gc
import os
import psutil
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from prometheus_client import Counter, Gauge, Histogram, Summary
from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.pool import Pool

from app.core.cache import cache as redis_cache, CacheNamespace
from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
settings = get_settings()


# Prometheus metrics
request_count = Counter(
    'cliniclead_http_requests_total',
    'Total HTTP requests',
    ['method', 'endpoint', 'status']
)

request_duration = Histogram(
    'cliniclead_http_request_duration_seconds',
    'HTTP request duration',
    ['method', 'endpoint']
)

db_query_duration = Histogram(
    'cliniclead_db_query_duration_seconds',
    'Database query duration',
    ['operation', 'table']
)

cache_operations = Counter(
    'cliniclead_cache_operations_total',
    'Cache operations',
    ['operation', 'namespace', 'result']
)

active_connections = Gauge(
    'cliniclead_db_active_connections',
    'Active database connections'
)

memory_usage = Gauge(
    'cliniclead_memory_usage_bytes',
    'Memory usage in bytes',
    ['type']
)

cpu_usage = Gauge(
    'cliniclead_cpu_usage_percent',
    'CPU usage percentage'
)


class PerformanceMetrics:
    """Container for performance metrics."""
    
    def __init__(self, window_size: int = 1000):
        self.window_size = window_size
        self.response_times: deque = deque(maxlen=window_size)
        self.query_times: deque = deque(maxlen=window_size)
        self.cache_hit_rates: deque = deque(maxlen=window_size)
        self.error_rates: deque = deque(maxlen=window_size)
        self.throughput: deque = deque(maxlen=60)  # Per minute
        
        # Detailed metrics
        self.endpoint_metrics: Dict[str, deque] = defaultdict(lambda: deque(maxlen=100))
        self.query_metrics: Dict[str, deque] = defaultdict(lambda: deque(maxlen=100))
        self.slow_queries: List[Dict[str, Any]] = []
        self.errors: List[Dict[str, Any]] = []
    
    def add_response_time(self, endpoint: str, duration: float) -> None:
        """Record API response time."""
        self.response_times.append(duration)
        self.endpoint_metrics[endpoint].append(duration)
    
    def add_query_time(self, query_type: str, duration: float) -> None:
        """Record database query time."""
        self.query_times.append(duration)
        self.query_metrics[query_type].append(duration)
        
        # Track slow queries
        if duration > 0.1:  # 100ms
            self.slow_queries.append({
                "query_type": query_type,
                "duration": duration,
                "timestamp": datetime.utcnow(),
            })
            
            # Keep only last 100 slow queries
            if len(self.slow_queries) > 100:
                self.slow_queries = self.slow_queries[-100:]
    
    def add_cache_operation(self, hit: bool) -> None:
        """Record cache operation."""
        self.cache_hit_rates.append(1.0 if hit else 0.0)
    
    def add_error(self, endpoint: str, error_type: str) -> None:
        """Record error occurrence."""
        self.error_rates.append(1.0)
        self.errors.append({
            "endpoint": endpoint,
            "error_type": error_type,
            "timestamp": datetime.utcnow(),
        })
        
        # Keep only last 100 errors
        if len(self.errors) > 100:
            self.errors = self.errors[-100:]
    
    def add_request(self) -> None:
        """Record request for throughput calculation."""
        current_minute = datetime.utcnow().replace(second=0, microsecond=0)
        
        if not self.throughput or self.throughput[-1][0] != current_minute:
            self.throughput.append((current_minute, 1))
        else:
            self.throughput[-1] = (current_minute, self.throughput[-1][1] + 1)
    
    def get_percentile(self, data: deque, percentile: float) -> float:
        """Calculate percentile from deque."""
        if not data:
            return 0.0
        
        sorted_data = sorted(data)
        index = int(len(sorted_data) * percentile / 100)
        return sorted_data[min(index, len(sorted_data) - 1)]
    
    def get_summary(self) -> Dict[str, Any]:
        """Get performance summary."""
        return {
            "response_times": {
                "avg": sum(self.response_times) / len(self.response_times) if self.response_times else 0,
                "p50": self.get_percentile(self.response_times, 50),
                "p95": self.get_percentile(self.response_times, 95),
                "p99": self.get_percentile(self.response_times, 99),
            },
            "query_times": {
                "avg": sum(self.query_times) / len(self.query_times) if self.query_times else 0,
                "p50": self.get_percentile(self.query_times, 50),
                "p95": self.get_percentile(self.query_times, 95),
                "p99": self.get_percentile(self.query_times, 99),
            },
            "cache_hit_rate": sum(self.cache_hit_rates) / len(self.cache_hit_rates) * 100 if self.cache_hit_rates else 0,
            "error_rate": sum(self.error_rates) / len(self.error_rates) * 100 if self.error_rates else 0,
            "throughput_per_minute": self.throughput[-1][1] if self.throughput else 0,
            "slow_queries_count": len(self.slow_queries),
            "recent_errors_count": len(self.errors),
        }


class PerformanceMonitor:
    """Main performance monitoring system."""
    
    def __init__(self):
        self.metrics = PerformanceMetrics()
        self.alerts: List[Dict[str, Any]] = []
        self.thresholds = {
            "response_time_p95": 0.2,  # 200ms
            "query_time_p95": 0.1,      # 100ms
            "cache_hit_rate": 80.0,     # 80%
            "error_rate": 1.0,          # 1%
            "memory_usage": 4096,       # 4GB in MB
            "cpu_usage": 80.0,          # 80%
        }
        self._monitoring_task: Optional[asyncio.Task] = None
        self._resource_monitor_task: Optional[asyncio.Task] = None
    
    async def start_monitoring(self) -> None:
        """Start performance monitoring tasks."""
        if not self._monitoring_task:
            self._monitoring_task = asyncio.create_task(self._monitor_loop())
            logger.info("Performance monitoring started")
        
        if not self._resource_monitor_task:
            self._resource_monitor_task = asyncio.create_task(self._resource_monitor_loop())
            logger.info("Resource monitoring started")
    
    async def stop_monitoring(self) -> None:
        """Stop performance monitoring tasks."""
        if self._monitoring_task:
            self._monitoring_task.cancel()
            try:
                await self._monitoring_task
            except asyncio.CancelledError:
                pass
        
        if self._resource_monitor_task:
            self._resource_monitor_task.cancel()
            try:
                await self._resource_monitor_task
            except asyncio.CancelledError:
                pass
        
        logger.info("Performance monitoring stopped")
    
    async def _monitor_loop(self) -> None:
        """Main monitoring loop for performance metrics."""
        while True:
            try:
                await asyncio.sleep(60)  # Check every minute
                
                # Get current metrics
                summary = self.metrics.get_summary()
                
                # Check thresholds and generate alerts
                await self._check_thresholds(summary)
                
                # Store metrics in cache for historical analysis
                await self._store_metrics(summary)
                
                # Log summary
                logger.info(f"Performance summary: {summary}")
                
            except Exception as e:
                logger.error(f"Monitoring loop error: {e}")
    
    async def _resource_monitor_loop(self) -> None:
        """Monitor system resources."""
        process = psutil.Process(os.getpid())
        
        while True:
            try:
                # CPU usage
                cpu_percent = process.cpu_percent(interval=1)
                cpu_usage.set(cpu_percent)
                
                # Memory usage
                memory_info = process.memory_info()
                memory_usage.labels(type='rss').set(memory_info.rss)
                memory_usage.labels(type='vms').set(memory_info.vms)
                
                # Connection pool stats (if available)
                # This would need to be integrated with your connection pool
                
                await asyncio.sleep(10)  # Update every 10 seconds
                
            except Exception as e:
                logger.error(f"Resource monitoring error: {e}")
                await asyncio.sleep(10)
    
    async def _check_thresholds(self, summary: Dict[str, Any]) -> None:
        """Check if metrics exceed thresholds and generate alerts."""
        alerts = []
        
        # Response time check
        if summary["response_times"]["p95"] > self.thresholds["response_time_p95"]:
            alerts.append({
                "type": "high_response_time",
                "metric": "response_time_p95",
                "value": summary["response_times"]["p95"],
                "threshold": self.thresholds["response_time_p95"],
                "severity": "warning",
            })
        
        # Query time check
        if summary["query_times"]["p95"] > self.thresholds["query_time_p95"]:
            alerts.append({
                "type": "slow_queries",
                "metric": "query_time_p95",
                "value": summary["query_times"]["p95"],
                "threshold": self.thresholds["query_time_p95"],
                "severity": "warning",
            })
        
        # Cache hit rate check
        if summary["cache_hit_rate"] < self.thresholds["cache_hit_rate"]:
            alerts.append({
                "type": "low_cache_hit_rate",
                "metric": "cache_hit_rate",
                "value": summary["cache_hit_rate"],
                "threshold": self.thresholds["cache_hit_rate"],
                "severity": "info",
            })
        
        # Error rate check
        if summary["error_rate"] > self.thresholds["error_rate"]:
            alerts.append({
                "type": "high_error_rate",
                "metric": "error_rate",
                "value": summary["error_rate"],
                "threshold": self.thresholds["error_rate"],
                "severity": "critical",
            })
        
        # Process alerts
        for alert in alerts:
            await self._process_alert(alert)
    
    async def _process_alert(self, alert: Dict[str, Any]) -> None:
        """Process and send alert."""
        alert["timestamp"] = datetime.utcnow()
        self.alerts.append(alert)
        
        # Keep only last 100 alerts
        if len(self.alerts) > 100:
            self.alerts = self.alerts[-100:]
        
        # Log alert
        log_func = logger.critical if alert["severity"] == "critical" else logger.warning
        log_func(
            f"Performance alert: {alert['type']} - "
            f"{alert['metric']}={alert['value']:.2f} "
            f"(threshold={alert['threshold']:.2f})"
        )
        
        # TODO: Send alerts to monitoring system (e.g., PagerDuty, Slack)
    
    async def _store_metrics(self, summary: Dict[str, Any]) -> None:
        """Store metrics for historical analysis."""
        timestamp = datetime.utcnow()
        key = f"metrics:{timestamp.strftime('%Y%m%d%H%M')}"
        
        try:
            await redis_cache.set(
                key,
                {
                    "timestamp": timestamp.isoformat(),
                    "summary": summary,
                },
                namespace=CacheNamespace.ANALYTICS,
                ttl=86400 * 7,  # Keep for 7 days
            )
        except Exception as e:
            logger.error(f"Failed to store metrics: {e}")
    
    def record_request(
        self,
        method: str,
        endpoint: str,
        status_code: int,
        duration: float,
    ) -> None:
        """Record HTTP request metrics."""
        # Prometheus metrics
        request_count.labels(method=method, endpoint=endpoint, status=status_code).inc()
        request_duration.labels(method=method, endpoint=endpoint).observe(duration)
        
        # Internal metrics
        self.metrics.add_response_time(endpoint, duration)
        self.metrics.add_request()
        
        if status_code >= 400:
            self.metrics.add_error(endpoint, f"HTTP_{status_code}")
    
    def record_query(
        self,
        operation: str,
        table: str,
        duration: float,
    ) -> None:
        """Record database query metrics."""
        # Prometheus metrics
        db_query_duration.labels(operation=operation, table=table).observe(duration)
        
        # Internal metrics
        query_type = f"{operation}_{table}"
        self.metrics.add_query_time(query_type, duration)
    
    def record_cache_operation(
        self,
        operation: str,
        namespace: str,
        hit: bool,
    ) -> None:
        """Record cache operation metrics."""
        result = "hit" if hit else "miss"
        cache_operations.labels(
            operation=operation,
            namespace=namespace,
            result=result
        ).inc()
        
        if operation == "get":
            self.metrics.add_cache_operation(hit)
    
    async def get_performance_report(
        self,
        time_range: Optional[timedelta] = None,
    ) -> Dict[str, Any]:
        """Generate comprehensive performance report."""
        summary = self.metrics.get_summary()
        
        report = {
            "current_metrics": summary,
            "alerts": self.alerts[-10:],  # Last 10 alerts
            "top_slow_endpoints": self._get_top_slow_endpoints(),
            "top_slow_queries": self.metrics.slow_queries[-10:],
            "recent_errors": self.metrics.errors[-10:],
            "resource_usage": await self._get_resource_usage(),
            "recommendations": self._generate_recommendations(summary),
            "timestamp": datetime.utcnow(),
        }
        
        # Add historical data if requested
        if time_range:
            report["historical"] = await self._get_historical_metrics(time_range)
        
        return report
    
    def _get_top_slow_endpoints(self) -> List[Dict[str, Any]]:
        """Get top slow endpoints by average response time."""
        endpoint_stats = []
        
        for endpoint, times in self.metrics.endpoint_metrics.items():
            if times:
                avg_time = sum(times) / len(times)
                endpoint_stats.append({
                    "endpoint": endpoint,
                    "avg_time": avg_time,
                    "count": len(times),
                    "p95": self.metrics.get_percentile(times, 95),
                })
        
        # Sort by average time
        endpoint_stats.sort(key=lambda x: x["avg_time"], reverse=True)
        return endpoint_stats[:10]
    
    async def _get_resource_usage(self) -> Dict[str, Any]:
        """Get current resource usage."""
        process = psutil.Process(os.getpid())
        
        # Memory info
        memory_info = process.memory_info()
        memory_percent = process.memory_percent()
        
        # CPU info
        cpu_percent = process.cpu_percent(interval=0.1)
        
        # Disk I/O (if available)
        try:
            io_counters = process.io_counters()
            disk_io = {
                "read_bytes": io_counters.read_bytes,
                "write_bytes": io_counters.write_bytes,
                "read_count": io_counters.read_count,
                "write_count": io_counters.write_count,
            }
        except AttributeError:
            disk_io = None
        
        # Network connections
        try:
            connections = len(process.connections())
        except Exception:
            connections = 0
        
        return {
            "memory": {
                "rss_mb": memory_info.rss / 1024 / 1024,
                "vms_mb": memory_info.vms / 1024 / 1024,
                "percent": memory_percent,
            },
            "cpu": {
                "percent": cpu_percent,
                "num_threads": process.num_threads(),
            },
            "disk_io": disk_io,
            "connections": connections,
            "open_files": len(process.open_files()),
        }
    
    async def _get_historical_metrics(
        self,
        time_range: timedelta,
    ) -> List[Dict[str, Any]]:
        """Get historical metrics from cache."""
        historical = []
        
        # Calculate time range
        end_time = datetime.utcnow()
        start_time = end_time - time_range
        
        # Retrieve metrics from cache
        current = start_time
        while current <= end_time:
            key = f"metrics:{current.strftime('%Y%m%d%H%M')}"
            data = await redis_cache.get(key, CacheNamespace.ANALYTICS)
            
            if data:
                historical.append(data)
            
            current += timedelta(minutes=1)
        
        return historical
    
    def _generate_recommendations(self, summary: Dict[str, Any]) -> List[str]:
        """Generate performance recommendations."""
        recommendations = []
        
        # Response time recommendations
        if summary["response_times"]["p95"] > 0.5:
            recommendations.append(
                "High API response times detected. Consider implementing caching "
                "for frequently accessed endpoints."
            )
        
        # Query time recommendations
        if summary["query_times"]["p95"] > 0.2:
            recommendations.append(
                "Slow database queries detected. Review query optimization "
                "and consider adding indexes."
            )
        
        # Cache recommendations
        if summary["cache_hit_rate"] < 70:
            recommendations.append(
                "Low cache hit rate. Review cache key generation and TTL values. "
                "Consider pre-warming cache for frequently accessed data."
            )
        
        # Error rate recommendations
        if summary["error_rate"] > 0.5:
            recommendations.append(
                "Elevated error rate detected. Review error logs and implement "
                "additional error handling."
            )
        
        # Throughput recommendations
        if summary["throughput_per_minute"] > 1000:
            recommendations.append(
                "High request throughput. Consider horizontal scaling or "
                "implementing rate limiting."
            )
        
        return recommendations


# Global performance monitor instance
performance_monitor = PerformanceMonitor()


# SQLAlchemy event listeners for query monitoring
@event.listens_for(Engine, "before_cursor_execute")
def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
    """Record query start time."""
    context._query_start_time = time.time()


@event.listens_for(Engine, "after_cursor_execute")
def after_cursor_execute(conn, cursor, statement, parameters, context, executemany):
    """Record query execution time."""
    duration = time.time() - context._query_start_time
    
    # Extract operation and table (simplified)
    operation = statement.split()[0].upper()
    table = "unknown"
    
    # Try to extract table name
    if "FROM" in statement:
        parts = statement.split("FROM")
        if len(parts) > 1:
            table = parts[1].split()[0].strip()
    elif "INTO" in statement:
        parts = statement.split("INTO")
        if len(parts) > 1:
            table = parts[1].split()[0].strip()
    
    performance_monitor.record_query(operation, table, duration)


# Connection pool monitoring
@event.listens_for(Pool, "connect")
def increment_connect(dbapi_conn, connection_record):
    """Track new connections."""
    active_connections.inc()


@event.listens_for(Pool, "close")
def decrement_connect(dbapi_conn, connection_record):
    """Track closed connections."""
    active_connections.dec()


# Monitoring utilities
def monitor_performance(func: Callable) -> Callable:
    """
    Decorator to monitor function performance.
    
    Example:
        @monitor_performance
        async def process_data():
            # Processing logic
            pass
    """
    @wraps(func)
    async def wrapper(*args, **kwargs):
        start_time = time.time()
        
        try:
            result = await func(*args, **kwargs)
            duration = time.time() - start_time
            
            # Log slow operations
            if duration > 1.0:  # 1 second
                logger.warning(
                    f"Slow operation {func.__name__}: {duration:.3f}s"
                )
            
            return result
            
        except Exception as e:
            duration = time.time() - start_time
            logger.error(
                f"Operation {func.__name__} failed after {duration:.3f}s: {e}"
            )
            raise
    
    return wrapper