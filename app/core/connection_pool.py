"""Database Connection Pool Management for ClinicLead CRM

This module provides advanced connection pooling strategies, health monitoring,
automatic recovery, load balancing, and resource leak detection.
"""

import asyncio
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple

from sqlalchemy import event, pool, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    create_async_engine,
    async_sessionmaker,
)
from sqlalchemy.pool import NullPool, QueuePool, StaticPool

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
settings = get_settings()


class ConnectionStats:
    """Track connection pool statistics."""
    
    def __init__(self):
        self.connections_created = 0
        self.connections_closed = 0
        self.connections_recycled = 0
        self.connection_errors = 0
        self.wait_time_total = 0.0
        self.wait_count = 0
        self.active_connections: Set[str] = set()
        self.connection_lifetimes: List[float] = []
        self.health_checks_passed = 0
        self.health_checks_failed = 0
    
    def record_connection_created(self, conn_id: str) -> None:
        """Record new connection creation."""
        self.connections_created += 1
        self.active_connections.add(conn_id)
    
    def record_connection_closed(self, conn_id: str, lifetime: float) -> None:
        """Record connection closure."""
        self.connections_closed += 1
        self.active_connections.discard(conn_id)
        self.connection_lifetimes.append(lifetime)
        
        # Keep only last 100 lifetimes
        if len(self.connection_lifetimes) > 100:
            self.connection_lifetimes = self.connection_lifetimes[-100:]
    
    def record_wait_time(self, wait_time: float) -> None:
        """Record time waiting for connection."""
        self.wait_time_total += wait_time
        self.wait_count += 1
    
    def get_stats(self) -> Dict[str, Any]:
        """Get connection pool statistics."""
        avg_wait_time = self.wait_time_total / self.wait_count if self.wait_count > 0 else 0
        avg_lifetime = sum(self.connection_lifetimes) / len(self.connection_lifetimes) if self.connection_lifetimes else 0
        
        return {
            "connections_created": self.connections_created,
            "connections_closed": self.connections_closed,
            "connections_recycled": self.connections_recycled,
            "connection_errors": self.connection_errors,
            "active_connections": len(self.active_connections),
            "avg_wait_time": avg_wait_time,
            "avg_connection_lifetime": avg_lifetime,
            "health_checks_passed": self.health_checks_passed,
            "health_checks_failed": self.health_checks_failed,
            "health_check_success_rate": (
                self.health_checks_passed / (self.health_checks_passed + self.health_checks_failed) * 100
                if (self.health_checks_passed + self.health_checks_failed) > 0 else 100
            ),
        }


class ConnectionPoolManager:
    """Advanced connection pool management with monitoring and optimization."""
    
    def __init__(self):
        self.engines: Dict[str, AsyncEngine] = {}
        self.stats: Dict[str, ConnectionStats] = {}
        self.health_check_interval = 60  # seconds
        self._health_check_task: Optional[asyncio.Task] = None
        self._leak_detection_task: Optional[asyncio.Task] = None
        self._connection_timestamps: Dict[str, datetime] = {}
    
    def create_engine(
        self,
        name: str = "default",
        database_url: Optional[str] = None,
        pool_size: int = 20,
        max_overflow: int = 10,
        pool_timeout: int = 30,
        pool_recycle: int = 3600,
        pool_pre_ping: bool = True,
        echo: bool = False,
        **kwargs,
    ) -> AsyncEngine:
        """
        Create optimized database engine with advanced pooling.
        
        Args:
            name: Engine name for multiple database support
            database_url: Database URL (uses settings if not provided)
            pool_size: Number of connections to maintain
            max_overflow: Maximum overflow connections
            pool_timeout: Timeout for getting connection
            pool_recycle: Recycle connections after seconds
            pool_pre_ping: Test connections before use
            echo: Enable SQL logging
            **kwargs: Additional engine arguments
        
        Returns:
            Configured AsyncEngine instance
        """
        if name in self.engines:
            return self.engines[name]
        
        # Get database URL
        if not database_url:
            database_url = str(settings.DATABASE_URL)
        
        # Create engine with optimized settings
        engine = create_async_engine(
            database_url,
            echo=echo,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_timeout=pool_timeout,
            pool_recycle=pool_recycle,
            pool_pre_ping=pool_pre_ping,
            poolclass=QueuePool,
            connect_args={
                "server_side_cursors": True,
                "command_timeout": 60,
                "statement_cache_size": 1000,
                "prepared_statement_cache_size": 1000,
                "keepalives": 1,
                "keepalives_idle": 30,
                "keepalives_interval": 10,
                "keepalives_count": 5,
            },
            **kwargs,
        )
        
        # Store engine and initialize stats
        self.engines[name] = engine
        self.stats[name] = ConnectionStats()
        
        # Set up event listeners
        self._setup_event_listeners(name, engine)
        
        logger.info(f"Created database engine '{name}' with pool_size={pool_size}")
        
        return engine
    
    def _setup_event_listeners(self, name: str, engine: AsyncEngine) -> None:
        """Set up event listeners for connection monitoring."""
        stats = self.stats[name]
        
        @event.listens_for(engine.sync_engine, "connect")
        def on_connect(dbapi_conn, connection_record):
            """Track connection creation."""
            conn_id = str(id(dbapi_conn))
            stats.record_connection_created(conn_id)
            self._connection_timestamps[conn_id] = datetime.utcnow()
            connection_record.info['conn_id'] = conn_id
            logger.debug(f"Connection {conn_id} created for engine '{name}'")
        
        @event.listens_for(engine.sync_engine, "close")
        def on_close(dbapi_conn, connection_record):
            """Track connection closure."""
            conn_id = connection_record.info.get('conn_id', str(id(dbapi_conn)))
            
            # Calculate lifetime
            if conn_id in self._connection_timestamps:
                lifetime = (datetime.utcnow() - self._connection_timestamps[conn_id]).total_seconds()
                del self._connection_timestamps[conn_id]
            else:
                lifetime = 0
            
            stats.record_connection_closed(conn_id, lifetime)
            logger.debug(f"Connection {conn_id} closed for engine '{name}' (lifetime: {lifetime:.1f}s)")
        
        @event.listens_for(engine.sync_engine, "invalidate")
        def on_invalidate(dbapi_conn, connection_record, exception):
            """Track connection errors."""
            stats.connection_errors += 1
            logger.warning(f"Connection invalidated for engine '{name}': {exception}")
        
        @event.listens_for(engine.sync_engine.pool, "checkout")
        def on_checkout(dbapi_conn, connection_record, connection_proxy):
            """Track connection checkout."""
            # Record wait time if available
            if hasattr(connection_proxy, '_checkout_time'):
                wait_time = time.time() - connection_proxy._checkout_time
                stats.record_wait_time(wait_time)
    
    async def get_session(
        self,
        engine_name: str = "default",
        **session_kwargs,
    ) -> AsyncSession:
        """
        Get database session from connection pool.
        
        Args:
            engine_name: Engine name to use
            **session_kwargs: Additional session arguments
        
        Returns:
            AsyncSession instance
        """
        if engine_name not in self.engines:
            raise ValueError(f"Engine '{engine_name}' not found")
        
        engine = self.engines[engine_name]
        
        # Create session maker
        async_session = async_sessionmaker(
            engine,
            class_=AsyncSession,
            expire_on_commit=False,
            **session_kwargs,
        )
        
        return async_session()
    
    @asynccontextmanager
    async def get_db_session(
        self,
        engine_name: str = "default",
        **session_kwargs,
    ):
        """
        Context manager for database sessions.
        
        Example:
            async with pool_manager.get_db_session() as session:
                result = await session.execute(select(Clinic))
        """
        session = await self.get_session(engine_name, **session_kwargs)
        
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
    
    async def create_read_replica_engine(
        self,
        replica_urls: List[str],
        name: str = "read_replica",
        **engine_kwargs,
    ) -> None:
        """
        Create load-balanced read replica engines.
        
        Args:
            replica_urls: List of read replica URLs
            name: Base name for replica engines
            **engine_kwargs: Additional engine arguments
        """
        for i, url in enumerate(replica_urls):
            replica_name = f"{name}_{i}"
            self.create_engine(
                name=replica_name,
                database_url=url,
                **engine_kwargs,
            )
        
        logger.info(f"Created {len(replica_urls)} read replica engines")
    
    async def get_read_session(self) -> AsyncSession:
        """
        Get session from read replica with load balancing.
        
        Returns:
            AsyncSession from least loaded replica
        """
        # Find replica engines
        replica_engines = [
            name for name in self.engines.keys()
            if name.startswith("read_replica_")
        ]
        
        if not replica_engines:
            # Fallback to default if no replicas
            return await self.get_session("default")
        
        # Simple round-robin load balancing
        # In production, use more sophisticated load balancing
        import random
        selected = random.choice(replica_engines)
        
        return await self.get_session(selected)
    
    async def health_check(self, engine_name: str = "default") -> bool:
        """
        Check database connection health.
        
        Args:
            engine_name: Engine name to check
        
        Returns:
            True if healthy, False otherwise
        """
        if engine_name not in self.engines:
            return False
        
        stats = self.stats[engine_name]
        
        try:
            engine = self.engines[engine_name]
            async with engine.begin() as conn:
                await conn.execute(text("SELECT 1"))
            
            stats.health_checks_passed += 1
            return True
            
        except Exception as e:
            logger.error(f"Health check failed for engine '{engine_name}': {e}")
            stats.health_checks_failed += 1
            return False
    
    async def start_health_monitoring(self) -> None:
        """Start background health monitoring."""
        if self._health_check_task:
            return
        
        self._health_check_task = asyncio.create_task(self._health_check_loop())
        logger.info("Connection health monitoring started")
    
    async def stop_health_monitoring(self) -> None:
        """Stop background health monitoring."""
        if self._health_check_task:
            self._health_check_task.cancel()
            try:
                await self._health_check_task
            except asyncio.CancelledError:
                pass
            self._health_check_task = None
        
        logger.info("Connection health monitoring stopped")
    
    async def _health_check_loop(self) -> None:
        """Background health check loop."""
        while True:
            try:
                # Check all engines
                for engine_name in list(self.engines.keys()):
                    await self.health_check(engine_name)
                
                await asyncio.sleep(self.health_check_interval)
                
            except Exception as e:
                logger.error(f"Health check loop error: {e}")
                await asyncio.sleep(self.health_check_interval)
    
    async def recover_connection(self, engine_name: str = "default") -> bool:
        """
        Attempt to recover failed connection.
        
        Args:
            engine_name: Engine name to recover
        
        Returns:
            True if recovery successful
        """
        logger.info(f"Attempting connection recovery for engine '{engine_name}'")
        
        try:
            engine = self.engines.get(engine_name)
            if not engine:
                return False
            
            # Dispose of current pool
            await engine.dispose()
            
            # Wait a moment
            await asyncio.sleep(1)
            
            # Test new connection
            return await self.health_check(engine_name)
            
        except Exception as e:
            logger.error(f"Connection recovery failed: {e}")
            return False
    
    async def optimize_pool_size(
        self,
        engine_name: str = "default",
        target_wait_time: float = 0.1,  # 100ms
        min_pool_size: int = 5,
        max_pool_size: int = 50,
    ) -> Dict[str, Any]:
        """
        Dynamically optimize connection pool size.
        
        Args:
            engine_name: Engine to optimize
            target_wait_time: Target average wait time
            min_pool_size: Minimum pool size
            max_pool_size: Maximum pool size
        
        Returns:
            Optimization results
        """
        if engine_name not in self.engines:
            return {"error": "Engine not found"}
        
        stats = self.stats[engine_name].get_stats()
        current_pool_size = self.engines[engine_name].pool.size()
        
        recommendations = {
            "current_pool_size": current_pool_size,
            "recommended_pool_size": current_pool_size,
            "reasoning": [],
        }
        
        # Analyze wait times
        avg_wait_time = stats["avg_wait_time"]
        
        if avg_wait_time > target_wait_time:
            # Increase pool size
            increase_factor = min(2.0, avg_wait_time / target_wait_time)
            new_size = min(max_pool_size, int(current_pool_size * increase_factor))
            
            recommendations["recommended_pool_size"] = new_size
            recommendations["reasoning"].append(
                f"High average wait time ({avg_wait_time:.3f}s). "
                f"Increasing pool size to {new_size}."
            )
        
        elif avg_wait_time < target_wait_time * 0.1 and current_pool_size > min_pool_size:
            # Decrease pool size
            new_size = max(min_pool_size, int(current_pool_size * 0.8))
            
            recommendations["recommended_pool_size"] = new_size
            recommendations["reasoning"].append(
                f"Low average wait time ({avg_wait_time:.3f}s). "
                f"Decreasing pool size to {new_size} to save resources."
            )
        
        # Check connection errors
        if stats["connection_errors"] > 10:
            recommendations["reasoning"].append(
                f"High connection error count ({stats['connection_errors']}). "
                "Consider investigating database stability."
            )
        
        return recommendations
    
    async def detect_connection_leaks(self) -> List[Dict[str, Any]]:
        """
        Detect potential connection leaks.
        
        Returns:
            List of potential leaks
        """
        leaks = []
        current_time = datetime.utcnow()
        
        # Check for connections open too long
        for conn_id, timestamp in self._connection_timestamps.items():
            age = (current_time - timestamp).total_seconds()
            
            if age > 3600:  # 1 hour
                leaks.append({
                    "connection_id": conn_id,
                    "age_seconds": age,
                    "opened_at": timestamp,
                    "severity": "high" if age > 7200 else "medium",
                })
        
        # Check for engines with unusual patterns
        for engine_name, stats in self.stats.items():
            stats_data = stats.get_stats()
            
            # High creation rate with low closure rate
            if stats_data["connections_created"] > stats_data["connections_closed"] * 2:
                leaks.append({
                    "engine": engine_name,
                    "type": "imbalanced_lifecycle",
                    "created": stats_data["connections_created"],
                    "closed": stats_data["connections_closed"],
                    "severity": "medium",
                })
        
        return leaks
    
    async def start_leak_detection(self, interval: int = 300) -> None:
        """
        Start background connection leak detection.
        
        Args:
            interval: Check interval in seconds
        """
        if self._leak_detection_task:
            return
        
        async def leak_detection_loop():
            while True:
                try:
                    leaks = await self.detect_connection_leaks()
                    
                    if leaks:
                        logger.warning(f"Detected {len(leaks)} potential connection leaks")
                        for leak in leaks:
                            logger.warning(f"Potential leak: {leak}")
                    
                    await asyncio.sleep(interval)
                    
                except Exception as e:
                    logger.error(f"Leak detection error: {e}")
                    await asyncio.sleep(interval)
        
        self._leak_detection_task = asyncio.create_task(leak_detection_loop())
        logger.info("Connection leak detection started")
    
    async def stop_leak_detection(self) -> None:
        """Stop background leak detection."""
        if self._leak_detection_task:
            self._leak_detection_task.cancel()
            try:
                await self._leak_detection_task
            except asyncio.CancelledError:
                pass
            self._leak_detection_task = None
        
        logger.info("Connection leak detection stopped")
    
    def get_pool_status(self, engine_name: str = "default") -> Dict[str, Any]:
        """
        Get detailed connection pool status.
        
        Args:
            engine_name: Engine name
        
        Returns:
            Pool status information
        """
        if engine_name not in self.engines:
            return {"error": "Engine not found"}
        
        engine = self.engines[engine_name]
        pool = engine.pool
        stats = self.stats[engine_name].get_stats()
        
        return {
            "engine": engine_name,
            "pool_size": pool.size(),
            "checked_in_connections": pool.checkedin(),
            "checked_out_connections": pool.checkedout(),
            "overflow": pool.overflow(),
            "total": pool.size() + pool.overflow(),
            "statistics": stats,
        }
    
    async def dispose_all(self) -> None:
        """Dispose all connection pools."""
        for name, engine in self.engines.items():
            logger.info(f"Disposing engine '{name}'")
            await engine.dispose()
        
        self.engines.clear()
        self.stats.clear()
        self._connection_timestamps.clear()


# Global connection pool manager
pool_manager = ConnectionPoolManager()


# Convenience functions
async def get_db() -> AsyncSession:
    """Get database session for dependency injection."""
    async with pool_manager.get_db_session() as session:
        yield session


async def get_read_db() -> AsyncSession:
    """Get read-only database session."""
    session = await pool_manager.get_read_session()
    try:
        yield session
    finally:
        await session.close()


# Connection pool optimization utility
async def analyze_connection_usage(days: int = 7) -> Dict[str, Any]:
    """
    Analyze connection pool usage over time.
    
    Args:
        days: Number of days to analyze
    
    Returns:
        Usage analysis and recommendations
    """
    analysis = {
        "pools": {},
        "recommendations": [],
        "timestamp": datetime.utcnow(),
    }
    
    for engine_name in pool_manager.engines:
        pool_status = pool_manager.get_pool_status(engine_name)
        optimization = await pool_manager.optimize_pool_size(engine_name)
        
        analysis["pools"][engine_name] = {
            "status": pool_status,
            "optimization": optimization,
        }
    
    # Generate global recommendations
    total_connections = sum(
        p["status"]["total"] for p in analysis["pools"].values()
        if "status" in p and "error" not in p["status"]
    )
    
    if total_connections > 100:
        analysis["recommendations"].append(
            f"High total connection count ({total_connections}). "
            "Consider connection pooling at application level."
        )
    
    return analysis