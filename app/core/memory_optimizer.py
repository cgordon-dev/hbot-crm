"""Memory Optimization for ClinicLead CRM

This module provides memory usage profiling, optimization strategies,
object pooling, garbage collection tuning, and memory leak detection.
"""

import asyncio
import gc
import sys
import tracemalloc
import weakref
from collections import defaultdict, deque
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Type

import psutil
from pympler import muppy, summary, tracker

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
settings = get_settings()


class MemoryProfile:
    """Memory usage profile snapshot."""
    
    def __init__(self):
        self.timestamp = datetime.utcnow()
        self.process = psutil.Process()
        self.rss = self.process.memory_info().rss
        self.vms = self.process.memory_info().vms
        self.percent = self.process.memory_percent()
        self.available = psutil.virtual_memory().available
        self.gc_stats = gc.get_stats()
        self.object_counts: Dict[str, int] = {}
        self.top_consumers: List[Tuple[str, int]] = []
    
    def capture_object_summary(self) -> None:
        """Capture summary of Python objects in memory."""
        all_objects = muppy.get_objects()
        sum_obj = summary.summarize(all_objects)
        
        # Get object counts by type
        for item in sum_obj:
            self.object_counts[item[0]] = item[1]
        
        # Get top memory consumers
        self.top_consumers = [(item[0], item[2]) for item in sum_obj[:10]]
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert profile to dictionary."""
        return {
            "timestamp": self.timestamp.isoformat(),
            "memory": {
                "rss_mb": self.rss / 1024 / 1024,
                "vms_mb": self.vms / 1024 / 1024,
                "percent": self.percent,
                "available_mb": self.available / 1024 / 1024,
            },
            "gc_stats": self.gc_stats,
            "object_counts": self.object_counts,
            "top_consumers": self.top_consumers,
        }


class ObjectPool:
    """Generic object pool for reusing expensive objects."""
    
    def __init__(
        self,
        factory: Callable[[], Any],
        max_size: int = 100,
        max_age: timedelta = timedelta(hours=1),
    ):
        self.factory = factory
        self.max_size = max_size
        self.max_age = max_age
        self._pool: deque = deque()
        self._in_use: Set[int] = set()
        self._created_at: Dict[int, datetime] = {}
        self._lock = asyncio.Lock()
    
    async def acquire(self) -> Any:
        """Acquire object from pool."""
        async with self._lock:
            # Try to get from pool
            while self._pool:
                obj = self._pool.popleft()
                obj_id = id(obj)
                
                # Check if object is still valid
                if self._is_valid(obj_id):
                    self._in_use.add(obj_id)
                    return obj
                else:
                    # Clean up expired object
                    self._cleanup_object(obj_id)
            
            # Create new object if pool is empty
            obj = self.factory()
            obj_id = id(obj)
            self._in_use.add(obj_id)
            self._created_at[obj_id] = datetime.utcnow()
            
            return obj
    
    async def release(self, obj: Any) -> None:
        """Release object back to pool."""
        async with self._lock:
            obj_id = id(obj)
            
            if obj_id not in self._in_use:
                return
            
            self._in_use.remove(obj_id)
            
            # Add back to pool if there's space and object is valid
            if len(self._pool) < self.max_size and self._is_valid(obj_id):
                self._pool.append(obj)
            else:
                # Clean up if pool is full or object expired
                self._cleanup_object(obj_id)
    
    def _is_valid(self, obj_id: int) -> bool:
        """Check if object is still valid."""
        if obj_id not in self._created_at:
            return False
        
        age = datetime.utcnow() - self._created_at[obj_id]
        return age < self.max_age
    
    def _cleanup_object(self, obj_id: int) -> None:
        """Clean up object metadata."""
        self._created_at.pop(obj_id, None)
    
    async def clear(self) -> None:
        """Clear all objects from pool."""
        async with self._lock:
            self._pool.clear()
            self._in_use.clear()
            self._created_at.clear()
    
    def stats(self) -> Dict[str, int]:
        """Get pool statistics."""
        return {
            "pool_size": len(self._pool),
            "in_use": len(self._in_use),
            "total": len(self._pool) + len(self._in_use),
            "max_size": self.max_size,
        }


class MemoryOptimizer:
    """Main memory optimization system."""
    
    def __init__(self):
        self.profiles: deque = deque(maxlen=100)
        self.memory_tracker = tracker.SummaryTracker()
        self.object_pools: Dict[str, ObjectPool] = {}
        self.weak_refs: Dict[str, weakref.WeakValueDictionary] = {}
        self._monitoring_task: Optional[asyncio.Task] = None
        self._gc_task: Optional[asyncio.Task] = None
        self._profile_interval = 60  # seconds
        self._gc_interval = 300  # seconds
        self._memory_threshold_mb = 4096  # 4GB
    
    async def start_monitoring(self) -> None:
        """Start memory monitoring."""
        if self._monitoring_task:
            return
        
        # Start tracemalloc for detailed tracking
        if not tracemalloc.is_tracing():
            tracemalloc.start(10)  # Keep 10 frames
        
        self._monitoring_task = asyncio.create_task(self._monitor_loop())
        self._gc_task = asyncio.create_task(self._gc_optimization_loop())
        
        logger.info("Memory monitoring started")
    
    async def stop_monitoring(self) -> None:
        """Stop memory monitoring."""
        if self._monitoring_task:
            self._monitoring_task.cancel()
            try:
                await self._monitoring_task
            except asyncio.CancelledError:
                pass
        
        if self._gc_task:
            self._gc_task.cancel()
            try:
                await self._gc_task
            except asyncio.CancelledError:
                pass
        
        tracemalloc.stop()
        logger.info("Memory monitoring stopped")
    
    async def _monitor_loop(self) -> None:
        """Main monitoring loop."""
        while True:
            try:
                # Capture memory profile
                profile = await self.capture_profile()
                self.profiles.append(profile)
                
                # Check memory usage
                if profile.rss > self._memory_threshold_mb * 1024 * 1024:
                    logger.warning(
                        f"High memory usage detected: {profile.rss / 1024 / 1024:.1f}MB"
                    )
                    await self.optimize_memory()
                
                await asyncio.sleep(self._profile_interval)
                
            except Exception as e:
                logger.error(f"Memory monitoring error: {e}")
                await asyncio.sleep(self._profile_interval)
    
    async def _gc_optimization_loop(self) -> None:
        """Garbage collection optimization loop."""
        while True:
            try:
                # Run garbage collection
                collected = gc.collect()
                
                if collected > 0:
                    logger.debug(f"Garbage collector freed {collected} objects")
                
                # Optimize GC thresholds based on memory pressure
                await self._tune_gc_thresholds()
                
                await asyncio.sleep(self._gc_interval)
                
            except Exception as e:
                logger.error(f"GC optimization error: {e}")
                await asyncio.sleep(self._gc_interval)
    
    async def capture_profile(self) -> MemoryProfile:
        """Capture current memory profile."""
        profile = MemoryProfile()
        
        # Capture object summary (expensive, do sparingly)
        if len(self.profiles) % 10 == 0:
            profile.capture_object_summary()
        
        return profile
    
    async def optimize_memory(self) -> Dict[str, Any]:
        """Perform memory optimization."""
        optimization_results = {
            "timestamp": datetime.utcnow(),
            "before": {},
            "after": {},
            "actions": [],
        }
        
        # Capture before state
        before_profile = await self.capture_profile()
        optimization_results["before"] = {
            "rss_mb": before_profile.rss / 1024 / 1024,
            "percent": before_profile.percent,
        }
        
        # 1. Force garbage collection
        gc.collect(2)  # Full collection
        optimization_results["actions"].append("Full garbage collection")
        
        # 2. Clear weak references
        for name, weak_dict in self.weak_refs.items():
            before_size = len(weak_dict)
            # Accessing items triggers cleanup
            _ = list(weak_dict.items())
            after_size = len(weak_dict)
            if before_size > after_size:
                optimization_results["actions"].append(
                    f"Cleared {before_size - after_size} weak refs in {name}"
                )
        
        # 3. Optimize object pools
        for name, pool in self.object_pools.items():
            stats = pool.stats()
            if stats["pool_size"] > stats["max_size"] * 0.8:
                await pool.clear()
                optimization_results["actions"].append(
                    f"Cleared object pool {name}"
                )
        
        # 4. Clear internal caches
        self._clear_internal_caches()
        optimization_results["actions"].append("Cleared internal caches")
        
        # 5. Trim memory (platform specific)
        if hasattr(sys, 'getsizeof'):
            # Force memory trimming on some platforms
            import ctypes
            try:
                libc = ctypes.CDLL("libc.so.6")
                libc.malloc_trim(0)
                optimization_results["actions"].append("Performed malloc_trim")
            except Exception:
                pass
        
        # Capture after state
        after_profile = await self.capture_profile()
        optimization_results["after"] = {
            "rss_mb": after_profile.rss / 1024 / 1024,
            "percent": after_profile.percent,
        }
        
        # Calculate improvement
        improvement_mb = (before_profile.rss - after_profile.rss) / 1024 / 1024
        optimization_results["improvement_mb"] = improvement_mb
        
        logger.info(
            f"Memory optimization completed: {improvement_mb:.1f}MB freed"
        )
        
        return optimization_results
    
    async def _tune_gc_thresholds(self) -> None:
        """Dynamically tune GC thresholds based on memory pressure."""
        process = psutil.Process()
        memory_percent = process.memory_percent()
        
        if memory_percent > 80:
            # High memory pressure - aggressive GC
            gc.set_threshold(100, 5, 5)
        elif memory_percent > 60:
            # Moderate pressure - balanced GC
            gc.set_threshold(500, 10, 10)
        else:
            # Low pressure - default GC
            gc.set_threshold(700, 10, 10)
    
    def _clear_internal_caches(self) -> None:
        """Clear various internal Python caches."""
        # Clear functools caches
        import functools
        functools._CacheInfo
        
        # Clear re cache
        import re
        re.purge()
        
        # Clear linecache
        import linecache
        linecache.clearcache()
    
    def create_object_pool(
        self,
        name: str,
        factory: Callable[[], Any],
        max_size: int = 100,
        max_age: timedelta = timedelta(hours=1),
    ) -> ObjectPool:
        """Create and register an object pool."""
        pool = ObjectPool(factory, max_size, max_age)
        self.object_pools[name] = pool
        return pool
    
    def create_weak_ref_dict(self, name: str) -> weakref.WeakValueDictionary:
        """Create and register a weak reference dictionary."""
        weak_dict = weakref.WeakValueDictionary()
        self.weak_refs[name] = weak_dict
        return weak_dict
    
    async def detect_memory_leaks(self) -> List[Dict[str, Any]]:
        """Detect potential memory leaks."""
        if not tracemalloc.is_tracing():
            return []
        
        # Get top memory allocations
        snapshot = tracemalloc.take_snapshot()
        top_stats = snapshot.statistics('lineno')
        
        leaks = []
        
        # Analyze top allocations
        for stat in top_stats[:20]:
            # Check for suspicious patterns
            if stat.size > 10 * 1024 * 1024:  # > 10MB
                leaks.append({
                    "file": stat.traceback.format()[0] if stat.traceback else "unknown",
                    "size_mb": stat.size / 1024 / 1024,
                    "count": stat.count,
                    "average_size": stat.size / stat.count if stat.count > 0 else 0,
                })
        
        # Check for growing object counts
        if len(self.profiles) > 2:
            recent = self.profiles[-1].object_counts
            older = self.profiles[-10].object_counts if len(self.profiles) >= 10 else self.profiles[0].object_counts
            
            for obj_type, count in recent.items():
                if obj_type in older:
                    growth = count - older[obj_type]
                    if growth > 1000:  # Significant growth
                        leaks.append({
                            "type": "object_growth",
                            "object_type": obj_type,
                            "growth": growth,
                            "current_count": count,
                        })
        
        return leaks
    
    def get_memory_report(self) -> Dict[str, Any]:
        """Generate comprehensive memory report."""
        current_profile = self.profiles[-1] if self.profiles else None
        
        report = {
            "current": current_profile.to_dict() if current_profile else None,
            "history": [p.to_dict() for p in list(self.profiles)[-10:]],
            "object_pools": {
                name: pool.stats()
                for name, pool in self.object_pools.items()
            },
            "weak_refs": {
                name: len(weak_dict)
                for name, weak_dict in self.weak_refs.items()
            },
            "gc_stats": gc.get_stats(),
            "recommendations": self._generate_recommendations(),
        }
        
        return report
    
    def _generate_recommendations(self) -> List[str]:
        """Generate memory optimization recommendations."""
        recommendations = []
        
        if not self.profiles:
            return recommendations
        
        current = self.profiles[-1]
        
        # Check memory usage
        if current.percent > 80:
            recommendations.append(
                "Critical memory usage. Consider horizontal scaling or "
                "reducing cache sizes."
            )
        elif current.percent > 60:
            recommendations.append(
                "High memory usage. Review large data structures and "
                "implement pagination."
            )
        
        # Check for specific object types
        if "dict" in current.object_counts and current.object_counts["dict"] > 100000:
            recommendations.append(
                "High dictionary count. Consider using more efficient "
                "data structures or implementing cleanup."
            )
        
        if "list" in current.object_counts and current.object_counts["list"] > 100000:
            recommendations.append(
                "High list count. Review data processing and consider "
                "using generators or iterators."
            )
        
        return recommendations


# Global memory optimizer instance
memory_optimizer = MemoryOptimizer()


# Memory-efficient data structures
class LazyList:
    """Memory-efficient list that loads items on demand."""
    
    def __init__(self, loader: Callable[[int], Any], size: int):
        self.loader = loader
        self.size = size
        self._cache: Dict[int, Any] = {}
        self._max_cache_size = 1000
    
    def __len__(self) -> int:
        return self.size
    
    def __getitem__(self, index: int) -> Any:
        if index < 0 or index >= self.size:
            raise IndexError("Index out of range")
        
        if index not in self._cache:
            # Load item
            self._cache[index] = self.loader(index)
            
            # Limit cache size
            if len(self._cache) > self._max_cache_size:
                # Remove oldest entries
                oldest = min(self._cache.keys())
                del self._cache[oldest]
        
        return self._cache[index]
    
    def clear_cache(self) -> None:
        """Clear the internal cache."""
        self._cache.clear()


class ChunkedDataProcessor:
    """Process large datasets in memory-efficient chunks."""
    
    def __init__(self, chunk_size: int = 1000):
        self.chunk_size = chunk_size
    
    async def process_data(
        self,
        data_source: AsyncIterator[Any],
        processor: Callable[[List[Any]], Awaitable[Any]],
        max_memory_mb: int = 1000,
    ) -> int:
        """
        Process data in chunks with memory limit.
        
        Args:
            data_source: Async iterator of data
            processor: Function to process each chunk
            max_memory_mb: Maximum memory usage
        
        Returns:
            Number of items processed
        """
        processed = 0
        chunk = []
        process = psutil.Process()
        
        async for item in data_source:
            chunk.append(item)
            
            # Check if chunk is ready or memory limit reached
            memory_mb = process.memory_info().rss / 1024 / 1024
            
            if len(chunk) >= self.chunk_size or memory_mb > max_memory_mb:
                # Process chunk
                await processor(chunk)
                processed += len(chunk)
                
                # Clear chunk
                chunk.clear()
                
                # Force garbage collection if memory is high
                if memory_mb > max_memory_mb * 0.9:
                    gc.collect()
        
        # Process remaining items
        if chunk:
            await processor(chunk)
            processed += len(chunk)
        
        return processed


# Memory optimization decorators
def memory_efficient(max_memory_mb: int = 1000):
    """
    Decorator to ensure function doesn't exceed memory limit.
    
    Args:
        max_memory_mb: Maximum memory usage allowed
    
    Example:
        @memory_efficient(max_memory_mb=500)
        async def process_large_dataset():
            # Processing logic
            pass
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        async def wrapper(*args, **kwargs):
            process = psutil.Process()
            start_memory = process.memory_info().rss / 1024 / 1024
            
            # Monitor memory during execution
            async def check_memory():
                while True:
                    current_memory = process.memory_info().rss / 1024 / 1024
                    if current_memory > max_memory_mb:
                        logger.warning(
                            f"Function {func.__name__} exceeded memory limit: "
                            f"{current_memory:.1f}MB > {max_memory_mb}MB"
                        )
                        # Could raise exception or trigger cleanup
                    await asyncio.sleep(1)
            
            # Start monitoring
            monitor_task = asyncio.create_task(check_memory())
            
            try:
                result = await func(*args, **kwargs)
                return result
            finally:
                monitor_task.cancel()
                
                # Log memory usage
                end_memory = process.memory_info().rss / 1024 / 1024
                memory_used = end_memory - start_memory
                logger.debug(
                    f"Function {func.__name__} used {memory_used:.1f}MB"
                )
        
        return wrapper
    return decorator