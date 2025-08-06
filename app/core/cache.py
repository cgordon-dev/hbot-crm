"""Redis Caching System for ClinicLead CRM

This module provides a multi-level caching system with Redis for distributed caching,
TTL management, cache warming, invalidation strategies, and performance analytics.
"""

import asyncio
import hashlib
import json
import pickle
import time
from datetime import datetime, timedelta
from enum import Enum
from functools import wraps
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

import redis.asyncio as redis
from pydantic import BaseModel
from redis.asyncio.cluster import RedisCluster
from redis.asyncio.sentinel import Sentinel

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
settings = get_settings()


class CacheNamespace(str, Enum):
    """Cache namespace definitions for partitioning."""
    
    CLINICS = "clinics"
    LEADS = "leads"
    API_RESPONSES = "api_responses"
    EXTERNAL_API = "external_api"
    SEARCH_RESULTS = "search_results"
    ANALYTICS = "analytics"
    ML_MODELS = "ml_models"
    SESSIONS = "sessions"
    TEMP = "temp"


class CacheConfig(BaseModel):
    """Cache configuration settings."""
    
    # TTL configurations (in seconds)
    default_ttl: int = 3600  # 1 hour
    short_ttl: int = 300  # 5 minutes
    medium_ttl: int = 1800  # 30 minutes
    long_ttl: int = 86400  # 24 hours
    
    # Cache size limits
    max_memory_mb: int = 1024  # 1GB
    max_keys_per_namespace: int = 100000
    
    # Performance settings
    connection_pool_size: int = 50
    max_connections: int = 100
    socket_timeout: int = 5
    socket_connect_timeout: int = 5
    
    # Serialization
    use_pickle: bool = True
    compression_enabled: bool = True
    compression_threshold: int = 1024  # bytes
    
    # Analytics
    track_hit_rate: bool = True
    analytics_sample_rate: float = 0.1  # 10% sampling


class CacheStats:
    """Cache statistics collector."""
    
    def __init__(self):
        self.hits: int = 0
        self.misses: int = 0
        self.sets: int = 0
        self.deletes: int = 0
        self.errors: int = 0
        self.total_time: float = 0.0
        self.namespace_stats: Dict[str, Dict[str, int]] = {}
    
    @property
    def hit_rate(self) -> float:
        """Calculate cache hit rate."""
        total = self.hits + self.misses
        return (self.hits / total * 100) if total > 0 else 0.0
    
    def to_dict(self) -> dict:
        """Convert stats to dictionary."""
        return {
            "hits": self.hits,
            "misses": self.misses,
            "sets": self.sets,
            "deletes": self.deletes,
            "errors": self.errors,
            "hit_rate": self.hit_rate,
            "avg_response_time": self.total_time / (self.hits + self.misses) if (self.hits + self.misses) > 0 else 0,
            "namespace_stats": self.namespace_stats,
        }


class RedisCache:
    """Advanced Redis caching system with multi-level support."""
    
    def __init__(self, config: Optional[CacheConfig] = None):
        self.config = config or CacheConfig()
        self.stats = CacheStats()
        self._client: Optional[Union[redis.Redis, RedisCluster]] = None
        self._initialized = False
        self._lock = asyncio.Lock()
    
    async def initialize(self) -> None:
        """Initialize Redis connection with cluster support."""
        if self._initialized:
            return
        
        async with self._lock:
            if self._initialized:
                return
            
            try:
                # Check for cluster configuration
                if hasattr(settings, 'REDIS_CLUSTER_NODES'):
                    # Redis Cluster mode
                    startup_nodes = [
                        {"host": node.split(":")[0], "port": int(node.split(":")[1])}
                        for node in settings.REDIS_CLUSTER_NODES
                    ]
                    self._client = await RedisCluster(
                        startup_nodes=startup_nodes,
                        decode_responses=False,
                        max_connections=self.config.max_connections,
                        socket_timeout=self.config.socket_timeout,
                        socket_connect_timeout=self.config.socket_connect_timeout,
                    )
                    logger.info("Redis Cluster connection initialized")
                
                elif hasattr(settings, 'REDIS_SENTINELS'):
                    # Redis Sentinel mode
                    sentinel = Sentinel(
                        [(host, port) for host, port in settings.REDIS_SENTINELS],
                        socket_timeout=self.config.socket_timeout,
                    )
                    self._client = await sentinel.master_for(
                        settings.REDIS_MASTER_NAME,
                        socket_timeout=self.config.socket_timeout,
                        decode_responses=False,
                    )
                    logger.info("Redis Sentinel connection initialized")
                
                else:
                    # Standalone Redis mode
                    self._client = await redis.from_url(
                        str(settings.REDIS_URL),
                        encoding=None,
                        decode_responses=False,
                        max_connections=self.config.max_connections,
                        socket_timeout=self.config.socket_timeout,
                        socket_connect_timeout=self.config.socket_connect_timeout,
                    )
                    logger.info("Redis standalone connection initialized")
                
                # Test connection
                await self._client.ping()
                self._initialized = True
                
            except Exception as e:
                logger.error(f"Failed to initialize Redis: {e}")
                raise
    
    async def close(self) -> None:
        """Close Redis connection."""
        if self._client:
            await self._client.close()
            self._initialized = False
    
    def _make_key(self, namespace: Union[str, CacheNamespace], key: str) -> str:
        """Create namespaced cache key."""
        namespace_str = namespace.value if isinstance(namespace, CacheNamespace) else namespace
        return f"cliniclead:{namespace_str}:{key}"
    
    def _serialize(self, value: Any) -> bytes:
        """Serialize value for storage."""
        if self.config.use_pickle:
            data = pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
        else:
            data = json.dumps(value).encode('utf-8')
        
        # Compress if enabled and data is large enough
        if self.config.compression_enabled and len(data) > self.config.compression_threshold:
            import zlib
            data = b'Z' + zlib.compress(data, level=6)
        
        return data
    
    def _deserialize(self, data: bytes) -> Any:
        """Deserialize value from storage."""
        if not data:
            return None
        
        # Check for compression marker
        if data.startswith(b'Z'):
            import zlib
            data = zlib.decompress(data[1:])
        
        if self.config.use_pickle:
            return pickle.loads(data)
        else:
            return json.loads(data.decode('utf-8'))
    
    async def get(
        self,
        key: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
        default: Any = None,
    ) -> Any:
        """Get value from cache."""
        if not self._initialized:
            await self.initialize()
        
        start_time = time.time()
        full_key = self._make_key(namespace, key)
        
        try:
            data = await self._client.get(full_key)
            
            if data is None:
                self.stats.misses += 1
                self._update_namespace_stats(namespace, "misses")
                return default
            
            value = self._deserialize(data)
            self.stats.hits += 1
            self._update_namespace_stats(namespace, "hits")
            
            # Track analytics
            if self.config.track_hit_rate:
                await self._track_access(namespace, key, hit=True)
            
            return value
            
        except Exception as e:
            logger.error(f"Cache get error for {full_key}: {e}")
            self.stats.errors += 1
            return default
        finally:
            self.stats.total_time += time.time() - start_time
    
    async def set(
        self,
        key: str,
        value: Any,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
        ttl: Optional[int] = None,
    ) -> bool:
        """Set value in cache."""
        if not self._initialized:
            await self.initialize()
        
        start_time = time.time()
        full_key = self._make_key(namespace, key)
        ttl = ttl or self.config.default_ttl
        
        try:
            data = self._serialize(value)
            await self._client.setex(full_key, ttl, data)
            
            self.stats.sets += 1
            self._update_namespace_stats(namespace, "sets")
            
            return True
            
        except Exception as e:
            logger.error(f"Cache set error for {full_key}: {e}")
            self.stats.errors += 1
            return False
        finally:
            self.stats.total_time += time.time() - start_time
    
    async def delete(
        self,
        key: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
    ) -> bool:
        """Delete value from cache."""
        if not self._initialized:
            await self.initialize()
        
        full_key = self._make_key(namespace, key)
        
        try:
            result = await self._client.delete(full_key)
            self.stats.deletes += 1
            self._update_namespace_stats(namespace, "deletes")
            return bool(result)
            
        except Exception as e:
            logger.error(f"Cache delete error for {full_key}: {e}")
            self.stats.errors += 1
            return False
    
    async def delete_pattern(
        self,
        pattern: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
    ) -> int:
        """Delete all keys matching pattern."""
        if not self._initialized:
            await self.initialize()
        
        full_pattern = self._make_key(namespace, pattern)
        deleted_count = 0
        
        try:
            # Use SCAN to avoid blocking
            cursor = 0
            while True:
                cursor, keys = await self._client.scan(
                    cursor, match=full_pattern, count=100
                )
                
                if keys:
                    deleted_count += await self._client.delete(*keys)
                
                if cursor == 0:
                    break
            
            self.stats.deletes += deleted_count
            return deleted_count
            
        except Exception as e:
            logger.error(f"Cache delete pattern error for {full_pattern}: {e}")
            self.stats.errors += 1
            return 0
    
    async def clear_namespace(self, namespace: Union[str, CacheNamespace]) -> int:
        """Clear all keys in a namespace."""
        return await self.delete_pattern("*", namespace)
    
    async def exists(
        self,
        key: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
    ) -> bool:
        """Check if key exists in cache."""
        if not self._initialized:
            await self.initialize()
        
        full_key = self._make_key(namespace, key)
        
        try:
            return bool(await self._client.exists(full_key))
        except Exception as e:
            logger.error(f"Cache exists error for {full_key}: {e}")
            return False
    
    async def get_many(
        self,
        keys: List[str],
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
    ) -> Dict[str, Any]:
        """Get multiple values from cache."""
        if not self._initialized:
            await self.initialize()
        
        full_keys = [self._make_key(namespace, key) for key in keys]
        result = {}
        
        try:
            values = await self._client.mget(full_keys)
            
            for key, full_key, value in zip(keys, full_keys, values):
                if value is not None:
                    result[key] = self._deserialize(value)
                    self.stats.hits += 1
                else:
                    self.stats.misses += 1
            
            return result
            
        except Exception as e:
            logger.error(f"Cache get_many error: {e}")
            self.stats.errors += 1
            return {}
    
    async def set_many(
        self,
        data: Dict[str, Any],
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
        ttl: Optional[int] = None,
    ) -> bool:
        """Set multiple values in cache."""
        if not self._initialized:
            await self.initialize()
        
        ttl = ttl or self.config.default_ttl
        
        try:
            # Use pipeline for efficiency
            async with self._client.pipeline(transaction=True) as pipe:
                for key, value in data.items():
                    full_key = self._make_key(namespace, key)
                    serialized = self._serialize(value)
                    pipe.setex(full_key, ttl, serialized)
                
                await pipe.execute()
            
            self.stats.sets += len(data)
            return True
            
        except Exception as e:
            logger.error(f"Cache set_many error: {e}")
            self.stats.errors += 1
            return False
    
    async def increment(
        self,
        key: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
        amount: int = 1,
    ) -> int:
        """Increment a counter in cache."""
        if not self._initialized:
            await self.initialize()
        
        full_key = self._make_key(namespace, key)
        
        try:
            return await self._client.incrby(full_key, amount)
        except Exception as e:
            logger.error(f"Cache increment error for {full_key}: {e}")
            self.stats.errors += 1
            return 0
    
    async def get_ttl(
        self,
        key: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
    ) -> int:
        """Get remaining TTL for a key."""
        if not self._initialized:
            await self.initialize()
        
        full_key = self._make_key(namespace, key)
        
        try:
            ttl = await self._client.ttl(full_key)
            return max(0, ttl)
        except Exception as e:
            logger.error(f"Cache get_ttl error for {full_key}: {e}")
            return 0
    
    async def extend_ttl(
        self,
        key: str,
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
        ttl: Optional[int] = None,
    ) -> bool:
        """Extend TTL for a key."""
        if not self._initialized:
            await self.initialize()
        
        full_key = self._make_key(namespace, key)
        ttl = ttl or self.config.default_ttl
        
        try:
            return bool(await self._client.expire(full_key, ttl))
        except Exception as e:
            logger.error(f"Cache extend_ttl error for {full_key}: {e}")
            return False
    
    async def warm_cache(
        self,
        data_loader: Callable,
        keys: List[str],
        namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
        ttl: Optional[int] = None,
        batch_size: int = 100,
    ) -> int:
        """Warm cache with pre-loaded data."""
        warmed_count = 0
        
        for i in range(0, len(keys), batch_size):
            batch_keys = keys[i:i + batch_size]
            
            try:
                # Load data for batch
                data = await data_loader(batch_keys)
                
                # Cache the data
                if isinstance(data, dict):
                    await self.set_many(data, namespace, ttl)
                    warmed_count += len(data)
                
            except Exception as e:
                logger.error(f"Cache warming error: {e}")
        
        logger.info(f"Warmed {warmed_count} keys in {namespace}")
        return warmed_count
    
    def _update_namespace_stats(self, namespace: Union[str, CacheNamespace], operation: str) -> None:
        """Update namespace-specific statistics."""
        namespace_str = namespace.value if isinstance(namespace, CacheNamespace) else namespace
        
        if namespace_str not in self.stats.namespace_stats:
            self.stats.namespace_stats[namespace_str] = {
                "hits": 0, "misses": 0, "sets": 0, "deletes": 0
            }
        
        self.stats.namespace_stats[namespace_str][operation] = \
            self.stats.namespace_stats[namespace_str].get(operation, 0) + 1
    
    async def _track_access(self, namespace: Union[str, CacheNamespace], key: str, hit: bool) -> None:
        """Track cache access for analytics."""
        if not self.config.track_hit_rate:
            return
        
        # Sample based on rate
        import random
        if random.random() > self.config.analytics_sample_rate:
            return
        
        try:
            # Store access pattern for analysis
            analytics_key = f"analytics:{namespace}:{datetime.utcnow().strftime('%Y%m%d%H')}"
            field = f"{key}:{'hit' if hit else 'miss'}"
            await self._client.hincrby(analytics_key, field, 1)
            
            # Set TTL on analytics data (7 days)
            await self._client.expire(analytics_key, 604800)
            
        except Exception as e:
            logger.debug(f"Failed to track analytics: {e}")
    
    async def get_stats(self) -> dict:
        """Get cache statistics."""
        stats = self.stats.to_dict()
        
        # Add Redis info
        if self._initialized:
            try:
                info = await self._client.info()
                stats["redis_info"] = {
                    "used_memory_human": info.get("used_memory_human"),
                    "connected_clients": info.get("connected_clients"),
                    "total_connections_received": info.get("total_connections_received"),
                    "instantaneous_ops_per_sec": info.get("instantaneous_ops_per_sec"),
                }
            except Exception as e:
                logger.error(f"Failed to get Redis info: {e}")
        
        return stats
    
    async def optimize_memory(self) -> dict:
        """Optimize memory usage by removing expired keys and analyzing patterns."""
        if not self._initialized:
            await self.initialize()
        
        optimization_stats = {
            "expired_keys_removed": 0,
            "memory_before": None,
            "memory_after": None,
            "recommendations": [],
        }
        
        try:
            # Get initial memory usage
            info = await self._client.info("memory")
            optimization_stats["memory_before"] = info.get("used_memory_human")
            
            # Run Redis memory optimization commands
            await self._client.execute_command("MEMORY", "DOCTOR")
            
            # Remove expired keys (Redis does this lazily)
            # Force active expiration by accessing keys
            cursor = 0
            while True:
                cursor, keys = await self._client.scan(cursor, count=1000)
                if keys:
                    # Touch keys to trigger expiration
                    for key in keys:
                        await self._client.exists(key)
                
                if cursor == 0:
                    break
            
            # Get final memory usage
            info = await self._client.info("memory")
            optimization_stats["memory_after"] = info.get("used_memory_human")
            
            # Add recommendations based on usage patterns
            if self.stats.hit_rate < 50:
                optimization_stats["recommendations"].append(
                    "Low hit rate detected. Consider reviewing cache keys and TTL values."
                )
            
            return optimization_stats
            
        except Exception as e:
            logger.error(f"Memory optimization error: {e}")
            return optimization_stats


# Global cache instance
cache = RedisCache()


def cached(
    namespace: Union[str, CacheNamespace] = CacheNamespace.TEMP,
    ttl: Optional[int] = None,
    key_func: Optional[Callable] = None,
) -> Callable:
    """
    Decorator for caching function results.
    
    Args:
        namespace: Cache namespace
        ttl: Time to live in seconds
        key_func: Custom function to generate cache key
    
    Example:
        @cached(namespace=CacheNamespace.CLINICS, ttl=3600)
        async def get_clinic(clinic_id: int):
            return await db.get_clinic(clinic_id)
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        async def wrapper(*args, **kwargs):
            # Generate cache key
            if key_func:
                cache_key = key_func(*args, **kwargs)
            else:
                # Default key generation
                key_parts = [func.__name__]
                key_parts.extend(str(arg) for arg in args)
                key_parts.extend(f"{k}={v}" for k, v in sorted(kwargs.items()))
                cache_key = hashlib.md5(":".join(key_parts).encode()).hexdigest()
            
            # Try to get from cache
            cached_value = await cache.get(cache_key, namespace)
            if cached_value is not None:
                return cached_value
            
            # Call function and cache result
            result = await func(*args, **kwargs)
            await cache.set(cache_key, result, namespace, ttl)
            
            return result
        
        return wrapper
    return decorator


class CacheInvalidator:
    """Cache invalidation strategies."""
    
    def __init__(self, cache_instance: RedisCache):
        self.cache = cache_instance
        self._invalidation_rules: Dict[str, List[Tuple[str, str]]] = {}
    
    def register_invalidation(
        self,
        trigger_namespace: str,
        trigger_pattern: str,
        target_namespace: str,
        target_pattern: str,
    ) -> None:
        """
        Register cache invalidation rule.
        
        When keys matching trigger_pattern in trigger_namespace are updated,
        invalidate keys matching target_pattern in target_namespace.
        """
        if trigger_namespace not in self._invalidation_rules:
            self._invalidation_rules[trigger_namespace] = []
        
        self._invalidation_rules[trigger_namespace].append(
            (target_namespace, target_pattern)
        )
    
    async def invalidate(self, trigger_namespace: str, trigger_key: str) -> int:
        """Execute invalidation based on registered rules."""
        total_invalidated = 0
        
        rules = self._invalidation_rules.get(trigger_namespace, [])
        for target_namespace, target_pattern in rules:
            # Check if trigger key matches any rule pattern
            import fnmatch
            for rule_pattern in self._invalidation_rules.get(trigger_namespace, []):
                if fnmatch.fnmatch(trigger_key, rule_pattern[1]):
                    # Invalidate matching keys
                    count = await self.cache.delete_pattern(
                        target_pattern, target_namespace
                    )
                    total_invalidated += count
        
        return total_invalidated


# Global cache invalidator
invalidator = CacheInvalidator(cache)


# Register common invalidation patterns
invalidator.register_invalidation(
    CacheNamespace.CLINICS, "clinic:*",
    CacheNamespace.SEARCH_RESULTS, "search:clinics:*"
)
invalidator.register_invalidation(
    CacheNamespace.LEADS, "lead:*",
    CacheNamespace.API_RESPONSES, "api:leads:*"
)