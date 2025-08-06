"""Application-Level Caching for ClinicLead CRM

This module provides in-memory caching with LRU eviction, function decorators,
request-response caching middleware, and background cache refresh mechanisms.
"""

import asyncio
import hashlib
import json
import time
from collections import OrderedDict
from datetime import datetime, timedelta
from functools import lru_cache, wraps
from typing import Any, Callable, Dict, List, Optional, Set, Tuple, Union

from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

from app.core.cache import CacheNamespace, cache as redis_cache
from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
settings = get_settings()


class LRUCache:
    """Thread-safe LRU cache implementation."""
    
    def __init__(self, max_size: int = 1000, ttl_seconds: int = 3600):
        self.max_size = max_size
        self.ttl_seconds = ttl_seconds
        self.cache: OrderedDict[str, Tuple[Any, float]] = OrderedDict()
        self._lock = asyncio.Lock()
        self.hits = 0
        self.misses = 0
    
    async def get(self, key: str) -> Optional[Any]:
        """Get value from cache."""
        async with self._lock:
            if key not in self.cache:
                self.misses += 1
                return None
            
            value, expiry = self.cache[key]
            
            # Check if expired
            if time.time() > expiry:
                del self.cache[key]
                self.misses += 1
                return None
            
            # Move to end (most recently used)
            self.cache.move_to_end(key)
            self.hits += 1
            return value
    
    async def set(self, key: str, value: Any, ttl: Optional[int] = None) -> None:
        """Set value in cache."""
        async with self._lock:
            ttl = ttl or self.ttl_seconds
            expiry = time.time() + ttl
            
            # Remove oldest if at capacity
            if len(self.cache) >= self.max_size and key not in self.cache:
                self.cache.popitem(last=False)
            
            self.cache[key] = (value, expiry)
            self.cache.move_to_end(key)
    
    async def delete(self, key: str) -> bool:
        """Delete value from cache."""
        async with self._lock:
            if key in self.cache:
                del self.cache[key]
                return True
            return False
    
    async def clear(self) -> None:
        """Clear all cache entries."""
        async with self._lock:
            self.cache.clear()
    
    async def cleanup_expired(self) -> int:
        """Remove expired entries."""
        async with self._lock:
            current_time = time.time()
            expired_keys = [
                key for key, (_, expiry) in self.cache.items()
                if current_time > expiry
            ]
            
            for key in expired_keys:
                del self.cache[key]
            
            return len(expired_keys)
    
    @property
    def hit_rate(self) -> float:
        """Calculate cache hit rate."""
        total = self.hits + self.misses
        return (self.hits / total * 100) if total > 0 else 0.0
    
    def stats(self) -> Dict[str, Any]:
        """Get cache statistics."""
        return {
            "size": len(self.cache),
            "max_size": self.max_size,
            "hits": self.hits,
            "misses": self.misses,
            "hit_rate": self.hit_rate,
        }


class MultiLevelCache:
    """Multi-level cache with L1 (memory) and L2 (Redis)."""
    
    def __init__(
        self,
        l1_max_size: int = 1000,
        l1_ttl: int = 300,  # 5 minutes
        l2_namespace: CacheNamespace = CacheNamespace.TEMP,
        l2_ttl: int = 3600,  # 1 hour
    ):
        self.l1_cache = LRUCache(max_size=l1_max_size, ttl_seconds=l1_ttl)
        self.l2_namespace = l2_namespace
        self.l2_ttl = l2_ttl
        self.stats = {
            "l1_hits": 0,
            "l2_hits": 0,
            "misses": 0,
        }
    
    async def get(self, key: str) -> Optional[Any]:
        """Get value from cache (checks L1, then L2)."""
        # Check L1
        value = await self.l1_cache.get(key)
        if value is not None:
            self.stats["l1_hits"] += 1
            return value
        
        # Check L2
        value = await redis_cache.get(key, self.l2_namespace)
        if value is not None:
            self.stats["l2_hits"] += 1
            # Promote to L1
            await self.l1_cache.set(key, value)
            return value
        
        self.stats["misses"] += 1
        return None
    
    async def set(
        self,
        key: str,
        value: Any,
        l1_ttl: Optional[int] = None,
        l2_ttl: Optional[int] = None,
    ) -> None:
        """Set value in both cache levels."""
        # Set in L1
        await self.l1_cache.set(key, value, l1_ttl)
        
        # Set in L2
        await redis_cache.set(key, value, self.l2_namespace, l2_ttl or self.l2_ttl)
    
    async def delete(self, key: str) -> bool:
        """Delete value from both cache levels."""
        l1_deleted = await self.l1_cache.delete(key)
        l2_deleted = await redis_cache.delete(key, self.l2_namespace)
        return l1_deleted or l2_deleted
    
    def get_stats(self) -> Dict[str, Any]:
        """Get multi-level cache statistics."""
        total_hits = self.stats["l1_hits"] + self.stats["l2_hits"]
        total_requests = total_hits + self.stats["misses"]
        
        return {
            "l1_stats": self.l1_cache.stats(),
            "l2_stats": {
                "hits": self.stats["l2_hits"],
                "namespace": self.l2_namespace.value,
            },
            "overall": {
                "total_requests": total_requests,
                "total_hits": total_hits,
                "misses": self.stats["misses"],
                "hit_rate": (total_hits / total_requests * 100) if total_requests > 0 else 0,
                "l1_hit_rate": (self.stats["l1_hits"] / total_requests * 100) if total_requests > 0 else 0,
                "l2_hit_rate": (self.stats["l2_hits"] / total_requests * 100) if total_requests > 0 else 0,
            },
        }


# Global cache instances
_cache_instances: Dict[str, MultiLevelCache] = {}


def get_cache(namespace: CacheNamespace) -> MultiLevelCache:
    """Get or create cache instance for namespace."""
    if namespace.value not in _cache_instances:
        _cache_instances[namespace.value] = MultiLevelCache(
            l1_max_size=1000,
            l1_ttl=300,
            l2_namespace=namespace,
            l2_ttl=3600,
        )
    return _cache_instances[namespace.value]


def cached_result(
    namespace: CacheNamespace = CacheNamespace.TEMP,
    ttl: int = 3600,
    key_prefix: Optional[str] = None,
    key_func: Optional[Callable] = None,
    refresh_after: Optional[int] = None,
) -> Callable:
    """
    Decorator for caching function results with multi-level caching.
    
    Args:
        namespace: Cache namespace
        ttl: Time to live in seconds
        key_prefix: Prefix for cache keys
        key_func: Custom function to generate cache key
        refresh_after: Refresh cache after this many seconds (background)
    
    Example:
        @cached_result(namespace=CacheNamespace.CLINICS, ttl=3600)
        async def get_clinic_details(clinic_id: int):
            return await fetch_clinic_from_db(clinic_id)
    """
    def decorator(func: Callable) -> Callable:
        cache = get_cache(namespace)
        
        @wraps(func)
        async def wrapper(*args, **kwargs):
            # Generate cache key
            if key_func:
                cache_key = key_func(*args, **kwargs)
            else:
                key_parts = [key_prefix or func.__name__]
                key_parts.extend(str(arg) for arg in args)
                key_parts.extend(f"{k}={v}" for k, v in sorted(kwargs.items()))
                cache_key = hashlib.md5(":".join(key_parts).encode()).hexdigest()
            
            # Try to get from cache
            cached_value = await cache.get(cache_key)
            
            # Check if refresh needed
            if cached_value is not None and refresh_after:
                # Get TTL from Redis to check age
                remaining_ttl = await redis_cache.get_ttl(cache_key, namespace)
                age = ttl - remaining_ttl
                
                if age > refresh_after:
                    # Refresh in background
                    asyncio.create_task(_refresh_cache(
                        func, cache, cache_key, ttl, args, kwargs
                    ))
            
            if cached_value is not None:
                return cached_value
            
            # Call function and cache result
            result = await func(*args, **kwargs)
            await cache.set(cache_key, result, l2_ttl=ttl)
            
            return result
        
        # Add cache control methods
        wrapper.cache_clear = lambda: asyncio.create_task(cache.l1_cache.clear())
        wrapper.cache_stats = lambda: cache.get_stats()
        
        return wrapper
    return decorator


async def _refresh_cache(
    func: Callable,
    cache: MultiLevelCache,
    cache_key: str,
    ttl: int,
    args: tuple,
    kwargs: dict,
) -> None:
    """Background cache refresh."""
    try:
        result = await func(*args, **kwargs)
        await cache.set(cache_key, result, l2_ttl=ttl)
        logger.debug(f"Refreshed cache for {cache_key}")
    except Exception as e:
        logger.error(f"Failed to refresh cache: {e}")


class CacheMiddleware(BaseHTTPMiddleware):
    """HTTP response caching middleware."""
    
    def __init__(
        self,
        app: ASGIApp,
        cache_paths: Optional[Dict[str, int]] = None,
        default_ttl: int = 300,
        cache_methods: Set[str] = {"GET"},
        cache_status_codes: Set[int] = {200},
        key_prefix: str = "http",
    ):
        super().__init__(app)
        self.cache_paths = cache_paths or {}
        self.default_ttl = default_ttl
        self.cache_methods = cache_methods
        self.cache_status_codes = cache_status_codes
        self.key_prefix = key_prefix
        self.cache = get_cache(CacheNamespace.API_RESPONSES)
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        """Process request with caching."""
        # Check if request should be cached
        if not self._should_cache_request(request):
            return await call_next(request)
        
        # Generate cache key
        cache_key = self._generate_cache_key(request)
        
        # Try to get from cache
        cached_response = await self.cache.get(cache_key)
        if cached_response:
            # Return cached response
            return Response(
                content=cached_response["content"],
                status_code=cached_response["status_code"],
                headers=cached_response["headers"],
                media_type=cached_response["media_type"],
            )
        
        # Call endpoint
        response = await call_next(request)
        
        # Cache response if appropriate
        if response.status_code in self.cache_status_codes:
            await self._cache_response(request, response, cache_key)
        
        return response
    
    def _should_cache_request(self, request: Request) -> bool:
        """Check if request should be cached."""
        if request.method not in self.cache_methods:
            return False
        
        # Check specific paths
        path = request.url.path
        if self.cache_paths:
            for cache_path in self.cache_paths:
                if path.startswith(cache_path):
                    return True
            return False
        
        # Cache all GET requests by default
        return True
    
    def _generate_cache_key(self, request: Request) -> str:
        """Generate cache key for request."""
        # Include method, path, and query parameters
        key_parts = [
            self.key_prefix,
            request.method,
            request.url.path,
        ]
        
        # Add sorted query parameters
        if request.url.query:
            key_parts.append(request.url.query)
        
        # Add relevant headers (e.g., Accept, Authorization)
        for header in ["accept", "authorization"]:
            if header in request.headers:
                key_parts.append(f"{header}:{request.headers[header]}")
        
        return hashlib.md5(":".join(key_parts).encode()).hexdigest()
    
    async def _cache_response(
        self,
        request: Request,
        response: Response,
        cache_key: str,
    ) -> None:
        """Cache response data."""
        # Read response body
        body = b""
        async for chunk in response.body_iterator:
            body += chunk
        
        # Determine TTL
        path = request.url.path
        ttl = self.default_ttl
        for cache_path, path_ttl in self.cache_paths.items():
            if path.startswith(cache_path):
                ttl = path_ttl
                break
        
        # Cache response data
        cache_data = {
            "content": body,
            "status_code": response.status_code,
            "headers": dict(response.headers),
            "media_type": response.media_type,
            "cached_at": datetime.utcnow().isoformat(),
        }
        
        await self.cache.set(cache_key, cache_data, l2_ttl=ttl)
        
        # Reset response body
        response = Response(
            content=body,
            status_code=response.status_code,
            headers=dict(response.headers),
            media_type=response.media_type,
        )


class SessionCache:
    """User session-based caching."""
    
    def __init__(self, ttl: int = 1800):  # 30 minutes
        self.ttl = ttl
        self.cache = get_cache(CacheNamespace.SESSIONS)
    
    async def get_user_data(self, user_id: str, key: str) -> Optional[Any]:
        """Get user-specific cached data."""
        cache_key = f"user:{user_id}:{key}"
        return await self.cache.get(cache_key)
    
    async def set_user_data(
        self,
        user_id: str,
        key: str,
        value: Any,
        ttl: Optional[int] = None,
    ) -> None:
        """Set user-specific cached data."""
        cache_key = f"user:{user_id}:{key}"
        await self.cache.set(cache_key, value, l2_ttl=ttl or self.ttl)
    
    async def clear_user_cache(self, user_id: str) -> int:
        """Clear all cache for a user."""
        pattern = f"user:{user_id}:*"
        return await redis_cache.delete_pattern(pattern, CacheNamespace.SESSIONS)


class CacheRefreshScheduler:
    """Background cache refresh scheduler."""
    
    def __init__(self):
        self.refresh_tasks: Dict[str, Dict[str, Any]] = {}
        self._running = False
        self._task: Optional[asyncio.Task] = None
    
    def register_refresh(
        self,
        key: str,
        func: Callable,
        args: tuple = (),
        kwargs: Optional[dict] = None,
        interval: int = 3600,
        namespace: CacheNamespace = CacheNamespace.TEMP,
        ttl: int = 3600,
    ) -> None:
        """Register a cache refresh task."""
        self.refresh_tasks[key] = {
            "func": func,
            "args": args,
            "kwargs": kwargs or {},
            "interval": interval,
            "namespace": namespace,
            "ttl": ttl,
            "last_refresh": 0,
        }
    
    def unregister_refresh(self, key: str) -> None:
        """Unregister a cache refresh task."""
        self.refresh_tasks.pop(key, None)
    
    async def start(self) -> None:
        """Start the refresh scheduler."""
        if self._running:
            return
        
        self._running = True
        self._task = asyncio.create_task(self._refresh_loop())
        logger.info("Cache refresh scheduler started")
    
    async def stop(self) -> None:
        """Stop the refresh scheduler."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("Cache refresh scheduler stopped")
    
    async def _refresh_loop(self) -> None:
        """Main refresh loop."""
        while self._running:
            try:
                current_time = time.time()
                
                for key, task_info in self.refresh_tasks.items():
                    if current_time - task_info["last_refresh"] >= task_info["interval"]:
                        asyncio.create_task(self._refresh_cache(key, task_info))
                        task_info["last_refresh"] = current_time
                
                # Sleep for a short interval
                await asyncio.sleep(60)  # Check every minute
                
            except Exception as e:
                logger.error(f"Cache refresh loop error: {e}")
                await asyncio.sleep(60)
    
    async def _refresh_cache(self, key: str, task_info: Dict[str, Any]) -> None:
        """Refresh a specific cache entry."""
        try:
            # Call the function
            result = await task_info["func"](*task_info["args"], **task_info["kwargs"])
            
            # Cache the result
            cache = get_cache(task_info["namespace"])
            await cache.set(key, result, l2_ttl=task_info["ttl"])
            
            logger.debug(f"Refreshed cache for {key}")
            
        except Exception as e:
            logger.error(f"Failed to refresh cache for {key}: {e}")


# Global refresh scheduler
cache_refresher = CacheRefreshScheduler()


# Cache warmup utility
async def warm_cache_on_startup() -> None:
    """Warm up cache on application startup."""
    logger.info("Starting cache warmup...")
    
    try:
        # Example: Warm up frequently accessed data
        # This should be customized based on application needs
        
        # Start with empty stats
        stats = {
            "warmed_keys": 0,
            "errors": 0,
        }
        
        # Add specific warmup logic here based on application patterns
        # For example:
        # - Load top clinics by HBOT score
        # - Load active leads
        # - Load configuration data
        
        logger.info(f"Cache warmup completed: {stats}")
        
    except Exception as e:
        logger.error(f"Cache warmup failed: {e}")


# Cleanup utility
async def cleanup_caches() -> None:
    """Clean up expired cache entries."""
    cleaned = 0
    
    for cache_instance in _cache_instances.values():
        cleaned += await cache_instance.l1_cache.cleanup_expired()
    
    logger.info(f"Cleaned up {cleaned} expired cache entries")