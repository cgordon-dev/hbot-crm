"""
ClinicLead CRM - Dependency Injection System

This module provides dependency injection for FastAPI endpoints including:
- Database session management
- Authentication and authorization
- Rate limiting
- Caching
- External service connections
"""

from typing import AsyncGenerator, Optional, Dict, Any
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from sqlalchemy.ext.asyncio import AsyncSession
import redis.asyncio as redis
import httpx
from jose import JWTError, jwt
from datetime import datetime, timedelta
import logging

from app.core.config import settings
from app.db.session import async_session_maker
from app.core.logging import get_logger

logger = get_logger(__name__)
security = HTTPBearer(auto_error=False)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    Database session dependency.
    
    Yields:
        AsyncSession: Database session for request lifecycle
    """
    async with async_session_maker() as session:
        try:
            yield session
        except Exception as e:
            logger.error(f"Database session error: {e}")
            await session.rollback()
            raise
        finally:
            await session.close()


class RedisConnection:
    """Redis connection manager with automatic reconnection."""
    
    def __init__(self):
        self._pool: Optional[redis.Redis] = None
    
    async def get_redis(self) -> redis.Redis:
        """Get Redis connection with lazy initialization."""
        if self._pool is None:
            try:
                self._pool = redis.from_url(
                    settings.REDIS_URL,
                    encoding="utf-8",
                    decode_responses=True,
                    max_connections=20,
                    retry_on_timeout=True,
                    socket_connect_timeout=5,
                    socket_timeout=5,
                )
                # Test connection
                await self._pool.ping()
                logger.info("Redis connection established")
            except Exception as e:
                logger.error(f"Redis connection failed: {e}")
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Cache service unavailable"
                )
        return self._pool
    
    async def close(self):
        """Close Redis connection pool."""
        if self._pool:
            await self._pool.close()
            self._pool = None

# Global Redis connection manager
redis_manager = RedisConnection()


async def get_redis() -> redis.Redis:
    """
    Redis dependency for caching and session management.
    
    Returns:
        redis.Redis: Redis connection
    """
    return await redis_manager.get_redis()


class HTTPClientManager:
    """HTTP client manager for external API calls."""
    
    def __init__(self):
        self._client: Optional[httpx.AsyncClient] = None
    
    async def get_client(self) -> httpx.AsyncClient:
        """Get HTTP client with lazy initialization."""
        if self._client is None:
            timeout = httpx.Timeout(
                connect=settings.EXTERNAL_API_TIMEOUT,
                read=settings.EXTERNAL_API_TIMEOUT,
                write=settings.EXTERNAL_API_TIMEOUT,
                pool=settings.EXTERNAL_API_TIMEOUT,
            )
            
            self._client = httpx.AsyncClient(
                timeout=timeout,
                limits=httpx.Limits(
                    max_connections=20,
                    max_keepalive_connections=5,
                ),
                headers={
                    "User-Agent": f"{settings.APP_NAME}/{settings.VERSION}",
                    "Accept": "application/json",
                },
            )
            logger.info("HTTP client initialized")
        
        return self._client
    
    async def close(self):
        """Close HTTP client."""
        if self._client:
            await self._client.aclose()
            self._client = None

# Global HTTP client manager
http_manager = HTTPClientManager()


async def get_http_client() -> httpx.AsyncClient:
    """
    HTTP client dependency for external API calls.
    
    Returns:
        httpx.AsyncClient: HTTP client instance
    """
    return await http_manager.get_client()


class RateLimiter:
    """Rate limiting implementation using Redis."""
    
    def __init__(self, requests: int = None, window: int = None):
        self.requests = requests or settings.RATE_LIMIT_REQUESTS
        self.window = window or settings.RATE_LIMIT_WINDOW
    
    async def __call__(
        self, 
        request: Request, 
        redis_client: redis.Redis = Depends(get_redis)
    ) -> bool:
        """
        Rate limiting middleware.
        
        Args:
            request: FastAPI request object
            redis_client: Redis client for rate limit storage
            
        Returns:
            bool: True if within rate limit
            
        Raises:
            HTTPException: If rate limit exceeded
        """
        if not settings.RATE_LIMIT_ENABLED:
            return True
        
        # Use client IP as identifier
        client_ip = request.client.host if request.client else "unknown"
        key = f"{settings.CACHE_PREFIX}:rate_limit:{client_ip}"
        
        try:
            # Get current count
            current = await redis_client.get(key)
            
            if current is None:
                # First request in window
                await redis_client.setex(key, self.window, 1)
                return True
            
            if int(current) >= self.requests:
                logger.warning(f"Rate limit exceeded for IP: {client_ip}")
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail=f"Rate limit exceeded. Max {self.requests} requests per {self.window} seconds",
                    headers={"Retry-After": str(self.window)},
                )
            
            # Increment counter
            await redis_client.incr(key)
            return True
            
        except redis.RedisError as e:
            logger.error(f"Rate limiting error: {e}")
            # Fail open - allow request if Redis is down
            return True


# Rate limiter instances
default_rate_limiter = RateLimiter()
strict_rate_limiter = RateLimiter(requests=10, window=60)  # For sensitive endpoints


class AuthManager:
    """Authentication and authorization manager."""
    
    @staticmethod
    def create_access_token(data: Dict[str, Any], expires_delta: Optional[timedelta] = None) -> str:
        """
        Create JWT access token.
        
        Args:
            data: Token payload data
            expires_delta: Token expiration time
            
        Returns:
            str: JWT token
        """
        to_encode = data.copy()
        if expires_delta:
            expire = datetime.utcnow() + expires_delta
        else:
            expire = datetime.utcnow() + timedelta(minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES)
        
        to_encode.update({"exp": expire})
        encoded_jwt = jwt.encode(to_encode, settings.SECRET_KEY, algorithm=settings.SECURITY_ALGORITHM)
        return encoded_jwt
    
    @staticmethod
    def verify_token(token: str) -> Optional[Dict[str, Any]]:
        """
        Verify and decode JWT token.
        
        Args:
            token: JWT token string
            
        Returns:
            Optional[Dict]: Token payload if valid, None otherwise
        """
        try:
            payload = jwt.decode(token, settings.SECRET_KEY, algorithms=[settings.SECURITY_ALGORITHM])
            return payload
        except JWTError:
            return None


auth_manager = AuthManager()


async def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(security),
    db: AsyncSession = Depends(get_db)
) -> Optional[Dict[str, Any]]:
    """
    Get current authenticated user from JWT token.
    
    Args:
        credentials: HTTP authorization credentials
        db: Database session
        
    Returns:
        Optional[Dict]: User data if authenticated, None otherwise
    """
    if not credentials:
        return None
    
    token_data = auth_manager.verify_token(credentials.credentials)
    if not token_data:
        return None
    
    # TODO: Implement user lookup from database
    # For now, return token data as user info
    return token_data


async def require_auth(
    current_user: Optional[Dict[str, Any]] = Depends(get_current_user)
) -> Dict[str, Any]:
    """
    Require authentication for endpoint access.
    
    Args:
        current_user: Current user from token
        
    Returns:
        Dict: Authenticated user data
        
    Raises:
        HTTPException: If not authenticated
    """
    if not current_user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return current_user


class CacheManager:
    """Cache management with Redis backend."""
    
    @staticmethod
    async def get_cached(
        key: str, 
        redis_client: redis.Redis = Depends(get_redis)
    ) -> Optional[str]:
        """
        Get cached value by key.
        
        Args:
            key: Cache key
            redis_client: Redis client
            
        Returns:
            Optional[str]: Cached value if exists
        """
        try:
            prefixed_key = f"{settings.CACHE_PREFIX}:{key}"
            return await redis_client.get(prefixed_key)
        except redis.RedisError as e:
            logger.error(f"Cache get error: {e}")
            return None
    
    @staticmethod
    async def set_cache(
        key: str, 
        value: str, 
        ttl: int = None,
        redis_client: redis.Redis = Depends(get_redis)
    ) -> bool:
        """
        Set cached value with TTL.
        
        Args:
            key: Cache key
            value: Value to cache
            ttl: Time to live in seconds
            redis_client: Redis client
            
        Returns:
            bool: True if successful
        """
        try:
            prefixed_key = f"{settings.CACHE_PREFIX}:{key}"
            ttl = ttl or settings.CACHE_TTL
            await redis_client.setex(prefixed_key, ttl, value)
            return True
        except redis.RedisError as e:
            logger.error(f"Cache set error: {e}")
            return False
    
    @staticmethod
    async def delete_cache(
        key: str,
        redis_client: redis.Redis = Depends(get_redis)
    ) -> bool:
        """
        Delete cached value.
        
        Args:
            key: Cache key
            redis_client: Redis client
            
        Returns:
            bool: True if successful
        """
        try:
            prefixed_key = f"{settings.CACHE_PREFIX}:{key}"
            await redis_client.delete(prefixed_key)
            return True
        except redis.RedisError as e:
            logger.error(f"Cache delete error: {e}")
            return False


cache_manager = CacheManager()


async def get_pagination_params(
    page: int = 1,
    size: int = None,
) -> Dict[str, int]:
    """
    Get pagination parameters with validation.
    
    Args:
        page: Page number (1-based)
        size: Page size
        
    Returns:
        Dict: Pagination parameters with offset and limit
        
    Raises:
        HTTPException: If parameters are invalid
    """
    if page < 1:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Page number must be greater than 0"
        )
    
    if size is None:
        size = settings.DEFAULT_PAGE_SIZE
    
    if size < 1 or size > settings.MAX_PAGE_SIZE:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Page size must be between 1 and {settings.MAX_PAGE_SIZE}"
        )
    
    offset = (page - 1) * size
    return {
        "offset": offset,
        "limit": size,
        "page": page,
        "size": size
    }


# Cleanup function for application shutdown
async def cleanup_dependencies():
    """Clean up all dependency resources."""
    await redis_manager.close()
    await http_manager.close()
    logger.info("Dependencies cleaned up")