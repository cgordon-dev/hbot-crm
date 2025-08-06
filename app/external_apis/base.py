"""
Base API Client Infrastructure

Advanced base classes for external API clients with comprehensive rate limiting,
circuit breaker patterns, caching, and metrics collection.
"""

import asyncio
import hashlib
import json
import time
from abc import ABC, abstractmethod
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, AsyncGenerator, Dict, List, Optional, Tuple, Union

import httpx
import structlog
from pydantic import BaseModel, Field
from redis.asyncio import Redis

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"      # Normal operation
    OPEN = "open"          # Circuit is open, failing fast
    HALF_OPEN = "half_open" # Testing if service is back


class APIError(Exception):
    """Base exception for API client errors."""
    
    def __init__(
        self, 
        message: str, 
        status_code: Optional[int] = None, 
        response_data: Optional[Dict] = None,
        retryable: bool = True
    ):
        super().__init__(message)
        self.status_code = status_code
        self.response_data = response_data
        self.retryable = retryable


class RateLimitError(APIError):
    """Exception raised when API rate limit is exceeded."""
    
    def __init__(self, retry_after: Optional[int] = None, daily_limit_reached: bool = False):
        message = "Daily API rate limit exceeded" if daily_limit_reached else "API rate limit exceeded"
        super().__init__(message, retryable=not daily_limit_reached)
        self.retry_after = retry_after
        self.daily_limit_reached = daily_limit_reached


class CircuitBreakerError(APIError):
    """Exception raised when circuit breaker is open."""
    
    def __init__(self, retry_after: Optional[int] = None):
        super().__init__("Circuit breaker is open", retryable=True)
        self.retry_after = retry_after


class TokenBucket:
    """Token bucket algorithm for rate limiting."""
    
    def __init__(self, capacity: int, refill_rate: float, initial_tokens: Optional[int] = None):
        self.capacity = capacity
        self.refill_rate = refill_rate  # tokens per second
        self.tokens = initial_tokens if initial_tokens is not None else capacity
        self.last_refill = time.time()
        self._lock = asyncio.Lock()
    
    async def consume(self, tokens: int = 1) -> bool:
        """
        Try to consume tokens from bucket.
        
        Args:
            tokens: Number of tokens to consume
            
        Returns:
            True if tokens were consumed, False if not enough tokens
        """
        async with self._lock:
            now = time.time()
            # Add tokens based on time elapsed
            time_passed = now - self.last_refill
            self.tokens = min(self.capacity, self.tokens + time_passed * self.refill_rate)
            self.last_refill = now
            
            if self.tokens >= tokens:
                self.tokens -= tokens
                return True
            return False
    
    async def wait_for_tokens(self, tokens: int = 1) -> float:
        """
        Calculate time to wait for tokens to be available.
        
        Args:
            tokens: Number of tokens needed
            
        Returns:
            Time to wait in seconds
        """
        async with self._lock:
            if self.tokens >= tokens:
                return 0.0
            
            needed_tokens = tokens - self.tokens
            return needed_tokens / self.refill_rate


class CircuitBreaker:
    """Circuit breaker pattern implementation."""
    
    def __init__(
        self, 
        failure_threshold: int = 5,
        recovery_timeout: int = 30,
        expected_exception: type = APIError
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.expected_exception = expected_exception
        
        self.failure_count = 0
        self.last_failure_time: Optional[float] = None
        self.state = CircuitState.CLOSED
        self._lock = asyncio.Lock()
    
    async def call(self, func, *args, **kwargs):
        """Execute function with circuit breaker protection."""
        async with self._lock:
            if self.state == CircuitState.OPEN:
                if self._should_attempt_reset():
                    self.state = CircuitState.HALF_OPEN
                    logger.info("Circuit breaker moving to HALF_OPEN state")
                else:
                    time_to_wait = self.recovery_timeout - (time.time() - self.last_failure_time)
                    raise CircuitBreakerError(retry_after=int(time_to_wait))
        
        try:
            result = await func(*args, **kwargs)
            await self._on_success()
            return result
        except self.expected_exception as e:
            await self._on_failure()
            raise
    
    def _should_attempt_reset(self) -> bool:
        """Check if enough time has passed to attempt reset."""
        return (
            self.last_failure_time is not None and
            time.time() - self.last_failure_time >= self.recovery_timeout
        )
    
    async def _on_success(self):
        """Handle successful call."""
        async with self._lock:
            self.failure_count = 0
            if self.state == CircuitState.HALF_OPEN:
                self.state = CircuitState.CLOSED
                logger.info("Circuit breaker reset to CLOSED state")
    
    async def _on_failure(self):
        """Handle failed call."""
        async with self._lock:
            self.failure_count += 1
            self.last_failure_time = time.time()
            
            if self.failure_count >= self.failure_threshold:
                self.state = CircuitState.OPEN
                logger.warning(
                    f"Circuit breaker opened after {self.failure_count} failures"
                )


class APIMetrics:
    """Collect and track API metrics."""
    
    def __init__(self):
        self.request_count = 0
        self.success_count = 0
        self.error_count = 0
        self.total_response_time = 0.0
        self.cache_hits = 0
        self.cache_misses = 0
        self.rate_limit_hits = 0
        self.circuit_breaker_trips = 0
        self.start_time = time.time()
        self._lock = asyncio.Lock()
    
    async def record_request(self, response_time: float, success: bool = True):
        """Record a request."""
        async with self._lock:
            self.request_count += 1
            self.total_response_time += response_time
            if success:
                self.success_count += 1
            else:
                self.error_count += 1
    
    async def record_cache_hit(self):
        """Record a cache hit."""
        async with self._lock:
            self.cache_hits += 1
    
    async def record_cache_miss(self):
        """Record a cache miss."""
        async with self._lock:
            self.cache_misses += 1
    
    async def record_rate_limit(self):
        """Record a rate limit hit."""
        async with self._lock:
            self.rate_limit_hits += 1
    
    async def record_circuit_breaker_trip(self):
        """Record a circuit breaker trip."""
        async with self._lock:
            self.circuit_breaker_trips += 1
    
    def get_stats(self) -> Dict[str, Any]:
        """Get current metrics."""
        uptime = time.time() - self.start_time
        return {
            'uptime_seconds': uptime,
            'request_count': self.request_count,
            'success_count': self.success_count,
            'error_count': self.error_count,
            'success_rate': self.success_count / max(self.request_count, 1),
            'average_response_time': self.total_response_time / max(self.request_count, 1),
            'requests_per_second': self.request_count / max(uptime, 1),
            'cache_hit_rate': self.cache_hits / max(self.cache_hits + self.cache_misses, 1),
            'cache_hits': self.cache_hits,
            'cache_misses': self.cache_misses,
            'rate_limit_hits': self.rate_limit_hits,
            'circuit_breaker_trips': self.circuit_breaker_trips,
        }


class BaseAPIClient(ABC):
    """
    Abstract base class for external API clients.
    
    Provides foundation for HTTP requests, error handling, and response validation.
    Extended by RateLimitedAPIClient and CachedAPIClient for additional features.
    """
    
    def __init__(
        self,
        base_url: str,
        timeout: int = 30,
        max_retries: int = 3,
        retry_delay: float = 1.0,
        user_agent: Optional[str] = None,
    ):
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.user_agent = user_agent or "ClinicLead-CRM/1.0"
        
        self._client: Optional[httpx.AsyncClient] = None
        self.metrics = APIMetrics()
        
        # Get settings
        self.settings = get_settings()
    
    @asynccontextmanager
    async def get_client(self) -> AsyncGenerator[httpx.AsyncClient, None]:
        """Get HTTP client with proper cleanup."""
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(self.timeout),
                headers=self._get_default_headers(),
                limits=httpx.Limits(max_keepalive_connections=20, max_connections=100),
            )
        
        try:
            yield self._client
        finally:
            # Client cleanup handled in __aexit__
            pass
    
    async def __aenter__(self):
        """Async context manager entry."""
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self._client:
            await self._client.aclose()
    
    @abstractmethod
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default headers for requests."""
        return {
            "User-Agent": self.user_agent,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
    
    @abstractmethod
    def _get_auth_headers(self) -> Dict[str, str]:
        """Get authentication headers."""
        pass
    
    def _build_url(self, endpoint: str) -> str:
        """Build full URL from endpoint."""
        return f"{self.base_url}/{endpoint.lstrip('/')}"
    
    async def _make_request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        data: Optional[Union[str, bytes]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """
        Make HTTP request with retry logic and error handling.
        
        Args:
            method: HTTP method
            endpoint: API endpoint
            params: Query parameters
            json_data: JSON request body
            data: Raw request body
            headers: Additional headers
            
        Returns:
            Response data as dictionary
            
        Raises:
            APIError: For API-related errors
            RateLimitError: For rate limit errors
        """
        url = self._build_url(endpoint)
        request_headers = {**self._get_default_headers(), **self._get_auth_headers()}
        if headers:
            request_headers.update(headers)
        
        start_time = time.time()
        last_exception = None
        
        for attempt in range(self.max_retries + 1):
            try:
                async with self.get_client() as client:
                    logger.debug(
                        "Making API request",
                        method=method,
                        url=url,
                        attempt=attempt + 1,
                        max_attempts=self.max_retries + 1,
                    )
                    
                    response = await client.request(
                        method=method,
                        url=url,
                        params=params,
                        json=json_data,
                        content=data,
                        headers=request_headers,
                    )
                    
                    response_time = time.time() - start_time
                    response_data = await self._handle_response(response)
                    
                    await self.metrics.record_request(response_time, success=True)
                    
                    logger.debug(
                        "API request successful",
                        status_code=response.status_code,
                        response_time=response_time,
                    )
                    
                    return response_data
            
            except RateLimitError as e:
                await self.metrics.record_rate_limit()
                if attempt == self.max_retries:
                    raise
                
                wait_time = e.retry_after or (self.retry_delay * (2 ** attempt))
                logger.warning(
                    "Rate limit exceeded, retrying",
                    wait_time=wait_time,
                    attempt=attempt + 1,
                )
                await asyncio.sleep(wait_time)
                last_exception = e
            
            except APIError as e:
                if attempt == self.max_retries or not e.retryable:
                    await self.metrics.record_request(time.time() - start_time, success=False)
                    raise
                
                wait_time = self.retry_delay * (2 ** attempt)
                logger.warning(
                    "API request failed, retrying",
                    error=str(e),
                    status_code=e.status_code,
                    wait_time=wait_time,
                    attempt=attempt + 1,
                )
                await asyncio.sleep(wait_time)
                last_exception = e
            
            except Exception as e:
                if attempt == self.max_retries:
                    await self.metrics.record_request(time.time() - start_time, success=False)
                    raise APIError(f"Request failed after {self.max_retries + 1} attempts: {str(e)}")
                
                wait_time = self.retry_delay * (2 ** attempt)
                logger.warning(
                    "Unexpected error, retrying",
                    error=str(e),
                    wait_time=wait_time,
                    attempt=attempt + 1,
                )
                await asyncio.sleep(wait_time)
                last_exception = e
        
        # If we get here, all retries failed
        await self.metrics.record_request(time.time() - start_time, success=False)
        if last_exception:
            raise last_exception
        raise APIError(f"Request failed after {self.max_retries + 1} attempts")
    
    async def _handle_response(self, response: httpx.Response) -> Dict[str, Any]:
        """
        Handle HTTP response and extract data.
        
        Args:
            response: HTTP response object
            
        Returns:
            Response data as dictionary
            
        Raises:
            APIError: For HTTP errors
            RateLimitError: For rate limit errors
        """
        # Handle rate limiting
        if response.status_code == 429:
            retry_after = response.headers.get("Retry-After")
            retry_after_seconds = int(retry_after) if retry_after else None
            raise RateLimitError(retry_after=retry_after_seconds)
        
        # Get response content
        try:
            if response.headers.get("content-type", "").startswith("application/json"):
                response_data = response.json()
            else:
                text_data = response.text
                response_data = {"data": text_data}
        except Exception as e:
            raise APIError(
                f"Failed to parse response: {str(e)}", 
                status_code=response.status_code,
                retryable=False
            )
        
        # Handle HTTP errors
        if not response.is_success:
            error_message = self._extract_error_message(response_data)
            retryable = response.status_code >= 500  # Server errors are retryable
            raise APIError(
                message=error_message,
                status_code=response.status_code,
                response_data=response_data,
                retryable=retryable,
            )
        
        return response_data
    
    def _extract_error_message(self, response_data: Dict[str, Any]) -> str:
        """Extract error message from response data."""
        if isinstance(response_data, dict):
            # Common error message fields
            for field in ["error", "message", "detail", "error_description", "error_message"]:
                if field in response_data:
                    value = response_data[field]
                    if isinstance(value, str):
                        return value
                    elif isinstance(value, dict) and "message" in value:
                        return value["message"]
        
        return f"API request failed with response: {response_data}"
    
    async def get(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Make GET request."""
        return await self._make_request("GET", endpoint, params=params, headers=headers)
    
    async def post(
        self,
        endpoint: str,
        json_data: Optional[Dict[str, Any]] = None,
        data: Optional[Union[str, bytes]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Make POST request."""
        return await self._make_request(
            "POST", endpoint, params=params, json_data=json_data, data=data, headers=headers
        )


class RateLimitedAPIClient(BaseAPIClient):
    """API client with token bucket rate limiting and circuit breaker."""
    
    def __init__(
        self,
        base_url: str,
        rate_limit_per_second: float = 1.0,
        burst_capacity: int = 5,
        daily_limit: Optional[int] = None,
        circuit_breaker_threshold: int = 5,
        circuit_breaker_timeout: int = 30,
        **kwargs
    ):
        super().__init__(base_url, **kwargs)
        
        # Rate limiting
        self.rate_limiter = TokenBucket(
            capacity=burst_capacity,
            refill_rate=rate_limit_per_second,
        )
        self.daily_limit = daily_limit
        self.daily_requests = 0
        self.daily_reset_time = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        
        # Circuit breaker
        self.circuit_breaker = CircuitBreaker(
            failure_threshold=circuit_breaker_threshold,
            recovery_timeout=circuit_breaker_timeout,
            expected_exception=APIError,
        )
    
    async def _check_daily_limit(self):
        """Check and reset daily rate limit."""
        now = datetime.now()
        if now.date() > self.daily_reset_time.date():
            self.daily_requests = 0
            self.daily_reset_time = now.replace(hour=0, minute=0, second=0, microsecond=0)
        
        if self.daily_limit and self.daily_requests >= self.daily_limit:
            # Calculate seconds until midnight
            tomorrow = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
            seconds_until_reset = int((tomorrow - now).total_seconds())
            raise RateLimitError(retry_after=seconds_until_reset, daily_limit_reached=True)
    
    async def _make_request(self, method: str, endpoint: str, **kwargs) -> Dict[str, Any]:
        """Make request with rate limiting and circuit breaker."""
        # Check daily limit first
        await self._check_daily_limit()
        
        # Wait for rate limiter
        if not await self.rate_limiter.consume():
            wait_time = await self.rate_limiter.wait_for_tokens()
            logger.debug(f"Rate limiting: waiting {wait_time:.2f} seconds")
            await asyncio.sleep(wait_time)
            await self.rate_limiter.consume()  # Should succeed now
        
        # Use circuit breaker
        try:
            result = await self.circuit_breaker.call(
                super()._make_request, method, endpoint, **kwargs
            )
            # Increment daily counter on success
            self.daily_requests += 1
            return result
        except CircuitBreakerError as e:
            await self.metrics.record_circuit_breaker_trip()
            raise


class CachedAPIClient(RateLimitedAPIClient):
    """API client with Redis caching support."""
    
    def __init__(
        self,
        base_url: str,
        cache_ttl_seconds: int = 3600,
        cache_key_prefix: Optional[str] = None,
        **kwargs
    ):
        super().__init__(base_url, **kwargs)
        self.cache_ttl = cache_ttl_seconds
        self.cache_key_prefix = cache_key_prefix or self.__class__.__name__.lower()
        self._redis: Optional[Redis] = None
    
    async def _get_redis(self) -> Redis:
        """Get Redis connection."""
        if self._redis is None:
            self._redis = Redis.from_url(str(self.settings.REDIS_URL))
        return self._redis
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Clean up Redis connection."""
        if self._redis:
            await self._redis.aclose()
        await super().__aexit__(exc_type, exc_val, exc_tb)
    
    def _generate_cache_key(self, method: str, endpoint: str, params: Optional[Dict] = None) -> str:
        """Generate cache key for request."""
        # Create deterministic key from request parameters
        key_data = {
            "method": method,
            "endpoint": endpoint,
            "params": params or {},
        }
        key_string = json.dumps(key_data, sort_keys=True)
        key_hash = hashlib.sha256(key_string.encode()).hexdigest()[:16]
        return f"{self.cache_key_prefix}:{key_hash}"
    
    async def _get_cached_response(self, cache_key: str) -> Optional[Dict[str, Any]]:
        """Get cached response if available."""
        try:
            redis = await self._get_redis()
            cached_data = await redis.get(cache_key)
            if cached_data:
                await self.metrics.record_cache_hit()
                return json.loads(cached_data)
        except Exception as e:
            logger.warning(f"Cache read error: {e}")
        
        await self.metrics.record_cache_miss()
        return None
    
    async def _cache_response(self, cache_key: str, response_data: Dict[str, Any]):
        """Cache response data."""
        try:
            redis = await self._get_redis()
            cached_data = json.dumps(response_data, default=str)
            await redis.setex(cache_key, self.cache_ttl, cached_data)
        except Exception as e:
            logger.warning(f"Cache write error: {e}")
    
    async def get(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        use_cache: bool = True,
    ) -> Dict[str, Any]:
        """Make GET request with caching support."""
        if not use_cache:
            return await super().get(endpoint, params, headers)
        
        # Check cache first
        cache_key = self._generate_cache_key("GET", endpoint, params)
        cached_response = await self._get_cached_response(cache_key)
        if cached_response:
            logger.debug(f"Cache hit for {endpoint}")
            return cached_response
        
        # Make request and cache result
        response_data = await super().get(endpoint, params, headers)
        await self._cache_response(cache_key, response_data)
        
        return response_data


class RequestConfig(BaseModel):
    """Configuration for API requests."""
    
    timeout: int = Field(default=30, ge=1, le=300)
    max_retries: int = Field(default=3, ge=0, le=10)
    retry_delay: float = Field(default=1.0, ge=0.1, le=60.0)
    use_cache: bool = Field(default=True)
    cache_ttl: int = Field(default=3600, ge=60, le=86400)