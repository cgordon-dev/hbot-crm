"""
Base HTTP Client

Abstract base class for external API clients with common functionality
including rate limiting, retry logic, and error handling.
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from typing import Any, Dict, Optional, Union
from urllib.parse import urljoin

import aiohttp
import structlog
from aiohttp import ClientTimeout
from pydantic import BaseModel

from app.core.config import get_settings


logger = structlog.get_logger(__name__)


class APIError(Exception):
    """Base exception for API client errors."""
    
    def __init__(self, message: str, status_code: Optional[int] = None, response_data: Optional[Dict] = None):
        super().__init__(message)
        self.status_code = status_code
        self.response_data = response_data


class RateLimitError(APIError):
    """Exception raised when API rate limit is exceeded."""
    
    def __init__(self, retry_after: Optional[int] = None):
        super().__init__("API rate limit exceeded")
        self.retry_after = retry_after


class BaseAPIClient(ABC):
    """
    Abstract base class for external API clients.
    
    Provides common functionality for HTTP requests, error handling,
    rate limiting, and response validation.
    """
    
    def __init__(
        self,
        base_url: str,
        api_key: Optional[str] = None,
        timeout: int = 30,
        max_retries: int = 3,
        retry_delay: float = 1.0,
    ):
        self.base_url = base_url.rstrip('/')
        self.api_key = api_key
        self.timeout = ClientTimeout(total=timeout)
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self._session: Optional[aiohttp.ClientSession] = None
        self._rate_limiter = asyncio.Semaphore(10)  # Default 10 concurrent requests
    
    async def __aenter__(self):
        """Async context manager entry."""
        await self._get_session()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.close()
    
    async def _get_session(self) -> aiohttp.ClientSession:
        """Get or create HTTP session."""
        if self._session is None or self._session.closed:
            headers = self._get_default_headers()
            self._session = aiohttp.ClientSession(
                timeout=self.timeout,
                headers=headers,
                connector=aiohttp.TCPConnector(limit=100, limit_per_host=30),
            )
        return self._session
    
    async def close(self) -> None:
        """Close HTTP session."""
        if self._session and not self._session.closed:
            await self._session.close()
    
    @abstractmethod
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default headers for requests."""
        pass
    
    def _get_auth_headers(self) -> Dict[str, str]:
        """Get authentication headers."""
        if self.api_key:
            return {"Authorization": f"Bearer {self.api_key}"}
        return {}
    
    def _build_url(self, endpoint: str) -> str:
        """Build full URL from endpoint."""
        return urljoin(f"{self.base_url}/", endpoint.lstrip('/'))
    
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
        request_headers = {**(headers or {})}
        
        # Add authentication headers
        request_headers.update(self._get_auth_headers())
        
        session = await self._get_session()
        
        for attempt in range(self.max_retries + 1):
            async with self._rate_limiter:
                try:
                    with logger.bind(
                        method=method,
                        url=url,
                        attempt=attempt + 1,
                        max_attempts=self.max_retries + 1,
                    ):
                        logger.debug("Making API request")
                        
                        async with session.request(
                            method=method,
                            url=url,
                            params=params,
                            json=json_data,
                            data=data,
                            headers=request_headers,
                        ) as response:
                            response_data = await self._handle_response(response)
                            
                            logger.debug(
                                "API request successful",
                                status_code=response.status,
                            )
                            
                            return response_data
                
                except RateLimitError as e:
                    if attempt == self.max_retries:
                        raise
                    
                    # Wait for rate limit reset
                    wait_time = e.retry_after or (self.retry_delay * (2 ** attempt))
                    logger.warning(
                        "Rate limit exceeded, retrying",
                        wait_time=wait_time,
                        attempt=attempt + 1,
                    )
                    await asyncio.sleep(wait_time)
                
                except APIError as e:
                    if attempt == self.max_retries or e.status_code in (400, 401, 403, 404):
                        # Don't retry client errors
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
                
                except Exception as e:
                    if attempt == self.max_retries:
                        raise APIError(f"Request failed after {self.max_retries + 1} attempts: {str(e)}")
                    
                    wait_time = self.retry_delay * (2 ** attempt)
                    logger.warning(
                        "Unexpected error, retrying",
                        error=str(e),
                        wait_time=wait_time,
                        attempt=attempt + 1,
                    )
                    await asyncio.sleep(wait_time)
        
        raise APIError(f"Request failed after {self.max_retries + 1} attempts")
    
    async def _handle_response(self, response: aiohttp.ClientResponse) -> Dict[str, Any]:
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
        if response.status == 429:
            retry_after = response.headers.get("Retry-After")
            retry_after_seconds = int(retry_after) if retry_after else None
            raise RateLimitError(retry_after=retry_after_seconds)
        
        # Get response content
        try:
            if response.content_type == "application/json":
                response_data = await response.json()
            else:
                text_data = await response.text()
                response_data = {"data": text_data}
        except Exception as e:
            raise APIError(f"Failed to parse response: {str(e)}", status_code=response.status)
        
        # Handle HTTP errors
        if not response.ok:
            error_message = self._extract_error_message(response_data)
            raise APIError(
                message=error_message,
                status_code=response.status,
                response_data=response_data,
            )
        
        return response_data
    
    def _extract_error_message(self, response_data: Dict[str, Any]) -> str:
        """Extract error message from response data."""
        if isinstance(response_data, dict):
            # Common error message fields
            for field in ["error", "message", "detail", "error_description"]:
                if field in response_data:
                    return str(response_data[field])
        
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
    
    async def put(
        self,
        endpoint: str,
        json_data: Optional[Dict[str, Any]] = None,
        data: Optional[Union[str, bytes]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Make PUT request."""
        return await self._make_request(
            "PUT", endpoint, params=params, json_data=json_data, data=data, headers=headers
        )
    
    async def delete(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Make DELETE request."""
        return await self._make_request("DELETE", endpoint, params=params, headers=headers)


class PaginatedClient(BaseAPIClient):
    """Base client for APIs with pagination support."""
    
    async def get_all_pages(
        self,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        max_pages: Optional[int] = None,
        page_size: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Fetch all pages of paginated results.
        
        Args:
            endpoint: API endpoint
            params: Query parameters
            max_pages: Maximum number of pages to fetch
            page_size: Items per page
            
        Returns:
            List of all items from all pages
        """
        all_items = []
        page = 1
        
        request_params = params.copy() if params else {}
        if page_size:
            request_params["limit"] = page_size
        
        while True:
            request_params["page"] = page
            
            response = await self.get(endpoint, params=request_params)
            items = self._extract_items_from_response(response)
            
            if not items:
                break
            
            all_items.extend(items)
            
            # Check if we've reached max pages or no more data
            if max_pages and page >= max_pages:
                break
            
            if not self._has_more_pages(response):
                break
            
            page += 1
        
        return all_items
    
    @abstractmethod
    def _extract_items_from_response(self, response: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Extract items list from paginated response."""
        pass
    
    @abstractmethod
    def _has_more_pages(self, response: Dict[str, Any]) -> bool:
        """Check if there are more pages available."""
        pass