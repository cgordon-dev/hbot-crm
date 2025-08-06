"""
SuiteCRM REST API Client

Comprehensive REST API client for SuiteCRM with OAuth 2.0 authentication,
CRUD operations, bulk processing, rate limiting, and error handling.
"""

import asyncio
import json
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urlencode

import aiohttp
import structlog
from aiohttp import ClientTimeout

from app.external.base_client import BaseAPIClient, APIError, RateLimitError
from .config import SuiteCRMConfig

logger = structlog.get_logger(__name__)


class SuiteCRMAuthError(APIError):
    """Authentication-related errors."""
    pass


class SuiteCRMValidationError(APIError):
    """Data validation errors."""
    pass


class SuiteCRMTokenManager:
    """
    Manages OAuth 2.0 tokens for SuiteCRM authentication.
    Handles token refresh and persistence.
    """
    
    def __init__(self):
        self.access_token: Optional[str] = None
        self.refresh_token: Optional[str] = None
        self.token_expires_at: Optional[datetime] = None
        self.token_type: str = "Bearer"
    
    def is_token_valid(self) -> bool:
        """Check if current token is valid and not expired."""
        if not self.access_token:
            return False
        
        if not self.token_expires_at:
            return False
        
        # Consider token expired 5 minutes before actual expiry
        buffer_time = timedelta(minutes=5)
        return datetime.utcnow() < (self.token_expires_at - buffer_time)
    
    def set_token_data(self, token_data: Dict[str, Any]) -> None:
        """Set token data from OAuth response."""
        self.access_token = token_data.get("access_token")
        self.refresh_token = token_data.get("refresh_token")
        self.token_type = token_data.get("token_type", "Bearer")
        
        # Calculate expiry time
        expires_in = token_data.get("expires_in", 3600)  # Default 1 hour
        self.token_expires_at = datetime.utcnow() + timedelta(seconds=expires_in)
    
    def get_auth_header(self) -> Dict[str, str]:
        """Get authorization header for API requests."""
        if not self.access_token:
            raise SuiteCRMAuthError("No access token available")
        
        return {"Authorization": f"{self.token_type} {self.access_token}"}
    
    def clear_tokens(self) -> None:
        """Clear all token data."""
        self.access_token = None
        self.refresh_token = None
        self.token_expires_at = None


class SuiteCRMClient(BaseAPIClient):
    """
    SuiteCRM REST API client with comprehensive functionality.
    
    Features:
    - OAuth 2.0 authentication with automatic token refresh
    - CRUD operations for all SuiteCRM modules
    - Bulk operations for efficient data transfer
    - Rate limiting and connection pooling
    - Comprehensive error handling and retry logic
    - Response caching and optimization
    """
    
    def __init__(self, config: SuiteCRMConfig):
        self.config = config
        self.auth_config = config.auth_config
        self.rate_limit_config = config.rate_limit_config
        
        super().__init__(
            base_url=self.auth_config.base_url,
            timeout=30,
            max_retries=3,
            retry_delay=1.0
        )
        
        self.token_manager = SuiteCRMTokenManager()
        self._rate_limiter = asyncio.Semaphore(self.rate_limit_config.concurrent_requests)
        
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default headers for SuiteCRM API requests."""
        return {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "ClinicLead-CRM/1.0"
        }
    
    def _get_auth_headers(self) -> Dict[str, str]:
        """Get authentication headers."""
        if self.token_manager.is_token_valid():
            return self.token_manager.get_auth_header()
        return {}
    
    def _build_url(self, endpoint: str) -> str:
        """Build full API URL from endpoint."""
        return self.config.get_api_endpoint(endpoint)
    
    async def authenticate(self) -> bool:
        """
        Authenticate with SuiteCRM using OAuth 2.0.
        
        Returns:
            True if authentication successful
            
        Raises:
            SuiteCRMAuthError: If authentication fails
        """
        if self.token_manager.is_token_valid():
            return True
        
        try:
            # Try refresh token first if available
            if self.token_manager.refresh_token:
                if await self._refresh_token():
                    return True
            
            # Fall back to password grant
            return await self._authenticate_password()
            
        except Exception as e:
            logger.error("SuiteCRM authentication failed", error=str(e))
            self.token_manager.clear_tokens()
            raise SuiteCRMAuthError(f"Authentication failed: {str(e)}")
    
    async def _authenticate_password(self) -> bool:
        """Authenticate using password grant type."""
        if not all([self.auth_config.username, self.auth_config.password]):
            raise SuiteCRMAuthError("Username and password required for authentication")
        
        token_data = {
            "grant_type": "password",
            "client_id": self.auth_config.client_id,
            "client_secret": self.auth_config.client_secret,
            "username": self.auth_config.username,
            "password": self.auth_config.password,
            "scope": ""
        }
        
        url = self.config.get_oauth_endpoint("")
        
        try:
            session = await self._get_session()
            async with session.post(url, data=token_data) as response:
                if response.status == 200:
                    token_response = await response.json()
                    self.token_manager.set_token_data(token_response)
                    logger.info("SuiteCRM authentication successful")
                    return True
                else:
                    error_data = await response.text()
                    raise SuiteCRMAuthError(f"Authentication failed: {error_data}")
                    
        except aiohttp.ClientError as e:
            raise SuiteCRMAuthError(f"Authentication request failed: {str(e)}")
    
    async def _refresh_token(self) -> bool:
        """Refresh access token using refresh token."""
        if not self.token_manager.refresh_token:
            return False
        
        token_data = {
            "grant_type": "refresh_token",
            "client_id": self.auth_config.client_id,
            "client_secret": self.auth_config.client_secret,
            "refresh_token": self.token_manager.refresh_token
        }
        
        url = self.config.get_oauth_endpoint("")
        
        try:
            session = await self._get_session()
            async with session.post(url, data=token_data) as response:
                if response.status == 200:
                    token_response = await response.json()
                    self.token_manager.set_token_data(token_response)
                    logger.debug("SuiteCRM token refreshed successfully")
                    return True
                else:
                    logger.warning("Token refresh failed", status=response.status)
                    return False
                    
        except aiohttp.ClientError:
            logger.warning("Token refresh request failed")
            return False
    
    async def _ensure_authenticated(self) -> None:
        """Ensure client is authenticated before making requests."""
        if not await self.authenticate():
            raise SuiteCRMAuthError("Failed to authenticate with SuiteCRM")
    
    async def _make_request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        data: Optional[Union[str, bytes]] = None,
        headers: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Make authenticated API request with automatic token refresh."""
        await self._ensure_authenticated()
        
        # Add authentication headers
        request_headers = headers or {}
        request_headers.update(self._get_auth_headers())
        
        try:
            return await super()._make_request(
                method, endpoint, params, json_data, data, request_headers
            )
        except APIError as e:
            # Handle token expiry
            if e.status_code == 401:
                logger.info("Token expired, refreshing and retrying")
                self.token_manager.clear_tokens()
                await self._ensure_authenticated()
                
                # Retry with new token
                request_headers.update(self._get_auth_headers())
                return await super()._make_request(
                    method, endpoint, params, json_data, data, request_headers
                )
            raise
    
    # Module Operations
    
    async def get_modules(self) -> Dict[str, Any]:
        """Get list of available SuiteCRM modules."""
        return await self.get("modules")
    
    async def get_module_fields(self, module: str) -> Dict[str, Any]:
        """Get field definitions for a module."""
        return await self.get(f"modules/{module}/meta/fields")
    
    async def get_module_relationships(self, module: str) -> Dict[str, Any]:
        """Get relationship definitions for a module."""
        return await self.get(f"modules/{module}/meta/relationships")
    
    # Record Operations
    
    async def get_records(
        self,
        module: str,
        filters: Optional[Dict[str, Any]] = None,
        fields: Optional[List[str]] = None,
        sort: Optional[str] = None,
        page: int = 1,
        page_size: int = 20
    ) -> Dict[str, Any]:
        """
        Get records from a module with filtering and pagination.
        
        Args:
            module: SuiteCRM module name
            filters: Filter conditions
            fields: Fields to return
            sort: Sort field and direction
            page: Page number
            page_size: Records per page
            
        Returns:
            API response with records data
        """
        params = {
            "page[number]": page,
            "page[size]": min(page_size, 100)  # Limit page size
        }
        
        if fields:
            params["fields[{}]".format(module)] = ",".join(fields)
        
        if sort:
            params["sort"] = sort
        
        if filters:
            # Convert filters to JSON API format
            for key, value in filters.items():
                if key.startswith("filter["):
                    params[key] = value
                else:
                    params[f"filter[{key}]"] = value
        
        return await self.get(f"modules/{module}", params=params)
    
    async def get_record(
        self,
        module: str,
        record_id: str,
        fields: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Get a specific record by ID.
        
        Args:
            module: SuiteCRM module name
            record_id: Record ID
            fields: Fields to return
            
        Returns:
            Record data
        """
        params = {}
        if fields:
            params["fields[{}]".format(module)] = ",".join(fields)
        
        return await self.get(f"modules/{module}/{record_id}", params=params)
    
    async def create_record(
        self,
        module: str,
        data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Create a new record in a module.
        
        Args:
            module: SuiteCRM module name
            data: Record data
            
        Returns:
            Created record data
        """
        # Format data for JSON API
        json_data = {
            "data": {
                "type": module,
                "attributes": data
            }
        }
        
        return await self.post(f"modules/{module}", json_data=json_data)
    
    async def update_record(
        self,
        module: str,
        record_id: str,
        data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update an existing record.
        
        Args:
            module: SuiteCRM module name
            record_id: Record ID
            data: Updated data
            
        Returns:
            Updated record data
        """
        # Format data for JSON API
        json_data = {
            "data": {
                "type": module,
                "id": record_id,
                "attributes": data
            }
        }
        
        return await self.put(f"modules/{module}/{record_id}", json_data=json_data)
    
    async def delete_record(self, module: str, record_id: str) -> Dict[str, Any]:
        """
        Delete a record.
        
        Args:
            module: SuiteCRM module name
            record_id: Record ID
            
        Returns:
            Deletion confirmation
        """
        return await self.delete(f"modules/{module}/{record_id}")
    
    # Bulk Operations
    
    async def bulk_create_records(
        self,
        module: str,
        records: List[Dict[str, Any]],
        batch_size: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """
        Create multiple records in batches.
        
        Args:
            module: SuiteCRM module name
            records: List of record data
            batch_size: Records per batch
            
        Returns:
            List of creation results
        """
        batch_size = batch_size or self.config.sync_config.batch_size
        results = []
        
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            batch_results = []
            
            # Process batch sequentially to respect rate limits
            for record_data in batch:
                try:
                    result = await self.create_record(module, record_data)
                    batch_results.append({
                        "success": True,
                        "data": result,
                        "original": record_data
                    })
                except Exception as e:
                    logger.error(
                        "Bulk create record failed",
                        module=module,
                        error=str(e),
                        record=record_data
                    )
                    batch_results.append({
                        "success": False,
                        "error": str(e),
                        "original": record_data
                    })
            
            results.extend(batch_results)
            
            # Add delay between batches to respect rate limits
            if i + batch_size < len(records):
                await asyncio.sleep(1)
        
        return results
    
    async def bulk_update_records(
        self,
        module: str,
        updates: List[Dict[str, Any]],
        batch_size: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """
        Update multiple records in batches.
        
        Args:
            module: SuiteCRM module name
            updates: List of updates with 'id' and 'data' keys
            batch_size: Records per batch
            
        Returns:
            List of update results
        """
        batch_size = batch_size or self.config.sync_config.batch_size
        results = []
        
        for i in range(0, len(updates), batch_size):
            batch = updates[i:i + batch_size]
            batch_results = []
            
            for update in batch:
                try:
                    record_id = update["id"]
                    record_data = update["data"]
                    
                    result = await self.update_record(module, record_id, record_data)
                    batch_results.append({
                        "success": True,
                        "data": result,
                        "original": update
                    })
                except Exception as e:
                    logger.error(
                        "Bulk update record failed",
                        module=module,
                        error=str(e),
                        update=update
                    )
                    batch_results.append({
                        "success": False,
                        "error": str(e),
                        "original": update
                    })
            
            results.extend(batch_results)
            
            # Add delay between batches
            if i + batch_size < len(updates):
                await asyncio.sleep(1)
        
        return results
    
    # Search and Query Operations
    
    async def search_records(
        self,
        module: str,
        query: str,
        fields: Optional[List[str]] = None,
        max_results: int = 50
    ) -> Dict[str, Any]:
        """
        Search records using text query.
        
        Args:
            module: SuiteCRM module name
            query: Search query
            fields: Fields to search in
            max_results: Maximum results to return
            
        Returns:
            Search results
        """
        params = {
            "q": query,
            "page[size]": min(max_results, 100)
        }
        
        if fields:
            params["fields[{}]".format(module)] = ",".join(fields)
        
        return await self.get(f"modules/{module}/search", params=params)
    
    async def get_records_by_field(
        self,
        module: str,
        field: str,
        value: Any,
        fields: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Get records matching a specific field value.
        
        Args:
            module: SuiteCRM module name
            field: Field name to filter by
            value: Field value to match
            fields: Fields to return
            
        Returns:
            Matching records
        """
        filters = {field: value}
        return await self.get_records(module, filters=filters, fields=fields)
    
    # Relationship Operations
    
    async def get_related_records(
        self,
        module: str,
        record_id: str,
        relationship: str,
        fields: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Get records related to a specific record.
        
        Args:
            module: Parent module name
            record_id: Parent record ID
            relationship: Relationship name
            fields: Fields to return
            
        Returns:
            Related records
        """
        params = {}
        if fields:
            # Need to determine related module for field specification
            params["fields"] = ",".join(fields)
        
        return await self.get(
            f"modules/{module}/{record_id}/relationships/{relationship}"
        )
    
    async def create_relationship(
        self,
        module: str,
        record_id: str,
        relationship: str,
        related_id: str
    ) -> Dict[str, Any]:
        """
        Create a relationship between records.
        
        Args:
            module: Parent module name
            record_id: Parent record ID
            relationship: Relationship name
            related_id: Related record ID
            
        Returns:
            Relationship creation result
        """
        json_data = {
            "data": {
                "type": relationship,
                "id": related_id
            }
        }
        
        return await self.post(
            f"modules/{module}/{record_id}/relationships/{relationship}",
            json_data=json_data
        )
    
    async def delete_relationship(
        self,
        module: str,
        record_id: str,
        relationship: str,
        related_id: str
    ) -> Dict[str, Any]:
        """
        Delete a relationship between records.
        
        Args:
            module: Parent module name
            record_id: Parent record ID
            relationship: Relationship name
            related_id: Related record ID
            
        Returns:
            Relationship deletion result
        """
        return await self.delete(
            f"modules/{module}/{record_id}/relationships/{relationship}/{related_id}"
        )
    
    # Health and Status
    
    async def ping(self) -> bool:
        """
        Test API connectivity.
        
        Returns:
            True if API is accessible
        """
        try:
            await self.get("ping")
            return True
        except Exception:
            return False
    
    async def get_server_info(self) -> Dict[str, Any]:
        """Get SuiteCRM server information."""
        try:
            return await self.get("meta/version")
        except Exception as e:
            logger.error("Failed to get server info", error=str(e))
            return {"error": str(e)}
    
    def __repr__(self) -> str:
        """String representation of the client."""
        return f"<SuiteCRMClient(base_url='{self.auth_config.base_url}')>"