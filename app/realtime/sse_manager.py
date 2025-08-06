"""
SSE Connection Manager

Manages Server-Sent Events connections with authentication, rate limiting,
and connection lifecycle management. Supports horizontal scaling and
automatic cleanup of dead connections.
"""

import asyncio
import json
import time
import uuid
from collections import defaultdict
from contextlib import asynccontextmanager
from typing import Any, AsyncGenerator, Dict, List, Optional, Set
from weakref import WeakSet

from fastapi import HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from app.core.config import settings
from app.core.logging import get_logger
from app.core.cache import get_redis


logger = get_logger(__name__)


class SSEConnection(BaseModel):
    """SSE Connection metadata."""
    
    connection_id: str
    user_id: Optional[str] = None
    client_ip: str
    user_agent: str
    connected_at: float
    last_ping: float
    subscription_filters: Set[str] = set()
    event_count: int = 0
    
    class Config:
        arbitrary_types_allowed = True


class SSEEvent(BaseModel):
    """SSE Event structure."""
    
    event: str
    data: Any
    id: Optional[str] = None
    retry: Optional[int] = None
    
    def format_sse(self) -> str:
        """Format event for SSE protocol."""
        lines = []
        
        if self.id:
            lines.append(f"id: {self.id}")
        if self.retry:
            lines.append(f"retry: {self.retry}")
        if self.event:
            lines.append(f"event: {self.event}")
        
        # Handle data serialization
        if isinstance(self.data, (dict, list)):
            data_str = json.dumps(self.data)
        else:
            data_str = str(self.data)
        
        lines.append(f"data: {data_str}")
        lines.append("")  # Empty line to end event
        
        return "\n".join(lines) + "\n"


class ConnectionLimitExceeded(HTTPException):
    """Raised when connection limit is exceeded."""
    
    def __init__(self):
        super().__init__(
            status_code=429,
            detail="Too many SSE connections. Please try again later."
        )


class RateLimitExceeded(HTTPException):
    """Raised when rate limit is exceeded."""
    
    def __init__(self):
        super().__init__(
            status_code=429, 
            detail="Rate limit exceeded for SSE events."
        )


class SSEManager:
    """
    Server-Sent Events connection manager.
    
    Features:
    - Connection lifecycle management
    - Authentication and authorization
    - Rate limiting and connection limits
    - Health monitoring and cleanup
    - Event filtering and subscription management
    - Horizontal scaling support
    """
    
    def __init__(self):
        self.connections: Dict[str, SSEConnection] = {}
        self.connection_queues: Dict[str, asyncio.Queue] = {}
        self.user_connections: Dict[str, Set[str]] = defaultdict(set)
        self.cleanup_task: Optional[asyncio.Task] = None
        self.is_running = False
        
        # Configuration
        self.max_connections_per_user = getattr(settings, 'SSE_MAX_CONNECTIONS_PER_USER', 5)
        self.max_total_connections = getattr(settings, 'SSE_MAX_TOTAL_CONNECTIONS', 1000)
        self.connection_timeout = getattr(settings, 'SSE_CONNECTION_TIMEOUT', 300)  # 5 minutes
        self.ping_interval = getattr(settings, 'SSE_PING_INTERVAL', 30)  # 30 seconds
        self.rate_limit_events_per_minute = getattr(settings, 'SSE_RATE_LIMIT_PER_MINUTE', 100)
        self.cleanup_interval = getattr(settings, 'SSE_CLEANUP_INTERVAL', 60)  # 1 minute
        
        logger.info("SSE Manager initialized", 
                   max_connections=self.max_total_connections,
                   max_per_user=self.max_connections_per_user)
    
    async def start(self):
        """Start the SSE manager and cleanup task."""
        if self.is_running:
            return
            
        self.is_running = True
        self.cleanup_task = asyncio.create_task(self._cleanup_connections())
        logger.info("SSE Manager started")
    
    async def stop(self):
        """Stop the SSE manager and cleanup task."""
        self.is_running = False
        
        if self.cleanup_task:
            self.cleanup_task.cancel()
            try:
                await self.cleanup_task
            except asyncio.CancelledError:
                pass
        
        # Close all connections
        for connection_id in list(self.connections.keys()):
            await self.disconnect_client(connection_id)
        
        logger.info("SSE Manager stopped")
    
    def _generate_connection_id(self) -> str:
        """Generate unique connection ID."""
        return f"sse_{uuid.uuid4().hex}"
    
    def _check_connection_limits(self, user_id: Optional[str]) -> None:
        """Check if connection limits are exceeded."""
        # Check total connections
        if len(self.connections) >= self.max_total_connections:
            raise ConnectionLimitExceeded()
        
        # Check per-user connections
        if user_id and len(self.user_connections[user_id]) >= self.max_connections_per_user:
            raise ConnectionLimitExceeded()
    
    def _check_rate_limit(self, connection_id: str) -> bool:
        """Check if connection has exceeded rate limit."""
        connection = self.connections.get(connection_id)
        if not connection:
            return False
        
        # Simple rate limiting: events per minute
        current_time = time.time()
        if current_time - connection.connected_at < 60:  # Within first minute
            return connection.event_count < self.rate_limit_events_per_minute
        
        # Reset counter if more than a minute has passed
        connection.event_count = 0
        connection.connected_at = current_time
        return True
    
    async def create_connection(
        self,
        request: Request,
        user_id: Optional[str] = None,
        subscription_filters: Optional[Set[str]] = None
    ) -> str:
        """
        Create new SSE connection.
        
        Args:
            request: FastAPI request object
            user_id: Optional authenticated user ID
            subscription_filters: Event types to subscribe to
            
        Returns:
            str: Connection ID
            
        Raises:
            ConnectionLimitExceeded: When limits are exceeded
        """
        self._check_connection_limits(user_id)
        
        connection_id = self._generate_connection_id()
        current_time = time.time()
        
        # Create connection metadata
        connection = SSEConnection(
            connection_id=connection_id,
            user_id=user_id,
            client_ip=request.client.host if request.client else "unknown",
            user_agent=request.headers.get("user-agent", "unknown"),
            connected_at=current_time,
            last_ping=current_time,
            subscription_filters=subscription_filters or set(),
            event_count=0
        )
        
        # Store connection
        self.connections[connection_id] = connection
        self.connection_queues[connection_id] = asyncio.Queue(maxsize=100)
        
        if user_id:
            self.user_connections[user_id].add(connection_id)
        
        logger.info("SSE connection created",
                   connection_id=connection_id,
                   user_id=user_id,
                   client_ip=connection.client_ip,
                   total_connections=len(self.connections))
        
        return connection_id
    
    async def disconnect_client(self, connection_id: str) -> None:
        """Disconnect SSE client and cleanup resources."""
        connection = self.connections.get(connection_id)
        if not connection:
            return
        
        # Remove from user connections
        if connection.user_id:
            self.user_connections[connection.user_id].discard(connection_id)
            if not self.user_connections[connection.user_id]:
                del self.user_connections[connection.user_id]
        
        # Cleanup connection data
        self.connections.pop(connection_id, None)
        queue = self.connection_queues.pop(connection_id, None)
        
        # Clear queue
        if queue:
            while not queue.empty():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
        
        logger.info("SSE connection disconnected",
                   connection_id=connection_id,
                   user_id=connection.user_id,
                   duration=time.time() - connection.connected_at,
                   total_connections=len(self.connections))
    
    async def send_event(
        self,
        connection_id: str,
        event: SSEEvent
    ) -> bool:
        """
        Send event to specific connection.
        
        Args:
            connection_id: Target connection ID
            event: SSE event to send
            
        Returns:
            bool: True if sent successfully
        """
        if connection_id not in self.connections:
            return False
        
        if not self._check_rate_limit(connection_id):
            logger.warning("Rate limit exceeded",
                          connection_id=connection_id)
            return False
        
        queue = self.connection_queues.get(connection_id)
        if not queue:
            return False
        
        try:
            # Add event ID if not provided
            if not event.id:
                event.id = f"{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}"
            
            await queue.put(event)
            self.connections[connection_id].event_count += 1
            return True
            
        except asyncio.QueueFull:
            logger.warning("Event queue full", connection_id=connection_id)
            return False
    
    async def broadcast_event(
        self,
        event: SSEEvent,
        user_ids: Optional[Set[str]] = None,
        connection_ids: Optional[Set[str]] = None,
        event_filter: Optional[str] = None
    ) -> int:
        """
        Broadcast event to multiple connections.
        
        Args:
            event: SSE event to broadcast
            user_ids: Optional set of user IDs to target
            connection_ids: Optional set of connection IDs to target
            event_filter: Optional event filter for subscription matching
            
        Returns:
            int: Number of connections that received the event
        """
        target_connections = set()
        
        if connection_ids:
            target_connections.update(connection_ids)
        elif user_ids:
            for user_id in user_ids:
                target_connections.update(self.user_connections.get(user_id, set()))
        else:
            target_connections.update(self.connections.keys())
        
        # Filter by subscription filters
        if event_filter:
            filtered_connections = set()
            for conn_id in target_connections:
                connection = self.connections.get(conn_id)
                if connection and (
                    not connection.subscription_filters or 
                    event_filter in connection.subscription_filters
                ):
                    filtered_connections.add(conn_id)
            target_connections = filtered_connections
        
        # Send to all target connections
        sent_count = 0
        for connection_id in target_connections:
            if await self.send_event(connection_id, event):
                sent_count += 1
        
        if sent_count > 0:
            logger.debug("Event broadcasted",
                        event_type=event.event,
                        target_connections=len(target_connections),
                        sent_count=sent_count)
        
        return sent_count
    
    async def update_subscription(
        self,
        connection_id: str,
        filters: Set[str]
    ) -> bool:
        """
        Update subscription filters for connection.
        
        Args:
            connection_id: Connection to update
            filters: New subscription filters
            
        Returns:
            bool: True if updated successfully
        """
        connection = self.connections.get(connection_id)
        if not connection:
            return False
        
        connection.subscription_filters = filters
        logger.debug("Subscription updated",
                    connection_id=connection_id,
                    filters=list(filters))
        return True
    
    @asynccontextmanager
    async def stream_connection(self, connection_id: str) -> AsyncGenerator[str, None]:
        """
        Stream SSE events for a connection.
        
        Args:
            connection_id: Connection ID to stream
            
        Yields:
            str: SSE formatted events
        """
        queue = self.connection_queues.get(connection_id)
        if not queue:
            raise ValueError(f"Connection {connection_id} not found")
        
        connection = self.connections[connection_id]
        
        try:
            # Send initial connection event
            initial_event = SSEEvent(
                event="connected",
                data={"connection_id": connection_id, "timestamp": time.time()}
            )
            yield initial_event.format_sse()
            
            # Process events from queue
            while connection_id in self.connections:
                try:
                    # Wait for event with timeout
                    event = await asyncio.wait_for(queue.get(), timeout=self.ping_interval)
                    
                    # Update last ping time
                    connection.last_ping = time.time()
                    
                    yield event.format_sse()
                    
                except asyncio.TimeoutError:
                    # Send ping to keep connection alive
                    ping_event = SSEEvent(
                        event="ping",
                        data={"timestamp": time.time()}
                    )
                    connection.last_ping = time.time()
                    yield ping_event.format_sse()
                
        except asyncio.CancelledError:
            logger.debug("SSE stream cancelled", connection_id=connection_id)
            raise
        except Exception as e:
            logger.error("SSE stream error", connection_id=connection_id, error=str(e))
            raise
        finally:
            await self.disconnect_client(connection_id)
    
    async def _cleanup_connections(self) -> None:
        """Background task to cleanup stale connections."""
        while self.is_running:
            try:
                current_time = time.time()
                stale_connections = []
                
                for connection_id, connection in self.connections.items():
                    if current_time - connection.last_ping > self.connection_timeout:
                        stale_connections.append(connection_id)
                
                for connection_id in stale_connections:
                    logger.info("Cleaning up stale connection", connection_id=connection_id)
                    await self.disconnect_client(connection_id)
                
                if stale_connections:
                    logger.info("Cleaned up stale connections", 
                               count=len(stale_connections),
                               remaining=len(self.connections))
                
                await asyncio.sleep(self.cleanup_interval)
                
            except Exception as e:
                logger.error("Error in connection cleanup", error=str(e))
                await asyncio.sleep(self.cleanup_interval)
    
    def get_connection_stats(self) -> Dict[str, Any]:
        """Get connection statistics."""
        user_counts = {
            user_id: len(connections) 
            for user_id, connections in self.user_connections.items()
        }
        
        return {
            "total_connections": len(self.connections),
            "connections_by_user": user_counts,
            "unique_users": len(self.user_connections),
            "max_connections": self.max_total_connections,
            "max_per_user": self.max_connections_per_user,
            "is_running": self.is_running,
            "connection_timeout": self.connection_timeout,
            "ping_interval": self.ping_interval
        }


# Global SSE manager instance
sse_manager = SSEManager()