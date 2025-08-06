"""
Real-time API Endpoints

SSE streaming endpoints with authentication, rate limiting,
subscription management, and connection diagnostics.
"""

import asyncio
import time
from typing import Optional, Set, Dict, Any

from fastapi import APIRouter, Depends, HTTPException, Request, Query
from fastapi.responses import StreamingResponse
from fastapi.security import HTTPBearer
from pydantic import BaseModel

from app.core.config import settings
from app.core.logging import get_logger
from app.core.deps import get_current_user_optional
from app.realtime.sse_manager import sse_manager, SSEEvent
from app.realtime.event_broadcaster import event_broadcaster, EventFilter, EventCategory
from app.realtime.redis_pubsub import redis_event_backend

logger = get_logger(__name__)
router = APIRouter(prefix="/realtime", tags=["Real-time Events"])
security = HTTPBearer(auto_error=False)


class ConnectionRequest(BaseModel):
    """Request model for SSE connection."""
    subscription_filters: Optional[Set[str]] = None
    categories: Optional[Set[EventCategory]] = None
    event_types: Optional[Set[str]] = None
    user_id: Optional[str] = None


class EventPublishRequest(BaseModel):
    """Request model for publishing events."""
    event_type: str
    category: EventCategory
    data: Dict[str, Any]
    priority: str = "normal"
    user_id: Optional[str] = None
    tenant_id: Optional[str] = None
    ttl_seconds: Optional[int] = None


class SubscriptionUpdateRequest(BaseModel):
    """Request model for updating subscriptions."""
    filters: Set[str]


@router.get("/stream")
async def stream_events(
    request: Request,
    last_event_id: Optional[str] = Query(None, description="Last received event ID for replay"),
    filters: Optional[str] = Query(None, description="Comma-separated subscription filters"),
    user_id: Optional[str] = Query(None, description="User ID for targeted events"),
    replay_since: Optional[int] = Query(None, description="Replay events since timestamp"),
    current_user = Depends(get_current_user_optional)
) -> StreamingResponse:
    """
    Server-Sent Events stream endpoint.
    
    Provides real-time event streaming with:
    - Authentication and authorization
    - Event filtering and subscription management
    - Connection lifecycle management
    - Automatic cleanup and error handling
    - Event replay capabilities
    
    Args:
        request: FastAPI request object
        last_event_id: Optional last event ID for replay
        filters: Optional comma-separated subscription filters
        user_id: Optional user ID for targeted events
        replay_since: Optional timestamp for event replay
        current_user: Optional authenticated user
        
    Returns:
        StreamingResponse: SSE stream response
    """
    try:
        # Parse subscription filters
        subscription_filters = set()
        if filters:
            subscription_filters = set(f.strip() for f in filters.split(',') if f.strip())
        
        # Use authenticated user ID if available
        effective_user_id = None
        if current_user:
            effective_user_id = str(current_user.id) if hasattr(current_user, 'id') else str(current_user)
        elif user_id:
            # Allow user_id parameter for testing/debugging in development
            if settings.DEBUG:
                effective_user_id = user_id
            else:
                raise HTTPException(status_code=401, detail="Authentication required")
        
        logger.info("SSE connection request",
                   client_ip=request.client.host if request.client else "unknown",
                   user_id=effective_user_id,
                   filters=list(subscription_filters),
                   last_event_id=last_event_id)
        
        # Create SSE connection
        connection_id = await sse_manager.create_connection(
            request=request,
            user_id=effective_user_id,
            subscription_filters=subscription_filters
        )
        
        # Replay events if requested
        if replay_since or last_event_id:
            await _replay_events(connection_id, replay_since, last_event_id, subscription_filters)
        
        # Create streaming response
        return StreamingResponse(
            _event_stream_generator(connection_id),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Headers": "Cache-Control",
                "Access-Control-Allow-Credentials": "true",
            }
        )
        
    except Exception as e:
        logger.error("Error creating SSE connection", error=str(e), exc_info=True)
        raise HTTPException(status_code=500, detail="Failed to establish SSE connection")


async def _event_stream_generator(connection_id: str):
    """
    Generate SSE event stream.
    
    Args:
        connection_id: SSE connection ID
        
    Yields:
        str: SSE formatted events
    """
    try:
        async with sse_manager.stream_connection(connection_id) as stream:
            async for event_data in stream:
                yield event_data
                
    except asyncio.CancelledError:
        logger.info("SSE stream cancelled", connection_id=connection_id)
        raise
    except Exception as e:
        logger.error("Error in SSE stream", connection_id=connection_id, error=str(e))
        # Send error event to client
        error_event = SSEEvent(
            event="error",
            data={"message": "Stream error occurred", "connection_id": connection_id}
        )
        yield error_event.format_sse()


async def _replay_events(
    connection_id: str,
    replay_since: Optional[int],
    last_event_id: Optional[str],
    subscription_filters: Set[str]
):
    """
    Replay historical events to connection.
    
    Args:
        connection_id: SSE connection ID
        replay_since: Optional timestamp to replay from
        last_event_id: Optional last event ID
        subscription_filters: Subscription filters for event filtering
    """
    try:
        # Create event filter
        event_filter = None
        if subscription_filters:
            categories = set()
            event_types = set()
            
            for filter_str in subscription_filters:
                if ':' in filter_str:
                    category, event_type = filter_str.split(':', 1)
                    categories.add(EventCategory(category))
                    event_types.add(event_type)
                else:
                    # Assume it's a category
                    try:
                        categories.add(EventCategory(filter_str))
                    except ValueError:
                        event_types.add(filter_str)
            
            event_filter = EventFilter(
                categories=categories if categories else None,
                event_types=event_types if event_types else None
            )
        
        # Determine replay timestamp
        since_timestamp = None
        if replay_since:
            since_timestamp = replay_since / 1000.0  # Convert from ms to seconds
        elif last_event_id:
            # Try to extract timestamp from event ID if it follows our pattern
            try:
                if '_' in last_event_id:
                    timestamp_part = last_event_id.split('_')[-1]
                    since_timestamp = int(timestamp_part) / 1000.0
            except (ValueError, IndexError):
                pass
        
        # Replay events
        if since_timestamp or event_filter:
            replayed_count = await event_broadcaster.replay_events(
                connection_id=connection_id,
                since_timestamp=since_timestamp,
                event_filter=event_filter,
                max_events=100  # Limit replay to avoid overwhelming client
            )
            
            if replayed_count > 0:
                logger.info("Replayed events to connection",
                           connection_id=connection_id,
                           count=replayed_count)
        
    except Exception as e:
        logger.error("Error replaying events",
                    connection_id=connection_id,
                    error=str(e))


@router.post("/publish")
async def publish_event(
    request: EventPublishRequest,
    current_user = Depends(get_current_user_optional)
) -> Dict[str, Any]:
    """
    Publish event to the real-time system.
    
    This endpoint is primarily for testing and administrative purposes.
    In production, events should be published through the internal event system.
    
    Args:
        request: Event publication request
        current_user: Authenticated user (required for production)
        
    Returns:
        Dict: Response with event ID and status
    """
    # Require authentication in production
    if not settings.DEBUG and not current_user:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    try:
        event_id = await event_broadcaster.publish_event(
            event_type=request.event_type,
            category=request.category,
            data=request.data,
            priority=request.priority,
            user_id=request.user_id,
            tenant_id=request.tenant_id,
            ttl_seconds=request.ttl_seconds
        )
        
        logger.info("Event published via API",
                   event_id=event_id,
                   event_type=request.event_type,
                   category=request.category,
                   publisher=str(current_user) if current_user else "anonymous")
        
        return {
            "success": True,
            "event_id": event_id,
            "message": "Event published successfully"
        }
        
    except Exception as e:
        logger.error("Error publishing event via API", error=str(e))
        raise HTTPException(status_code=500, detail="Failed to publish event")


@router.put("/connections/{connection_id}/subscription")
async def update_subscription(
    connection_id: str,
    request: SubscriptionUpdateRequest,
    current_user = Depends(get_current_user_optional)
) -> Dict[str, Any]:
    """
    Update subscription filters for a connection.
    
    Args:
        connection_id: SSE connection ID
        request: Subscription update request
        current_user: Authenticated user
        
    Returns:
        Dict: Response with update status
    """
    try:
        success = await sse_manager.update_subscription(connection_id, request.filters)
        
        if not success:
            raise HTTPException(status_code=404, detail="Connection not found")
        
        logger.info("Subscription updated",
                   connection_id=connection_id,
                   filters=list(request.filters),
                   user=str(current_user) if current_user else "anonymous")
        
        return {
            "success": True,
            "connection_id": connection_id,
            "filters": list(request.filters),
            "message": "Subscription updated successfully"
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error("Error updating subscription",
                    connection_id=connection_id,
                    error=str(e))
        raise HTTPException(status_code=500, detail="Failed to update subscription")


@router.delete("/connections/{connection_id}")
async def disconnect_connection(
    connection_id: str,
    current_user = Depends(get_current_user_optional)
) -> Dict[str, Any]:
    """
    Manually disconnect an SSE connection.
    
    Args:
        connection_id: SSE connection ID
        current_user: Authenticated user
        
    Returns:
        Dict: Response with disconnection status
    """
    try:
        await sse_manager.disconnect_client(connection_id)
        
        logger.info("Connection disconnected",
                   connection_id=connection_id,
                   user=str(current_user) if current_user else "anonymous")
        
        return {
            "success": True,
            "connection_id": connection_id,
            "message": "Connection disconnected successfully"
        }
        
    except Exception as e:
        logger.error("Error disconnecting connection",
                    connection_id=connection_id,
                    error=str(e))
        raise HTTPException(status_code=500, detail="Failed to disconnect connection")


@router.get("/stats")
async def get_realtime_stats(
    current_user = Depends(get_current_user_optional)
) -> Dict[str, Any]:
    """
    Get real-time system statistics.
    
    Args:
        current_user: Authenticated user
        
    Returns:
        Dict: System statistics
    """
    try:
        # Get statistics from all components
        sse_stats = sse_manager.get_connection_stats()
        broadcaster_stats = event_broadcaster.get_stats()
        redis_stats = redis_event_backend.get_stats()
        
        return {
            "timestamp": time.time(),
            "sse_manager": sse_stats,
            "event_broadcaster": broadcaster_stats,
            "redis_backend": redis_stats,
            "system_health": {
                "sse_running": sse_stats["is_running"],
                "broadcaster_running": broadcaster_stats["is_running"],
                "redis_connected": redis_stats["is_connected"],
                "total_connections": sse_stats["total_connections"],
                "total_events_today": broadcaster_stats.get("events_today", 0)
            }
        }
        
    except Exception as e:
        logger.error("Error getting real-time stats", error=str(e))
        raise HTTPException(status_code=500, detail="Failed to get statistics")


@router.get("/health")
async def realtime_health_check() -> Dict[str, Any]:
    """
    Health check endpoint for real-time system.
    
    Returns:
        Dict: Health status
    """
    try:
        # Check component health
        sse_healthy = sse_manager.is_running
        broadcaster_healthy = event_broadcaster.is_running
        redis_healthy = redis_event_backend.is_connected
        
        overall_healthy = sse_healthy and broadcaster_healthy
        
        health_status = {
            "healthy": overall_healthy,
            "timestamp": time.time(),
            "components": {
                "sse_manager": {
                    "healthy": sse_healthy,
                    "running": sse_manager.is_running,
                    "connections": len(sse_manager.connections)
                },
                "event_broadcaster": {
                    "healthy": broadcaster_healthy,
                    "running": event_broadcaster.is_running,
                    "subscriptions": len(event_broadcaster.subscriptions)
                },
                "redis_backend": {
                    "healthy": redis_healthy,
                    "connected": redis_event_backend.is_connected,
                    "subscribers": len(redis_event_backend.subscribers)
                }
            }
        }
        
        return health_status
        
    except Exception as e:
        logger.error("Error in real-time health check", error=str(e))
        return {
            "healthy": False,
            "timestamp": time.time(),
            "error": str(e)
        }


@router.post("/test-event")
async def send_test_event(
    event_type: str = "test_event",
    message: str = "This is a test event",
    current_user = Depends(get_current_user_optional)
) -> Dict[str, Any]:
    """
    Send a test event for debugging and validation.
    
    Args:
        event_type: Type of test event
        message: Test message
        current_user: Authenticated user
        
    Returns:
        Dict: Response with event details
    """
    if not settings.DEBUG and not current_user:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    try:
        test_data = {
            "message": message,
            "timestamp": time.time(),
            "sender": str(current_user) if current_user else "anonymous"
        }
        
        event_id = await event_broadcaster.publish_event(
            event_type=event_type,
            category=EventCategory.SYSTEM,
            data=test_data,
            priority="normal"
        )
        
        logger.info("Test event sent",
                   event_id=event_id,
                   event_type=event_type,
                   sender=str(current_user) if current_user else "anonymous")
        
        return {
            "success": True,
            "event_id": event_id,
            "event_type": event_type,
            "data": test_data,
            "message": "Test event sent successfully"
        }
        
    except Exception as e:
        logger.error("Error sending test event", error=str(e))
        raise HTTPException(status_code=500, detail="Failed to send test event")


@router.get("/connections")
async def list_connections(
    current_user = Depends(get_current_user_optional)
) -> Dict[str, Any]:
    """
    List active SSE connections (admin only).
    
    Args:
        current_user: Authenticated user
        
    Returns:
        Dict: List of active connections
    """
    # This would typically require admin privileges
    if not settings.DEBUG and not current_user:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    try:
        connections = []
        for connection_id, connection in sse_manager.connections.items():
            connections.append({
                "connection_id": connection_id,
                "user_id": connection.user_id,
                "client_ip": connection.client_ip,
                "connected_at": connection.connected_at,
                "last_ping": connection.last_ping,
                "event_count": connection.event_count,
                "subscription_filters": list(connection.subscription_filters)
            })
        
        return {
            "connections": connections,
            "total_connections": len(connections),
            "timestamp": time.time()
        }
        
    except Exception as e:
        logger.error("Error listing connections", error=str(e))
        raise HTTPException(status_code=500, detail="Failed to list connections")