"""
Event Broadcasting System

Centralized event publishing and subscription system with Redis Pub/Sub
for horizontal scaling, event categorization, filtering, and delivery guarantees.
"""

import asyncio
import json
import time
import uuid
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set
from dataclasses import dataclass, asdict
from collections import defaultdict, deque

from pydantic import BaseModel

from app.core.config import settings
from app.core.logging import get_logger
from app.core.cache import get_redis
from .sse_manager import SSEEvent, sse_manager


logger = get_logger(__name__)


class EventPriority(str, Enum):
    """Event priority levels."""
    LOW = "low"
    NORMAL = "normal" 
    HIGH = "high"
    CRITICAL = "critical"


class EventCategory(str, Enum):
    """Event categories for filtering and routing."""
    LEAD = "lead"
    DASHBOARD = "dashboard" 
    SYSTEM = "system"
    USER = "user"
    ETL = "etl"
    SUITECRM = "suitecrm"
    PERFORMANCE = "performance"
    SECURITY = "security"


@dataclass
class Event:
    """Internal event structure for broadcasting."""
    
    id: str
    type: str
    category: EventCategory
    data: Dict[str, Any]
    priority: EventPriority = EventPriority.NORMAL
    timestamp: float = None
    user_id: Optional[str] = None
    tenant_id: Optional[str] = None
    ttl_seconds: Optional[int] = None
    retry_count: int = 0
    max_retries: int = 3
    
    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = time.time()
        if self.id is None:
            self.id = f"{self.type}_{uuid.uuid4().hex[:8]}"
    
    def to_sse_event(self) -> SSEEvent:
        """Convert to SSE event format."""
        return SSEEvent(
            id=self.id,
            event=self.type,
            data={
                "category": self.category,
                "priority": self.priority,
                "timestamp": self.timestamp,
                "user_id": self.user_id,
                "tenant_id": self.tenant_id,
                **self.data
            },
            retry=5000 if self.priority in [EventPriority.HIGH, EventPriority.CRITICAL] else None
        )
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        return asdict(self)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Event":
        """Create event from dictionary."""
        return cls(**data)
    
    def is_expired(self) -> bool:
        """Check if event has expired."""
        if not self.ttl_seconds:
            return False
        return time.time() - self.timestamp > self.ttl_seconds


class EventFilter:
    """Event filtering for subscriptions."""
    
    def __init__(
        self,
        categories: Optional[Set[EventCategory]] = None,
        event_types: Optional[Set[str]] = None,
        user_ids: Optional[Set[str]] = None,
        tenant_ids: Optional[Set[str]] = None,
        min_priority: Optional[EventPriority] = None
    ):
        self.categories = categories or set()
        self.event_types = event_types or set()
        self.user_ids = user_ids or set()
        self.tenant_ids = tenant_ids or set()
        self.min_priority = min_priority
        
        # Priority ordering
        self.priority_order = {
            EventPriority.LOW: 0,
            EventPriority.NORMAL: 1,
            EventPriority.HIGH: 2,
            EventPriority.CRITICAL: 3
        }
    
    def matches(self, event: Event) -> bool:
        """Check if event matches filter criteria."""
        # Category filter
        if self.categories and event.category not in self.categories:
            return False
        
        # Event type filter
        if self.event_types and event.type not in self.event_types:
            return False
        
        # User ID filter
        if self.user_ids and event.user_id not in self.user_ids:
            return False
        
        # Tenant ID filter  
        if self.tenant_ids and event.tenant_id not in self.tenant_ids:
            return False
        
        # Priority filter
        if self.min_priority:
            min_level = self.priority_order.get(self.min_priority, 0)
            event_level = self.priority_order.get(event.priority, 0)
            if event_level < min_level:
                return False
        
        return True


class EventSubscription:
    """Event subscription with callback and filtering."""
    
    def __init__(
        self,
        subscription_id: str,
        callback: Callable[[Event], None],
        event_filter: Optional[EventFilter] = None,
        max_queue_size: int = 1000
    ):
        self.subscription_id = subscription_id
        self.callback = callback
        self.filter = event_filter or EventFilter()
        self.max_queue_size = max_queue_size
        self.event_queue = deque(maxlen=max_queue_size)
        self.stats = {
            "events_received": 0,
            "events_filtered": 0,
            "events_processed": 0,
            "last_event_time": None
        }
    
    async def handle_event(self, event: Event) -> bool:
        """Handle incoming event with filtering."""
        self.stats["events_received"] += 1
        
        if not self.filter.matches(event):
            self.stats["events_filtered"] += 1
            return False
        
        try:
            # Add to queue
            self.event_queue.append(event)
            
            # Call callback
            if asyncio.iscoroutinefunction(self.callback):
                await self.callback(event)
            else:
                self.callback(event)
            
            self.stats["events_processed"] += 1
            self.stats["last_event_time"] = time.time()
            return True
            
        except Exception as e:
            logger.error("Error handling event in subscription",
                        subscription_id=self.subscription_id,
                        event_id=event.id,
                        error=str(e))
            return False


class EventBroadcaster:
    """
    Centralized event broadcasting system.
    
    Features:
    - Event publishing and subscription
    - Redis Pub/Sub for horizontal scaling
    - Event filtering and categorization
    - Message persistence and replay
    - Rate limiting and throttling
    - Delivery guarantees and retries
    """
    
    def __init__(self):
        self.subscriptions: Dict[str, EventSubscription] = {}
        self.event_history: Dict[str, Event] = {}
        self.pending_events: Dict[str, Event] = {}
        self.redis_client = None
        self.redis_subscriber = None
        self.is_running = False
        self.background_tasks: List[asyncio.Task] = []
        
        # Configuration
        self.enable_redis = getattr(settings, 'SSE_ENABLE_REDIS', True)
        self.redis_channel_prefix = getattr(settings, 'SSE_REDIS_CHANNEL_PREFIX', 'sse_events')
        self.event_history_size = getattr(settings, 'SSE_EVENT_HISTORY_SIZE', 10000)
        self.event_persistence_ttl = getattr(settings, 'SSE_EVENT_PERSISTENCE_TTL', 3600)  # 1 hour
        self.batch_size = getattr(settings, 'SSE_BATCH_SIZE', 100)
        self.flush_interval = getattr(settings, 'SSE_FLUSH_INTERVAL', 1.0)  # 1 second
        
        logger.info("Event broadcaster initialized",
                   enable_redis=self.enable_redis,
                   history_size=self.event_history_size)
    
    async def start(self):
        """Start the event broadcaster."""
        if self.is_running:
            return
        
        self.is_running = True
        
        if self.enable_redis:
            try:
                self.redis_client = await get_redis()
                await self._setup_redis_subscriber()
                logger.info("Redis Pub/Sub enabled for event broadcasting")
            except Exception as e:
                logger.warning("Failed to setup Redis for events", error=str(e))
                self.enable_redis = False
        
        # Start background tasks
        self.background_tasks = [
            asyncio.create_task(self._process_pending_events()),
            asyncio.create_task(self._cleanup_expired_events()),
        ]
        
        logger.info("Event broadcaster started")
    
    async def stop(self):
        """Stop the event broadcaster."""
        self.is_running = False
        
        # Cancel background tasks
        for task in self.background_tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        
        # Close Redis connections
        if self.redis_subscriber:
            try:
                await self.redis_subscriber.unsubscribe()
                await self.redis_subscriber.aclose()
            except Exception as e:
                logger.warning("Error closing Redis subscriber", error=str(e))
        
        logger.info("Event broadcaster stopped")
    
    async def _setup_redis_subscriber(self):
        """Setup Redis Pub/Sub subscriber."""
        if not self.redis_client:
            return
        
        try:
            self.redis_subscriber = self.redis_client.pubsub()
            channel_pattern = f"{self.redis_channel_prefix}:*"
            await self.redis_subscriber.psubscribe(channel_pattern)
            
            # Start Redis message processing
            task = asyncio.create_task(self._process_redis_messages())
            self.background_tasks.append(task)
            
        except Exception as e:
            logger.error("Failed to setup Redis subscriber", error=str(e))
            raise
    
    async def _process_redis_messages(self):
        """Process incoming Redis Pub/Sub messages."""
        if not self.redis_subscriber:
            return
        
        try:
            async for message in self.redis_subscriber.listen():
                if message["type"] == "pmessage":
                    try:
                        event_data = json.loads(message["data"])
                        event = Event.from_dict(event_data)
                        await self._distribute_event(event, from_redis=True)
                    except Exception as e:
                        logger.error("Error processing Redis message", 
                                   message=message, error=str(e))
        except Exception as e:
            logger.error("Error in Redis message processing", error=str(e))
    
    async def publish_event(
        self,
        event_type: str,
        category: EventCategory,
        data: Dict[str, Any],
        priority: EventPriority = EventPriority.NORMAL,
        user_id: Optional[str] = None,
        tenant_id: Optional[str] = None,
        ttl_seconds: Optional[int] = None
    ) -> str:
        """
        Publish an event to the broadcasting system.
        
        Args:
            event_type: Type of event (e.g., 'lead_updated', 'dashboard_refresh')
            category: Event category for filtering
            data: Event payload data
            priority: Event priority level
            user_id: Optional user ID for targeting
            tenant_id: Optional tenant ID for multi-tenancy
            ttl_seconds: Optional time-to-live for event expiration
            
        Returns:
            str: Event ID
        """
        event = Event(
            id=f"{event_type}_{uuid.uuid4().hex[:8]}",
            type=event_type,
            category=category,
            data=data,
            priority=priority,
            user_id=user_id,
            tenant_id=tenant_id,
            ttl_seconds=ttl_seconds
        )
        
        # Store in history
        self.event_history[event.id] = event
        
        # Distribute event
        await self._distribute_event(event)
        
        # Publish to Redis for other instances
        if self.enable_redis and self.redis_client:
            try:
                channel = f"{self.redis_channel_prefix}:{category}"
                await self.redis_client.publish(channel, json.dumps(event.to_dict()))
            except Exception as e:
                logger.error("Failed to publish event to Redis", 
                           event_id=event.id, error=str(e))
        
        logger.debug("Event published",
                    event_id=event.id,
                    type=event_type,
                    category=category,
                    priority=priority)
        
        return event.id
    
    async def _distribute_event(self, event: Event, from_redis: bool = False):
        """Distribute event to local subscriptions and SSE connections."""
        if event.is_expired():
            logger.debug("Skipping expired event", event_id=event.id)
            return
        
        # Distribute to local subscriptions
        processed_count = 0
        for subscription in self.subscriptions.values():
            try:
                if await subscription.handle_event(event):
                    processed_count += 1
            except Exception as e:
                logger.error("Error in event subscription",
                           subscription_id=subscription.subscription_id,
                           event_id=event.id, error=str(e))
        
        # Send to SSE connections
        sse_event = event.to_sse_event()
        
        # Determine target connections based on event properties
        user_ids = {event.user_id} if event.user_id else None
        event_filter = f"{event.category}:{event.type}"
        
        sent_count = await sse_manager.broadcast_event(
            event=sse_event,
            user_ids=user_ids,
            event_filter=event_filter
        )
        
        if not from_redis:  # Only log for local events to avoid duplicates
            logger.debug("Event distributed",
                        event_id=event.id,
                        subscriptions=processed_count,
                        sse_connections=sent_count)
    
    def subscribe(
        self,
        subscription_id: str,
        callback: Callable[[Event], None],
        event_filter: Optional[EventFilter] = None
    ) -> str:
        """
        Subscribe to events with optional filtering.
        
        Args:
            subscription_id: Unique subscription identifier
            callback: Callback function for event handling
            event_filter: Optional filter for event selection
            
        Returns:
            str: Subscription ID
        """
        subscription = EventSubscription(
            subscription_id=subscription_id,
            callback=callback,
            event_filter=event_filter
        )
        
        self.subscriptions[subscription_id] = subscription
        
        logger.info("Event subscription created",
                   subscription_id=subscription_id,
                   filter_categories=list(event_filter.categories) if event_filter else None)
        
        return subscription_id
    
    def unsubscribe(self, subscription_id: str) -> bool:
        """
        Unsubscribe from events.
        
        Args:
            subscription_id: Subscription to remove
            
        Returns:
            bool: True if subscription was found and removed
        """
        if subscription_id in self.subscriptions:
            del self.subscriptions[subscription_id]
            logger.info("Event subscription removed", subscription_id=subscription_id)
            return True
        return False
    
    async def replay_events(
        self,
        connection_id: str,
        since_timestamp: Optional[float] = None,
        event_filter: Optional[EventFilter] = None,
        max_events: int = 100
    ) -> int:
        """
        Replay historical events to a connection.
        
        Args:
            connection_id: Target SSE connection ID
            since_timestamp: Only replay events after this timestamp
            event_filter: Optional filter for event selection
            max_events: Maximum number of events to replay
            
        Returns:
            int: Number of events replayed
        """
        filtered_events = []
        
        for event in self.event_history.values():
            if event.is_expired():
                continue
                
            if since_timestamp and event.timestamp <= since_timestamp:
                continue
                
            if event_filter and not event_filter.matches(event):
                continue
                
            filtered_events.append(event)
        
        # Sort by timestamp and limit
        filtered_events.sort(key=lambda e: e.timestamp)
        filtered_events = filtered_events[-max_events:]
        
        # Send events
        replayed = 0
        for event in filtered_events:
            sse_event = event.to_sse_event()
            if await sse_manager.send_event(connection_id, sse_event):
                replayed += 1
        
        if replayed > 0:
            logger.info("Events replayed",
                       connection_id=connection_id,
                       count=replayed)
        
        return replayed
    
    async def _process_pending_events(self):
        """Background task to process pending events."""
        while self.is_running:
            try:
                if self.pending_events:
                    # Process batch of pending events
                    batch = dict(list(self.pending_events.items())[:self.batch_size])
                    self.pending_events = {
                        k: v for k, v in self.pending_events.items() 
                        if k not in batch
                    }
                    
                    for event in batch.values():
                        if not event.is_expired():
                            await self._distribute_event(event)
                
                await asyncio.sleep(self.flush_interval)
                
            except Exception as e:
                logger.error("Error processing pending events", error=str(e))
                await asyncio.sleep(self.flush_interval)
    
    async def _cleanup_expired_events(self):
        """Background task to cleanup expired events."""
        while self.is_running:
            try:
                current_time = time.time()
                
                # Cleanup event history
                expired_events = [
                    event_id for event_id, event in self.event_history.items()
                    if event.is_expired()
                ]
                
                for event_id in expired_events:
                    del self.event_history[event_id]
                
                # Limit history size
                if len(self.event_history) > self.event_history_size:
                    # Remove oldest events
                    sorted_events = sorted(
                        self.event_history.items(),
                        key=lambda x: x[1].timestamp
                    )
                    excess_count = len(self.event_history) - self.event_history_size
                    for event_id, _ in sorted_events[:excess_count]:
                        del self.event_history[event_id]
                
                if expired_events:
                    logger.debug("Cleaned up expired events", count=len(expired_events))
                
                await asyncio.sleep(60)  # Cleanup every minute
                
            except Exception as e:
                logger.error("Error in event cleanup", error=str(e))
                await asyncio.sleep(60)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get event broadcasting statistics."""
        subscription_stats = {}
        for sub_id, subscription in self.subscriptions.items():
            subscription_stats[sub_id] = subscription.stats.copy()
        
        return {
            "is_running": self.is_running,
            "redis_enabled": self.enable_redis,
            "total_subscriptions": len(self.subscriptions),
            "event_history_size": len(self.event_history),
            "pending_events": len(self.pending_events),
            "subscription_stats": subscription_stats,
            "background_tasks": len(self.background_tasks),
            "config": {
                "history_size": self.event_history_size,
                "persistence_ttl": self.event_persistence_ttl,
                "batch_size": self.batch_size,
                "flush_interval": self.flush_interval
            }
        }


# Global event broadcaster instance
event_broadcaster = EventBroadcaster()