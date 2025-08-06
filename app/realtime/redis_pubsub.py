"""
Redis Pub/Sub Backend

Redis-based event distribution backend for horizontal scaling,
event persistence, cross-service communication, and failover handling.
"""

import asyncio
import json
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Set
from contextlib import asynccontextmanager
from dataclasses import dataclass, asdict
from collections import defaultdict, deque

import redis.asyncio as redis
from redis.exceptions import RedisError, ConnectionError as RedisConnectionError

from app.core.config import settings
from app.core.logging import get_logger
from app.core.cache import get_redis


logger = get_logger(__name__)


@dataclass
class RedisEventMessage:
    """Redis event message structure."""
    event_id: str
    event_type: str
    category: str
    data: Dict[str, Any]
    priority: str
    timestamp: float
    user_id: Optional[str] = None
    tenant_id: Optional[str] = None
    ttl_seconds: Optional[int] = None
    retry_count: int = 0
    max_retries: int = 3
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for JSON serialization."""
        return asdict(self)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "RedisEventMessage":
        """Create from dictionary."""
        return cls(**data)
    
    def is_expired(self) -> bool:
        """Check if message has expired."""
        if not self.ttl_seconds:
            return False
        return time.time() - self.timestamp > self.ttl_seconds


class RedisEventBackend:
    """
    Redis Pub/Sub backend for event distribution.
    
    Features:
    - Redis Pub/Sub for real-time event distribution
    - Event persistence with TTL management
    - Cross-service event communication
    - Event deduplication and ordering
    - Message replay and recovery
    - Failover and connection management
    - Memory optimization with automatic cleanup
    """
    
    def __init__(self):
        self.redis_client: Optional[redis.Redis] = None
        self.pubsub_client: Optional[redis.Redis] = None
        self.is_connected = False
        self.is_running = False
        self.subscribers: Dict[str, Callable] = {}
        self.background_tasks: List[asyncio.Task] = []
        self.message_buffer: Dict[str, deque] = defaultdict(lambda: deque(maxlen=1000))
        self.connection_retry_count = 0
        
        # Configuration
        self.redis_url = str(settings.REDIS_URL) if settings.REDIS_URL else "redis://localhost:6379/0"
        self.channel_prefix = getattr(settings, 'SSE_REDIS_CHANNEL_PREFIX', 'sse_events')
        self.persistence_prefix = getattr(settings, 'SSE_REDIS_PERSISTENCE_PREFIX', 'sse_persist')
        self.max_message_size = getattr(settings, 'SSE_REDIS_MAX_MESSAGE_SIZE', 65536)  # 64KB
        self.max_retry_attempts = getattr(settings, 'SSE_REDIS_MAX_RETRY_ATTEMPTS', 5)
        self.retry_delay = getattr(settings, 'SSE_REDIS_RETRY_DELAY', 1.0)
        self.persistence_ttl = getattr(settings, 'SSE_REDIS_PERSISTENCE_TTL', 3600)  # 1 hour
        self.cleanup_interval = getattr(settings, 'SSE_REDIS_CLEANUP_INTERVAL', 300)  # 5 minutes
        self.max_buffer_size = getattr(settings, 'SSE_REDIS_MAX_BUFFER_SIZE', 10000)
        
        logger.info("Redis event backend initialized",
                   redis_url=self.redis_url,
                   channel_prefix=self.channel_prefix)
    
    async def connect(self) -> bool:
        """
        Connect to Redis with retry logic.
        
        Returns:
            bool: True if connected successfully
        """
        if self.is_connected:
            return True
        
        try:
            # Create Redis clients
            self.redis_client = await get_redis()
            self.pubsub_client = redis.from_url(self.redis_url, decode_responses=True)
            
            # Test connection
            await self.redis_client.ping()
            await self.pubsub_client.ping()
            
            self.is_connected = True
            self.connection_retry_count = 0
            
            logger.info("Connected to Redis for event distribution")
            return True
            
        except Exception as e:
            self.connection_retry_count += 1
            logger.error("Failed to connect to Redis",
                        attempt=self.connection_retry_count,
                        max_attempts=self.max_retry_attempts,
                        error=str(e))
            
            if self.connection_retry_count >= self.max_retry_attempts:
                logger.error("Max Redis connection attempts reached, giving up")
                return False
            
            # Exponential backoff
            delay = self.retry_delay * (2 ** (self.connection_retry_count - 1))
            await asyncio.sleep(min(delay, 30))  # Cap at 30 seconds
            
            return await self.connect()
    
    async def disconnect(self):
        """Disconnect from Redis."""
        self.is_connected = False
        self.is_running = False
        
        # Cancel background tasks
        for task in self.background_tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        
        # Close Redis connections
        if self.pubsub_client:
            try:
                await self.pubsub_client.aclose()
            except Exception as e:
                logger.warning("Error closing Redis pubsub client", error=str(e))
        
        if self.redis_client and self.redis_client != await get_redis():
            try:
                await self.redis_client.aclose()
            except Exception as e:
                logger.warning("Error closing Redis client", error=str(e))
        
        logger.info("Disconnected from Redis")
    
    async def start(self):
        """Start the Redis event backend."""
        if self.is_running:
            return
        
        if not await self.connect():
            raise RuntimeError("Failed to connect to Redis")
        
        self.is_running = True
        
        # Start background tasks
        self.background_tasks = [
            asyncio.create_task(self._connection_monitor()),
            asyncio.create_task(self._cleanup_expired_messages()),
            asyncio.create_task(self._process_message_buffers()),
        ]
        
        logger.info("Redis event backend started")
    
    async def stop(self):
        """Stop the Redis event backend."""
        await self.disconnect()
        logger.info("Redis event backend stopped")
    
    async def publish_event(
        self,
        event_type: str,
        category: str,
        data: Dict[str, Any],
        priority: str = "normal",
        user_id: Optional[str] = None,
        tenant_id: Optional[str] = None,
        ttl_seconds: Optional[int] = None,
        persist: bool = True
    ) -> str:
        """
        Publish event to Redis Pub/Sub.
        
        Args:
            event_type: Type of event
            category: Event category
            data: Event payload
            priority: Event priority
            user_id: Optional user ID
            tenant_id: Optional tenant ID
            ttl_seconds: Optional TTL for event
            persist: Whether to persist the event
            
        Returns:
            str: Event ID
        """
        if not self.is_connected:
            logger.warning("Redis not connected, buffering event")
            return await self._buffer_event(event_type, category, data, priority, user_id, tenant_id, ttl_seconds)
        
        event_id = f"{event_type}_{uuid.uuid4().hex[:8]}"
        
        message = RedisEventMessage(
            event_id=event_id,
            event_type=event_type,
            category=category,
            data=data,
            priority=priority,
            timestamp=time.time(),
            user_id=user_id,
            tenant_id=tenant_id,
            ttl_seconds=ttl_seconds
        )
        
        try:
            # Serialize message
            message_json = json.dumps(message.to_dict())
            
            # Check message size
            if len(message_json.encode('utf-8')) > self.max_message_size:
                logger.warning("Message too large, truncating",
                             event_id=event_id,
                             size=len(message_json))
                # Truncate data field
                data_str = json.dumps(data)[:self.max_message_size // 2]
                message.data = {"truncated": True, "original_data": data_str}
                message_json = json.dumps(message.to_dict())
            
            # Publish to category-specific channel
            channel = f"{self.channel_prefix}:{category}"
            await self.redis_client.publish(channel, message_json)
            
            # Publish to general events channel
            general_channel = f"{self.channel_prefix}:all"
            await self.redis_client.publish(general_channel, message_json)
            
            # Persist message if requested
            if persist:
                await self._persist_message(message)
            
            logger.debug("Event published to Redis",
                        event_id=event_id,
                        channel=channel,
                        category=category)
            
            return event_id
            
        except Exception as e:
            logger.error("Failed to publish event to Redis",
                        event_id=event_id,
                        error=str(e))
            # Buffer the event for retry
            return await self._buffer_event(event_type, category, data, priority, user_id, tenant_id, ttl_seconds)
    
    async def subscribe(
        self,
        callback: Callable[[RedisEventMessage], None],
        categories: Optional[Set[str]] = None,
        event_types: Optional[Set[str]] = None
    ) -> str:
        """
        Subscribe to Redis events.
        
        Args:
            callback: Callback function for handling events
            categories: Optional set of categories to subscribe to
            event_types: Optional set of event types to subscribe to
            
        Returns:
            str: Subscription ID
        """
        subscription_id = f"sub_{uuid.uuid4().hex[:8]}"
        
        # Create subscription with filters
        subscription = {
            "callback": callback,
            "categories": categories or set(),
            "event_types": event_types or set(),
            "created_at": time.time()
        }
        
        self.subscribers[subscription_id] = subscription
        
        # Start subscriber task if this is the first subscription
        if len(self.subscribers) == 1:
            task = asyncio.create_task(self._redis_subscriber())
            self.background_tasks.append(task)
        
        logger.info("Redis subscription created",
                   subscription_id=subscription_id,
                   categories=list(categories) if categories else None,
                   event_types=list(event_types) if event_types else None)
        
        return subscription_id
    
    async def unsubscribe(self, subscription_id: str) -> bool:
        """
        Unsubscribe from Redis events.
        
        Args:
            subscription_id: Subscription to remove
            
        Returns:
            bool: True if subscription was found and removed
        """
        if subscription_id in self.subscribers:
            del self.subscribers[subscription_id]
            logger.info("Redis subscription removed", subscription_id=subscription_id)
            return True
        return False
    
    async def get_persisted_events(
        self,
        since_timestamp: Optional[float] = None,
        categories: Optional[Set[str]] = None,
        event_types: Optional[Set[str]] = None,
        max_events: int = 100
    ) -> List[RedisEventMessage]:
        """
        Get persisted events from Redis.
        
        Args:
            since_timestamp: Only get events after this timestamp
            categories: Optional category filter
            event_types: Optional event type filter
            max_events: Maximum number of events to return
            
        Returns:
            List[RedisEventMessage]: List of persisted events
        """
        if not self.is_connected:
            return []
        
        try:
            # Get all persisted event keys
            pattern = f"{self.persistence_prefix}:*"
            keys = await self.redis_client.keys(pattern)
            
            events = []
            for key in keys:
                try:
                    message_json = await self.redis_client.get(key)
                    if not message_json:
                        continue
                    
                    message_data = json.loads(message_json)
                    message = RedisEventMessage.from_dict(message_data)
                    
                    # Apply filters
                    if message.is_expired():
                        continue
                    
                    if since_timestamp and message.timestamp <= since_timestamp:
                        continue
                    
                    if categories and message.category not in categories:
                        continue
                    
                    if event_types and message.event_type not in event_types:
                        continue
                    
                    events.append(message)
                    
                except Exception as e:
                    logger.warning("Error parsing persisted event",
                                 key=key, error=str(e))
                    continue
            
            # Sort by timestamp and limit
            events.sort(key=lambda x: x.timestamp)
            return events[-max_events:] if len(events) > max_events else events
            
        except Exception as e:
            logger.error("Error retrieving persisted events", error=str(e))
            return []
    
    async def _persist_message(self, message: RedisEventMessage):
        """Persist message to Redis."""
        try:
            key = f"{self.persistence_prefix}:{message.event_id}"
            message_json = json.dumps(message.to_dict())
            
            # Set with TTL
            ttl = message.ttl_seconds if message.ttl_seconds else self.persistence_ttl
            await self.redis_client.setex(key, ttl, message_json)
            
        except Exception as e:
            logger.warning("Failed to persist message",
                          event_id=message.event_id,
                          error=str(e))
    
    async def _buffer_event(
        self,
        event_type: str,
        category: str,
        data: Dict[str, Any],
        priority: str,
        user_id: Optional[str],
        tenant_id: Optional[str],
        ttl_seconds: Optional[int]
    ) -> str:
        """Buffer event when Redis is unavailable."""
        event_id = f"{event_type}_buffered_{uuid.uuid4().hex[:8]}"
        
        message = RedisEventMessage(
            event_id=event_id,
            event_type=event_type,
            category=category,
            data=data,
            priority=priority,
            timestamp=time.time(),
            user_id=user_id,
            tenant_id=tenant_id,
            ttl_seconds=ttl_seconds
        )
        
        # Add to buffer
        buffer_key = f"{category}:{priority}"
        self.message_buffer[buffer_key].append(message)
        
        # Limit buffer size
        total_buffered = sum(len(buffer) for buffer in self.message_buffer.values())
        if total_buffered > self.max_buffer_size:
            # Remove oldest messages
            for buffer in self.message_buffer.values():
                while len(buffer) > self.max_buffer_size // len(self.message_buffer):
                    buffer.popleft()
        
        logger.debug("Event buffered",
                    event_id=event_id,
                    buffer_key=buffer_key,
                    total_buffered=total_buffered)
        
        return event_id
    
    async def _redis_subscriber(self):
        """Redis Pub/Sub subscriber task."""
        if not self.pubsub_client:
            return
        
        try:
            pubsub = self.pubsub_client.pubsub()
            
            # Subscribe to all channels
            await pubsub.psubscribe(f"{self.channel_prefix}:*")
            
            logger.info("Redis subscriber started")
            
            async for message in pubsub.listen():
                if message["type"] == "pmessage":
                    try:
                        # Parse message
                        message_data = json.loads(message["data"])
                        event_message = RedisEventMessage.from_dict(message_data)
                        
                        # Skip expired messages
                        if event_message.is_expired():
                            continue
                        
                        # Distribute to subscribers
                        await self._distribute_to_subscribers(event_message)
                        
                    except Exception as e:
                        logger.error("Error processing Redis message",
                                   message=message, error=str(e))
            
        except Exception as e:
            logger.error("Redis subscriber error", error=str(e))
            # Attempt to reconnect
            if self.is_running:
                await asyncio.sleep(self.retry_delay)
                if await self.connect():
                    # Restart subscriber
                    task = asyncio.create_task(self._redis_subscriber())
                    self.background_tasks.append(task)
    
    async def _distribute_to_subscribers(self, message: RedisEventMessage):
        """Distribute message to local subscribers."""
        distributed_count = 0
        
        for subscription_id, subscription in self.subscribers.items():
            try:
                # Apply filters
                categories = subscription["categories"]
                event_types = subscription["event_types"]
                
                if categories and message.category not in categories:
                    continue
                
                if event_types and message.event_type not in event_types:
                    continue
                
                # Call subscriber callback
                callback = subscription["callback"]
                if asyncio.iscoroutinefunction(callback):
                    await callback(message)
                else:
                    callback(message)
                
                distributed_count += 1
                
            except Exception as e:
                logger.error("Error in Redis subscriber callback",
                           subscription_id=subscription_id,
                           event_id=message.event_id,
                           error=str(e))
        
        if distributed_count > 0:
            logger.debug("Message distributed to subscribers",
                        event_id=message.event_id,
                        subscribers=distributed_count)
    
    async def _connection_monitor(self):
        """Monitor Redis connection health."""
        while self.is_running:
            try:
                if self.is_connected:
                    # Test connection
                    await self.redis_client.ping()
                else:
                    # Attempt to reconnect
                    await self.connect()
                
                await asyncio.sleep(30)  # Check every 30 seconds
                
            except Exception as e:
                logger.warning("Redis connection health check failed", error=str(e))
                self.is_connected = False
                await asyncio.sleep(self.retry_delay)
    
    async def _cleanup_expired_messages(self):
        """Clean up expired persisted messages."""
        while self.is_running:
            try:
                if self.is_connected:
                    # Clean up expired persistence keys
                    pattern = f"{self.persistence_prefix}:*"
                    keys = await self.redis_client.keys(pattern)
                    
                    expired_count = 0
                    for key in keys:
                        try:
                            ttl = await self.redis_client.ttl(key)
                            if ttl == -1:  # No expiration set
                                await self.redis_client.expire(key, self.persistence_ttl)
                            elif ttl == -2:  # Key doesn't exist (expired)
                                expired_count += 1
                        except Exception as e:
                            logger.warning("Error checking key TTL", key=key, error=str(e))
                    
                    if expired_count > 0:
                        logger.debug("Cleaned up expired Redis keys", count=expired_count)
                
                await asyncio.sleep(self.cleanup_interval)
                
            except Exception as e:
                logger.error("Error in Redis cleanup task", error=str(e))
                await asyncio.sleep(self.cleanup_interval)
    
    async def _process_message_buffers(self):
        """Process buffered messages when Redis becomes available."""
        while self.is_running:
            try:
                if self.is_connected and any(self.message_buffer.values()):
                    # Process buffered messages
                    processed_count = 0
                    
                    for buffer_key, message_buffer in list(self.message_buffer.items()):
                        messages_to_process = list(message_buffer)
                        message_buffer.clear()
                        
                        for message in messages_to_process:
                            if not message.is_expired():
                                try:
                                    # Re-publish the message
                                    channel = f"{self.channel_prefix}:{message.category}"
                                    message_json = json.dumps(message.to_dict())
                                    await self.redis_client.publish(channel, message_json)
                                    processed_count += 1
                                    
                                except Exception as e:
                                    logger.warning("Failed to publish buffered message",
                                                 event_id=message.event_id,
                                                 error=str(e))
                                    # Re-buffer if failed
                                    message_buffer.append(message)
                    
                    if processed_count > 0:
                        logger.info("Processed buffered messages", count=processed_count)
                
                await asyncio.sleep(5)  # Check every 5 seconds
                
            except Exception as e:
                logger.error("Error processing message buffers", error=str(e))
                await asyncio.sleep(5)
    
    def get_stats(self) -> Dict[str, Any]:
        """Get Redis backend statistics."""
        buffer_stats = {}
        total_buffered = 0
        
        for buffer_key, message_buffer in self.message_buffer.items():
            buffer_stats[buffer_key] = len(message_buffer)
            total_buffered += len(message_buffer)
        
        return {
            "is_connected": self.is_connected,
            "is_running": self.is_running,
            "subscribers": len(self.subscribers),
            "background_tasks": len(self.background_tasks),
            "connection_retry_count": self.connection_retry_count,
            "total_buffered_messages": total_buffered,
            "buffer_stats": buffer_stats,
            "config": {
                "redis_url": self.redis_url,
                "channel_prefix": self.channel_prefix,
                "max_message_size": self.max_message_size,
                "persistence_ttl": self.persistence_ttl,
                "max_buffer_size": self.max_buffer_size
            }
        }


# Global Redis event backend instance  
redis_event_backend = RedisEventBackend()