"""
Real-time Event System

Server-Sent Events (SSE) infrastructure for real-time lead updates,
dashboard notifications, and system event broadcasting.

Provides:
- SSE connection management with authentication
- Event broadcasting with Redis Pub/Sub scaling
- Lead-specific event types and handlers
- Dashboard KPI real-time updates
- Browser-compatible SSE client integration
- Horizontal scaling with Redis backend
"""

from .sse_manager import SSEManager
from .event_broadcaster import EventBroadcaster
from .lead_events import LeadEventTypes, LeadEventHandler
from .dashboard_events import DashboardEventTypes, DashboardEventHandler

__all__ = [
    "SSEManager",
    "EventBroadcaster", 
    "LeadEventTypes",
    "LeadEventHandler",
    "DashboardEventTypes",
    "DashboardEventHandler",
]