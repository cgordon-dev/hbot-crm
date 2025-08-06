"""
SuiteCRM Integration Package

Comprehensive integration with SuiteCRM including:
- REST API client with OAuth 2.0 authentication
- Bidirectional data synchronization
- Lead scoring integration
- Contact and account management  
- Webhook support for real-time updates
- Conflict resolution and error handling
"""

from .client import SuiteCRMClient
from .config import SuiteCRMConfig
from .sync_engine import SuiteCRMSyncEngine

__all__ = [
    "SuiteCRMClient",
    "SuiteCRMConfig", 
    "SuiteCRMSyncEngine",
]