"""
External API Integration

Comprehensive external API client system for ClinicLead CRM including:
- OpenStreetMap/Nominatim for geocoding
- Yelp Fusion API for business information
- Google Places API for enhanced location data
- Rate limiting and circuit breaker patterns
- Response caching and error handling
"""

from .base import BaseAPIClient, RateLimitedAPIClient, CachedAPIClient
from .manager import APIClientManager
from .osm import OpenStreetMapClient
from .yelp import YelpAPIClient
from .google_places import GooglePlacesClient

__all__ = [
    "BaseAPIClient",
    "RateLimitedAPIClient", 
    "CachedAPIClient",
    "APIClientManager",
    "OpenStreetMapClient",
    "YelpAPIClient",
    "GooglePlacesClient",
]