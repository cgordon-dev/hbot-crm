"""
External API Client Package

HTTP clients for integrating with external services including
NPPES API, Google Places, Yelp, and other healthcare data sources.
"""

from app.external.nppes_client import NPPESClient
from app.external.places_client import PlacesClient
from app.external.yelp_client import YelpClient

__all__ = ["NPPESClient", "PlacesClient", "YelpClient"]