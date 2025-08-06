"""
OpenStreetMap/Nominatim API Client

Provides geocoding services using OpenStreetMap's Nominatim API with
1 request/second rate limiting, address normalization, and bulk processing.
"""

import asyncio
from typing import Any, Dict, List, Optional, Tuple

from pydantic import BaseModel, Field, field_validator

from .base import CachedAPIClient, APIError
from app.core.logging import get_logger

logger = get_logger(__name__)


class OSMAddress(BaseModel):
    """Normalized address components from OSM."""
    
    house_number: Optional[str] = None
    road: Optional[str] = None
    neighbourhood: Optional[str] = None
    suburb: Optional[str] = None
    city: Optional[str] = None
    county: Optional[str] = None
    state: Optional[str] = None
    postcode: Optional[str] = None
    country: Optional[str] = None
    country_code: Optional[str] = None


class OSMGeocodingResult(BaseModel):
    """Geocoding result from OpenStreetMap."""
    
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)
    formatted_address: str
    display_name: str
    accuracy: str = Field(..., regex="^(high|medium|low|unknown)$")
    osm_type: Optional[str] = None
    osm_id: Optional[str] = None
    place_id: Optional[str] = None
    category: Optional[str] = None
    type: Optional[str] = None
    importance: Optional[float] = Field(None, ge=0, le=1)
    address_components: Optional[OSMAddress] = None
    boundingbox: Optional[List[float]] = None
    
    @field_validator('boundingbox')
    @classmethod
    def validate_boundingbox(cls, v):
        """Validate bounding box has 4 coordinates."""
        if v is not None and len(v) != 4:
            raise ValueError("Bounding box must have exactly 4 coordinates")
        return v


class OSMSearchParams(BaseModel):
    """Parameters for OSM search requests."""
    
    query: str = Field(..., min_length=1, max_length=500)
    limit: int = Field(default=1, ge=1, le=50)
    format: str = Field(default="json")
    addressdetails: int = Field(default=1)
    extratags: int = Field(default=0)
    namedetails: int = Field(default=0)
    countrycodes: Optional[str] = Field(default="us")
    viewbox: Optional[str] = None  # left,top,right,bottom
    bounded: int = Field(default=0)
    dedupe: int = Field(default=1)


class OpenStreetMapClient(CachedAPIClient):
    """
    OpenStreetMap/Nominatim API client for geocoding services.
    
    Features:
    - 1 request/second rate limiting with burst capacity
    - Address normalization and validation
    - Reverse geocoding support
    - Bulk geocoding with batch processing
    - Response caching with 30-day TTL
    - Comprehensive error handling
    """
    
    def __init__(
        self,
        base_url: str = "https://nominatim.openstreetmap.org",
        cache_ttl_seconds: int = 2592000,  # 30 days
        **kwargs
    ):
        # Nominatim rate limiting: 1 req/sec with burst of 5
        super().__init__(
            base_url=base_url,
            rate_limit_per_second=1.0,
            burst_capacity=5,
            cache_ttl_seconds=cache_ttl_seconds,
            cache_key_prefix="osm_geocoding",
            timeout=15,  # Lower timeout for OSM
            max_retries=2,  # Fewer retries to respect rate limits
            **kwargs
        )
    
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default headers for OSM requests."""
        return {
            "User-Agent": "ClinicLead-CRM/1.0 (contact@cliniclead.com)",
            "Accept": "application/json",
            "Accept-Language": "en-US,en;q=0.9",
        }
    
    def _get_auth_headers(self) -> Dict[str, str]:
        """OSM doesn't require authentication."""
        return {}
    
    def _normalize_address(self, address: str) -> str:
        """
        Normalize address for better geocoding results.
        
        Args:
            address: Raw address string
            
        Returns:
            Normalized address string
        """
        if not address:
            return ""
        
        # Basic normalization
        normalized = address.strip()
        
        # Remove extra whitespace
        normalized = " ".join(normalized.split())
        
        # Common abbreviations to expand for better matching
        abbreviations = {
            " st ": " street ",
            " st,": " street,",
            " ave ": " avenue ",
            " ave,": " avenue,",
            " blvd ": " boulevard ",
            " blvd,": " boulevard,",
            " rd ": " road ",
            " rd,": " road,",
            " dr ": " drive ",
            " dr,": " drive,",
            " ct ": " court ",
            " ct,": " court,",
            " ln ": " lane ",
            " ln,": " lane,",
            " pkwy ": " parkway ",
            " pkwy,": " parkway,",
        }
        
        normalized_lower = normalized.lower()
        for abbrev, expansion in abbreviations.items():
            normalized_lower = normalized_lower.replace(abbrev, expansion)
        
        # Preserve original case but use normalized structure
        if normalized_lower != normalized.lower():
            # Apply case-preserved version of changes
            words = normalized.split()
            normalized_words = normalized_lower.split()
            if len(words) == len(normalized_words):
                result_words = []
                for orig, norm in zip(words, normalized_words):
                    if orig.lower() != norm:
                        # This word was changed, use the normalized version but preserve case pattern
                        if orig.isupper():
                            result_words.append(norm.upper())
                        elif orig.istitle():
                            result_words.append(norm.title())
                        else:
                            result_words.append(norm)
                    else:
                        result_words.append(orig)
                normalized = " ".join(result_words)
        
        return normalized
    
    def _parse_osm_response(self, osm_data: Dict[str, Any]) -> OSMGeocodingResult:
        """
        Parse OSM response into structured result.
        
        Args:
            osm_data: Raw OSM API response
            
        Returns:
            Structured geocoding result
        """
        # Extract address components
        address_components = None
        if "address" in osm_data:
            address_data = osm_data["address"]
            address_components = OSMAddress(
                house_number=address_data.get("house_number"),
                road=address_data.get("road"),
                neighbourhood=address_data.get("neighbourhood"),
                suburb=address_data.get("suburb"),
                city=address_data.get("city") or address_data.get("town") or address_data.get("village"),
                county=address_data.get("county"),
                state=address_data.get("state"),
                postcode=address_data.get("postcode"),
                country=address_data.get("country"),
                country_code=address_data.get("country_code"),
            )
        
        # Determine accuracy based on OSM metadata
        accuracy = self._determine_accuracy(osm_data)
        
        return OSMGeocodingResult(
            latitude=float(osm_data["lat"]),
            longitude=float(osm_data["lon"]),
            formatted_address=osm_data["display_name"],
            display_name=osm_data["display_name"],
            accuracy=accuracy,
            osm_type=osm_data.get("osm_type"),
            osm_id=str(osm_data.get("osm_id")) if osm_data.get("osm_id") else None,
            place_id=str(osm_data.get("place_id")) if osm_data.get("place_id") else None,
            category=osm_data.get("category"),
            type=osm_data.get("type"),
            importance=osm_data.get("importance"),
            address_components=address_components,
            boundingbox=[float(x) for x in osm_data["boundingbox"]] if "boundingbox" in osm_data else None,
        )
    
    def _determine_accuracy(self, osm_data: Dict[str, Any]) -> str:
        """
        Determine accuracy level from OSM result metadata.
        
        Args:
            osm_data: OSM API response data
            
        Returns:
            Accuracy level (high/medium/low/unknown)
        """
        osm_type = osm_data.get("osm_type", "").lower()
        category = osm_data.get("category", "").lower()
        osm_class = osm_data.get("class", "").lower()
        importance = osm_data.get("importance", 0)
        
        # High accuracy: specific buildings or addresses
        if (
            osm_type == "way" and category in ["building", "amenity"] or
            osm_type == "node" and category in ["amenity", "shop", "office"] or
            importance and importance > 0.7
        ):
            return "high"
        
        # Medium accuracy: streets, neighborhoods
        elif (
            osm_type == "way" and category in ["highway", "place"] or
            osm_type == "relation" and category == "boundary" or
            importance and 0.3 < importance <= 0.7
        ):
            return "medium"
        
        # Low accuracy: cities, regions
        elif (
            category in ["place"] and osm_class in ["city", "town", "village", "county", "state"] or
            importance and importance <= 0.3
        ):
            return "low"
        
        return "unknown"
    
    async def geocode(
        self,
        address: str,
        limit: int = 1,
        country_codes: Optional[str] = "us",
        viewbox: Optional[Tuple[float, float, float, float]] = None,
        use_cache: bool = True,
    ) -> List[OSMGeocodingResult]:
        """
        Geocode an address using OpenStreetMap Nominatim.
        
        Args:
            address: Address string to geocode
            limit: Maximum number of results to return
            country_codes: ISO country codes to restrict search (comma-separated)
            viewbox: Bounding box to prefer results from (left, top, right, bottom)
            use_cache: Whether to use cached results
            
        Returns:
            List of geocoding results
            
        Raises:
            APIError: If geocoding fails
        """
        if not address or not address.strip():
            raise APIError("Address cannot be empty", retryable=False)
        
        # Normalize address
        normalized_address = self._normalize_address(address)
        
        # Build search parameters
        params = OSMSearchParams(
            query=normalized_address,
            limit=min(limit, 50),  # OSM limit
            countrycodes=country_codes,
        )
        
        if viewbox:
            # Convert viewbox tuple to string
            params.viewbox = f"{viewbox[0]},{viewbox[1]},{viewbox[2]},{viewbox[3]}"
            params.bounded = 1
        
        try:
            logger.debug(f"Geocoding address with OSM: {normalized_address}")
            
            response_data = await self.get(
                endpoint="search",
                params=params.model_dump(exclude_none=True),
                use_cache=use_cache,
            )
            
            if not response_data or not isinstance(response_data, list):
                logger.warning(f"No results found for address: {address}")
                return []
            
            results = []
            for item in response_data:
                try:
                    result = self._parse_osm_response(item)
                    results.append(result)
                except Exception as e:
                    logger.warning(f"Failed to parse OSM result: {e}")
                    continue
            
            logger.debug(f"Successfully geocoded address, found {len(results)} results")
            return results
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Geocoding failed: {str(e)}")
    
    async def reverse_geocode(
        self,
        latitude: float,
        longitude: float,
        zoom: int = 18,
        use_cache: bool = True,
    ) -> Optional[OSMGeocodingResult]:
        """
        Reverse geocode coordinates to address.
        
        Args:
            latitude: Latitude coordinate
            longitude: Longitude coordinate  
            zoom: Zoom level (1-18, higher = more detail)
            use_cache: Whether to use cached results
            
        Returns:
            Geocoding result or None if not found
            
        Raises:
            APIError: If reverse geocoding fails
        """
        if not (-90 <= latitude <= 90):
            raise APIError("Invalid latitude", retryable=False)
        if not (-180 <= longitude <= 180):
            raise APIError("Invalid longitude", retryable=False)
        
        params = {
            "lat": latitude,
            "lon": longitude,
            "format": "json",
            "addressdetails": 1,
            "zoom": max(1, min(18, zoom)),
        }
        
        try:
            logger.debug(f"Reverse geocoding coordinates: {latitude}, {longitude}")
            
            response_data = await self.get(
                endpoint="reverse",
                params=params,
                use_cache=use_cache,
            )
            
            if not response_data:
                return None
            
            result = self._parse_osm_response(response_data)
            logger.debug("Successfully reverse geocoded coordinates")
            return result
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Reverse geocoding failed: {str(e)}")
    
    async def bulk_geocode(
        self,
        addresses: List[str],
        batch_size: int = 10,
        delay_between_batches: float = 1.0,
        use_cache: bool = True,
    ) -> List[Tuple[str, List[OSMGeocodingResult]]]:
        """
        Geocode multiple addresses in batches with rate limiting.
        
        Args:
            addresses: List of address strings
            batch_size: Number of addresses per batch
            delay_between_batches: Delay between batches in seconds
            use_cache: Whether to use cached results
            
        Returns:
            List of (address, results) tuples
        """
        if not addresses:
            return []
        
        logger.info(f"Starting bulk geocoding of {len(addresses)} addresses")
        
        results = []
        
        for i in range(0, len(addresses), batch_size):
            batch = addresses[i:i + batch_size]
            batch_results = []
            
            for address in batch:
                try:
                    geocode_results = await self.geocode(address, use_cache=use_cache)
                    batch_results.append((address, geocode_results))
                except Exception as e:
                    logger.error(f"Failed to geocode address '{address}': {e}")
                    batch_results.append((address, []))
            
            results.extend(batch_results)
            
            # Delay between batches to respect rate limits
            if i + batch_size < len(addresses):
                await asyncio.sleep(delay_between_batches)
        
        logger.info(f"Completed bulk geocoding, processed {len(results)} addresses")
        return results
    
    async def search_places(
        self,
        query: str,
        category: Optional[str] = None,
        limit: int = 10,
        country_codes: Optional[str] = "us",
        use_cache: bool = True,
    ) -> List[OSMGeocodingResult]:
        """
        Search for places by name and category.
        
        Args:
            query: Search query
            category: OSM category to filter by (e.g., "amenity", "shop")
            limit: Maximum number of results
            country_codes: ISO country codes to restrict search
            use_cache: Whether to use cached results
            
        Returns:
            List of place results
        """
        search_query = query
        if category:
            search_query = f"[{category}]{query}"
        
        params = OSMSearchParams(
            query=search_query,
            limit=min(limit, 50),
            countrycodes=country_codes,
            extratags=1,  # Include extra tags for places
        )
        
        try:
            response_data = await self.get(
                endpoint="search",
                params=params.model_dump(exclude_none=True),
                use_cache=use_cache,
            )
            
            if not response_data or not isinstance(response_data, list):
                return []
            
            results = []
            for item in response_data:
                try:
                    result = self._parse_osm_response(item)
                    results.append(result)
                except Exception as e:
                    logger.warning(f"Failed to parse place result: {e}")
                    continue
            
            return results
        
        except Exception as e:
            raise APIError(f"Place search failed: {str(e)}")
    
    def validate_coordinates(self, latitude: float, longitude: float) -> bool:
        """
        Validate latitude/longitude coordinates.
        
        Args:
            latitude: Latitude value
            longitude: Longitude value
            
        Returns:
            True if coordinates are valid for geocoding
        """
        # Basic coordinate validation
        if not (-90 <= latitude <= 90):
            return False
        
        if not (-180 <= longitude <= 180):
            return False
        
        # Check for obviously invalid coordinates (0,0)
        if abs(latitude) < 0.001 and abs(longitude) < 0.001:
            return False
        
        # For US-focused application, warn about coordinates outside North America
        if not (15 <= latitude <= 75 and -175 <= longitude <= -50):
            logger.warning(f"Coordinates outside expected US range: {latitude}, {longitude}")
        
        return True