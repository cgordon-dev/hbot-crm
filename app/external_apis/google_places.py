"""
Google Places API Client

Provides enhanced location and business data using Google Places API (New) with
advanced rate limiting, quota management, and comprehensive place information.
"""

import base64
from enum import Enum
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, Field, field_validator

from .base import CachedAPIClient, APIError, RateLimitError
from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class GooglePlaceType(str, Enum):
    """Google Places API place types relevant to medical businesses."""
    
    # Medical facilities
    HOSPITAL = "hospital"
    DENTIST = "dentist"
    DOCTOR = "doctor"
    PHYSIOTHERAPIST = "physiotherapist"
    PHARMACY = "pharmacy"
    VETERINARY_CARE = "veterinary_care"
    
    # General business
    ESTABLISHMENT = "establishment"
    HEALTH = "health"
    POINT_OF_INTEREST = "point_of_interest"
    
    # Location types
    STREET_ADDRESS = "street_address"
    ROUTE = "route"
    INTERSECTION = "intersection"
    POLITICAL = "political"
    COUNTRY = "country"
    ADMINISTRATIVE_AREA_LEVEL_1 = "administrative_area_level_1"
    ADMINISTRATIVE_AREA_LEVEL_2 = "administrative_area_level_2"
    LOCALITY = "locality"
    SUBLOCALITY = "sublocality"
    NEIGHBORHOOD = "neighborhood"
    PREMISE = "premise"
    SUBPREMISE = "subpremise"
    POSTAL_CODE = "postal_code"


class GoogleGeometry(BaseModel):
    """Google Places geometry information."""
    
    location: Dict[str, float]  # lat, lng
    location_type: Optional[str] = None
    viewport: Optional[Dict[str, Any]] = None
    bounds: Optional[Dict[str, Any]] = None


class GoogleAddressComponent(BaseModel):
    """Google Places address component."""
    
    long_name: str
    short_name: str
    types: List[str]


class GooglePhoto(BaseModel):
    """Google Places photo reference."""
    
    height: int
    width: int
    photo_reference: str
    html_attributions: List[str] = Field(default_factory=list)


class GoogleOpeningHours(BaseModel):
    """Google Places opening hours."""
    
    open_now: bool
    periods: List[Dict[str, Any]] = Field(default_factory=list)
    weekday_text: List[str] = Field(default_factory=list)


class GooglePlusCode(BaseModel):
    """Google Plus Code (Open Location Code)."""
    
    global_code: str
    compound_code: Optional[str] = None


class GooglePlace(BaseModel):
    """Google Places result."""
    
    place_id: str
    name: Optional[str] = None
    formatted_address: Optional[str] = None
    geometry: Optional[GoogleGeometry] = None
    types: List[str] = Field(default_factory=list)
    address_components: List[GoogleAddressComponent] = Field(default_factory=list)
    
    # Business details
    business_status: Optional[str] = None
    formatted_phone_number: Optional[str] = None
    international_phone_number: Optional[str] = None
    opening_hours: Optional[GoogleOpeningHours] = None
    photos: List[GooglePhoto] = Field(default_factory=list)
    price_level: Optional[int] = Field(None, ge=0, le=4)
    rating: Optional[float] = Field(None, ge=1, le=5)
    user_ratings_total: Optional[int] = Field(None, ge=0)
    website: Optional[str] = None
    url: Optional[str] = None
    utc_offset: Optional[int] = None
    vicinity: Optional[str] = None
    
    # Additional details
    plus_code: Optional[GooglePlusCode] = None
    compound_code: Optional[str] = None
    global_code: Optional[str] = None
    
    # Reviews (from Place Details)
    reviews: List[Dict[str, Any]] = Field(default_factory=list)
    
    # Geocoding specific
    partial_match: Optional[bool] = None
    
    @field_validator('rating')
    @classmethod
    def validate_rating(cls, v):
        """Validate rating is within Google's range."""
        if v is not None and not (1 <= v <= 5):
            raise ValueError("Rating must be between 1 and 5")
        return v
    
    @property
    def latitude(self) -> Optional[float]:
        """Get latitude from geometry."""
        if self.geometry and self.geometry.location:
            return self.geometry.location.get("lat")
        return None
    
    @property
    def longitude(self) -> Optional[float]:
        """Get longitude from geometry."""
        if self.geometry and self.geometry.location:
            return self.geometry.location.get("lng")
        return None


class GooglePlacesSearchResult(BaseModel):
    """Google Places search results."""
    
    results: List[GooglePlace]
    status: str
    next_page_token: Optional[str] = None
    html_attributions: List[str] = Field(default_factory=list)
    error_message: Optional[str] = None


class PricingTier(str, Enum):
    """Google Places API pricing tiers."""
    
    BASIC = "basic"          # $2.00 per 1000 requests
    CONTACT = "contact"      # $3.00 per 1000 requests  
    ATMOSPHERE = "atmosphere" # $5.00 per 1000 requests


class GooglePlacesClient(CachedAPIClient):
    """
    Google Places API (New) client for enhanced location data.
    
    Features:
    - Configurable pricing tier rate limiting
    - Place search (nearby, text, find place)
    - Place details with comprehensive information
    - Place photos retrieval
    - Autocomplete for address validation
    - Response caching with 24-hour TTL
    - Quota management and monitoring
    """
    
    # Pricing tier limits (requests per day)
    PRICING_LIMITS = {
        PricingTier.BASIC: 100000,      # Basic tier
        PricingTier.CONTACT: 100000,    # Contact tier
        PricingTier.ATMOSPHERE: 100000, # Atmosphere tier
    }
    
    # Rate limits (requests per second)
    RATE_LIMITS = {
        PricingTier.BASIC: 50,          # 50 QPS
        PricingTier.CONTACT: 50,        # 50 QPS
        PricingTier.ATMOSPHERE: 50,     # 50 QPS
    }
    
    def __init__(
        self,
        api_key: Optional[str] = None,
        pricing_tier: PricingTier = PricingTier.BASIC,
        base_url: str = "https://maps.googleapis.com/maps/api",
        cache_ttl_seconds: int = 86400,  # 24 hours
        **kwargs
    ):
        # Get API key from settings if not provided
        settings = get_settings()
        self.api_key = api_key or settings.GOOGLE_PLACES_API_KEY
        
        if not self.api_key:
            raise APIError("Google Places API key is required", retryable=False)
        
        self.pricing_tier = pricing_tier
        
        # Configure rate limiting based on pricing tier
        daily_limit = self.PRICING_LIMITS[pricing_tier]
        rate_limit = self.RATE_LIMITS[pricing_tier]
        
        super().__init__(
            base_url=base_url,
            rate_limit_per_second=rate_limit,
            burst_capacity=min(rate_limit * 2, 100),  # Allow 2x burst up to 100
            daily_limit=daily_limit,
            cache_ttl_seconds=cache_ttl_seconds,
            cache_key_prefix="google_places",
            timeout=30,
            max_retries=3,
            **kwargs
        )
    
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default headers for Google Places requests."""
        return {
            "User-Agent": "ClinicLead-CRM/1.0",
            "Accept": "application/json",
        }
    
    def _get_auth_headers(self) -> Dict[str, str]:
        """Google Places uses API key in query parameters."""
        return {}
    
    def _add_api_key(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Add API key to request parameters."""
        params = params.copy()
        params["key"] = self.api_key
        return params
    
    async def _handle_response(self, response) -> Dict[str, Any]:
        """Handle Google Places specific response errors."""
        # Check for quota exceeded
        if response.status_code == 403:
            response_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_message = response_data.get("error_message", "")
            
            if "quota" in error_message.lower() or "billing" in error_message.lower():
                raise RateLimitError(retry_after=3600, daily_limit_reached=True)
        
        response_data = await super()._handle_response(response)
        
        # Check Google Places API status
        if isinstance(response_data, dict):
            status = response_data.get("status")
            if status and status != "OK":
                error_message = response_data.get("error_message", f"Google Places API error: {status}")
                
                # Handle specific statuses
                if status == "OVER_QUERY_LIMIT":
                    raise RateLimitError(retry_after=3600, daily_limit_reached=True)
                elif status in ["REQUEST_DENIED", "INVALID_REQUEST"]:
                    raise APIError(error_message, retryable=False)
                elif status in ["UNKNOWN_ERROR", "ZERO_RESULTS"]:
                    # ZERO_RESULTS is not an error, just empty results
                    if status != "ZERO_RESULTS":
                        raise APIError(error_message, retryable=True)
        
        return response_data
    
    def _parse_place(self, place_data: Dict[str, Any]) -> GooglePlace:
        """
        Parse Google Places data into structured model.
        
        Args:
            place_data: Raw Google Places data
            
        Returns:
            Structured place information
        """
        # Parse geometry
        geometry = None
        if "geometry" in place_data:
            geom_data = place_data["geometry"]
            geometry = GoogleGeometry(
                location=geom_data.get("location", {}),
                location_type=geom_data.get("location_type"),
                viewport=geom_data.get("viewport"),
                bounds=geom_data.get("bounds"),
            )
        
        # Parse address components
        address_components = []
        for comp_data in place_data.get("address_components", []):
            address_components.append(GoogleAddressComponent(
                long_name=comp_data["long_name"],
                short_name=comp_data["short_name"],
                types=comp_data["types"],
            ))
        
        # Parse photos
        photos = []
        for photo_data in place_data.get("photos", []):
            photos.append(GooglePhoto(
                height=photo_data["height"],
                width=photo_data["width"],
                photo_reference=photo_data["photo_reference"],
                html_attributions=photo_data.get("html_attributions", []),
            ))
        
        # Parse opening hours
        opening_hours = None
        if "opening_hours" in place_data:
            hours_data = place_data["opening_hours"]
            opening_hours = GoogleOpeningHours(
                open_now=hours_data.get("open_now", False),
                periods=hours_data.get("periods", []),
                weekday_text=hours_data.get("weekday_text", []),
            )
        
        # Parse plus code
        plus_code = None
        if "plus_code" in place_data:
            plus_data = place_data["plus_code"]
            plus_code = GooglePlusCode(
                global_code=plus_data["global_code"],
                compound_code=plus_data.get("compound_code"),
            )
        
        return GooglePlace(
            place_id=place_data["place_id"],
            name=place_data.get("name"),
            formatted_address=place_data.get("formatted_address"),
            geometry=geometry,
            types=place_data.get("types", []),
            address_components=address_components,
            business_status=place_data.get("business_status"),
            formatted_phone_number=place_data.get("formatted_phone_number"),
            international_phone_number=place_data.get("international_phone_number"),
            opening_hours=opening_hours,
            photos=photos,
            price_level=place_data.get("price_level"),
            rating=place_data.get("rating"),
            user_ratings_total=place_data.get("user_ratings_total"),
            website=place_data.get("website"),
            url=place_data.get("url"),
            utc_offset=place_data.get("utc_offset"),
            vicinity=place_data.get("vicinity"),
            plus_code=plus_code,
            reviews=place_data.get("reviews", []),
            partial_match=place_data.get("partial_match"),
        )
    
    async def geocode(
        self,
        address: str,
        region: Optional[str] = "us",
        bounds: Optional[Dict[str, float]] = None,
        language: str = "en",
        use_cache: bool = True,
    ) -> List[GooglePlace]:
        """
        Geocode an address using Google Geocoding API.
        
        Args:
            address: Address to geocode
            region: Region bias (country code)
            bounds: Bounding box to bias results
            language: Language for results
            use_cache: Whether to use cached results
            
        Returns:
            List of geocoding results
            
        Raises:
            APIError: If geocoding fails
        """
        if not address or not address.strip():
            raise APIError("Address cannot be empty", retryable=False)
        
        params = {
            "address": address.strip(),
            "language": language,
        }
        
        if region:
            params["region"] = region
        
        if bounds:
            # Format: southwest_lat,southwest_lng|northeast_lat,northeast_lng
            params["bounds"] = f"{bounds['southwest_lat']},{bounds['southwest_lng']}|{bounds['northeast_lat']},{bounds['northeast_lng']}"
        
        params = self._add_api_key(params)
        
        try:
            logger.debug(f"Geocoding address with Google: {address}")
            
            response_data = await self.get(
                endpoint="geocode/json",
                params=params,
                use_cache=use_cache,
            )
            
            results = []
            for result_data in response_data.get("results", []):
                try:
                    place = self._parse_place(result_data)
                    results.append(place)
                except Exception as e:
                    logger.warning(f"Failed to parse Google geocoding result: {e}")
                    continue
            
            logger.debug(f"Geocoded address, found {len(results)} results")
            return results
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Google geocoding failed: {str(e)}")
    
    async def reverse_geocode(
        self,
        latitude: float,
        longitude: float,
        result_type: Optional[List[str]] = None,
        location_type: Optional[List[str]] = None,
        language: str = "en",
        use_cache: bool = True,
    ) -> List[GooglePlace]:
        """
        Reverse geocode coordinates to address.
        
        Args:
            latitude: Latitude coordinate
            longitude: Longitude coordinate
            result_type: Filter by result types
            location_type: Filter by location types
            language: Language for results
            use_cache: Whether to use cached results
            
        Returns:
            List of reverse geocoding results
        """
        if not (-90 <= latitude <= 90):
            raise APIError("Invalid latitude", retryable=False)
        if not (-180 <= longitude <= 180):
            raise APIError("Invalid longitude", retryable=False)
        
        params = {
            "latlng": f"{latitude},{longitude}",
            "language": language,
        }
        
        if result_type:
            params["result_type"] = "|".join(result_type)
        
        if location_type:
            params["location_type"] = "|".join(location_type)
        
        params = self._add_api_key(params)
        
        try:
            logger.debug(f"Reverse geocoding coordinates: {latitude}, {longitude}")
            
            response_data = await self.get(
                endpoint="geocode/json",
                params=params,
                use_cache=use_cache,
            )
            
            results = []
            for result_data in response_data.get("results", []):
                try:
                    place = self._parse_place(result_data)
                    results.append(place)
                except Exception as e:
                    logger.warning(f"Failed to parse Google reverse geocoding result: {e}")
                    continue
            
            logger.debug(f"Reverse geocoded coordinates, found {len(results)} results")
            return results
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Google reverse geocoding failed: {str(e)}")
    
    async def nearby_search(
        self,
        latitude: float,
        longitude: float,
        radius: int = 1500,
        place_type: Optional[str] = None,
        keyword: Optional[str] = None,
        min_price: Optional[int] = None,
        max_price: Optional[int] = None,
        open_now: Optional[bool] = None,
        language: str = "en",
        page_token: Optional[str] = None,
        use_cache: bool = True,
    ) -> GooglePlacesSearchResult:
        """
        Search for nearby places.
        
        Args:
            latitude: Center latitude
            longitude: Center longitude
            radius: Search radius in meters (max 50000)
            place_type: Type of place to search for
            keyword: Keyword to match against place names
            min_price: Minimum price level (0-4)
            max_price: Maximum price level (0-4)
            open_now: Filter for places open now
            language: Language for results
            page_token: Token for next page of results
            use_cache: Whether to use cached results
            
        Returns:
            Search results with places
        """
        if not (-90 <= latitude <= 90):
            raise APIError("Invalid latitude", retryable=False)
        if not (-180 <= longitude <= 180):
            raise APIError("Invalid longitude", retryable=False)
        
        params = {
            "location": f"{latitude},{longitude}",
            "radius": min(radius, 50000),  # Google's max radius
            "language": language,
        }
        
        if place_type:
            params["type"] = place_type
        
        if keyword:
            params["keyword"] = keyword
        
        if min_price is not None:
            params["minprice"] = max(0, min(4, min_price))
        
        if max_price is not None:
            params["maxprice"] = max(0, min(4, max_price))
        
        if open_now is not None:
            params["opennow"] = str(open_now).lower()
        
        if page_token:
            params["pagetoken"] = page_token
        
        params = self._add_api_key(params)
        
        try:
            logger.debug(f"Searching nearby places at {latitude}, {longitude}")
            
            response_data = await self.get(
                endpoint="place/nearbysearch/json",
                params=params,
                use_cache=use_cache,
            )
            
            # Parse results
            places = []
            for result_data in response_data.get("results", []):
                try:
                    place = self._parse_place(result_data)
                    places.append(place)
                except Exception as e:
                    logger.warning(f"Failed to parse Google Places result: {e}")
                    continue
            
            result = GooglePlacesSearchResult(
                results=places,
                status=response_data.get("status", "OK"),
                next_page_token=response_data.get("next_page_token"),
                html_attributions=response_data.get("html_attributions", []),
                error_message=response_data.get("error_message"),
            )
            
            logger.debug(f"Found {len(places)} nearby places")
            return result
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Google nearby search failed: {str(e)}")
    
    async def text_search(
        self,
        query: str,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: Optional[int] = None,
        place_type: Optional[str] = None,
        min_price: Optional[int] = None,
        max_price: Optional[int] = None,
        open_now: Optional[bool] = None,
        language: str = "en",
        region: Optional[str] = "us",
        page_token: Optional[str] = None,
        use_cache: bool = True,
    ) -> GooglePlacesSearchResult:
        """
        Search for places using text query.
        
        Args:
            query: Text search query
            location: Location bias (address or lat,lng)
            latitude: Location bias latitude
            longitude: Location bias longitude
            radius: Search radius in meters
            place_type: Type of place to search for
            min_price: Minimum price level (0-4)
            max_price: Maximum price level (0-4)
            open_now: Filter for places open now
            language: Language for results
            region: Region bias
            page_token: Token for next page of results
            use_cache: Whether to use cached results
            
        Returns:
            Search results with places
        """
        if not query or not query.strip():
            raise APIError("Search query cannot be empty", retryable=False)
        
        params = {
            "query": query.strip(),
            "language": language,
        }
        
        if region:
            params["region"] = region
        
        # Set location bias
        if location:
            params["location"] = location
        elif latitude is not None and longitude is not None:
            params["location"] = f"{latitude},{longitude}"
        
        if radius:
            params["radius"] = min(radius, 50000)
        
        if place_type:
            params["type"] = place_type
        
        if min_price is not None:
            params["minprice"] = max(0, min(4, min_price))
        
        if max_price is not None:
            params["maxprice"] = max(0, min(4, max_price))
        
        if open_now is not None:
            params["opennow"] = str(open_now).lower()
        
        if page_token:
            params["pagetoken"] = page_token
        
        params = self._add_api_key(params)
        
        try:
            logger.debug(f"Text search for places: {query}")
            
            response_data = await self.get(
                endpoint="place/textsearch/json",
                params=params,
                use_cache=use_cache,
            )
            
            # Parse results
            places = []
            for result_data in response_data.get("results", []):
                try:
                    place = self._parse_place(result_data)
                    places.append(place)
                except Exception as e:
                    logger.warning(f"Failed to parse Google Places text search result: {e}")
                    continue
            
            result = GooglePlacesSearchResult(
                results=places,
                status=response_data.get("status", "OK"),
                next_page_token=response_data.get("next_page_token"),
                html_attributions=response_data.get("html_attributions", []),
                error_message=response_data.get("error_message"),
            )
            
            logger.debug(f"Found {len(places)} places from text search")
            return result
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Google text search failed: {str(e)}")
    
    async def get_place_details(
        self,
        place_id: str,
        fields: Optional[List[str]] = None,
        language: str = "en",
        region: Optional[str] = "us",
        use_cache: bool = True,
    ) -> GooglePlace:
        """
        Get detailed information about a place.
        
        Args:
            place_id: Google place ID
            fields: Specific fields to request (for cost optimization)
            language: Language for results
            region: Region bias
            use_cache: Whether to use cached results
            
        Returns:
            Detailed place information
        """
        if not place_id:
            raise APIError("Place ID is required", retryable=False)
        
        params = {
            "place_id": place_id,
            "language": language,
        }
        
        if region:
            params["region"] = region
        
        if fields:
            # Optimize costs by requesting only needed fields
            params["fields"] = ",".join(fields)
        else:
            # Request comprehensive fields
            params["fields"] = ",".join([
                "place_id", "name", "formatted_address", "geometry",
                "types", "address_components", "business_status",
                "formatted_phone_number", "international_phone_number",
                "opening_hours", "photos", "price_level", "rating",
                "user_ratings_total", "website", "url", "utc_offset",
                "vicinity", "plus_code", "reviews"
            ])
        
        params = self._add_api_key(params)
        
        try:
            logger.debug(f"Getting place details for: {place_id}")
            
            response_data = await self.get(
                endpoint="place/details/json",
                params=params,
                use_cache=use_cache,
            )
            
            result_data = response_data.get("result", {})
            if not result_data:
                raise APIError("No place data returned", retryable=False)
            
            place = self._parse_place(result_data)
            logger.debug(f"Retrieved place details for: {place.name}")
            return place
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Failed to get place details: {str(e)}")
    
    async def get_place_photo(
        self,
        photo_reference: str,
        max_width: Optional[int] = None,
        max_height: Optional[int] = None,
    ) -> bytes:
        """
        Get place photo data.
        
        Args:
            photo_reference: Photo reference from place data
            max_width: Maximum photo width
            max_height: Maximum photo height
            
        Returns:
            Photo data as bytes
        """
        if not photo_reference:
            raise APIError("Photo reference is required", retryable=False)
        
        params = {
            "photoreference": photo_reference,
        }
        
        if max_width:
            params["maxwidth"] = min(max_width, 1600)  # Google's max
        elif max_height:
            params["maxheight"] = min(max_height, 1600)  # Google's max
        else:
            params["maxwidth"] = 400  # Default size
        
        params = self._add_api_key(params)
        
        try:
            # Photos are not cached as they are binary data
            async with self.get_client() as client:
                response = await client.get(
                    f"{self.base_url}/place/photo",
                    params=params,
                )
                
                if not response.is_success:
                    raise APIError(f"Photo request failed: HTTP {response.status_code}")
                
                return response.content
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Failed to get place photo: {str(e)}")
    
    async def autocomplete(
        self,
        input_text: str,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: Optional[int] = None,
        types: Optional[str] = None,
        components: Optional[str] = None,
        language: str = "en",
        use_cache: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        Get place autocomplete predictions.
        
        Args:
            input_text: Text input for autocomplete
            location: Location bias (lat,lng)
            latitude: Location bias latitude
            longitude: Location bias longitude
            radius: Radius for location bias
            types: Types of places to return
            components: Country restriction
            language: Language for results
            use_cache: Whether to use cached results
            
        Returns:
            List of autocomplete predictions
        """
        if not input_text or len(input_text.strip()) < 2:
            raise APIError("Input text must be at least 2 characters", retryable=False)
        
        params = {
            "input": input_text.strip(),
            "language": language,
        }
        
        # Set location bias
        if location:
            params["location"] = location
        elif latitude is not None and longitude is not None:
            params["location"] = f"{latitude},{longitude}"
        
        if radius:
            params["radius"] = radius
        
        if types:
            params["types"] = types
        
        if components:
            params["components"] = components
        
        params = self._add_api_key(params)
        
        try:
            response_data = await self.get(
                endpoint="place/autocomplete/json",
                params=params,
                use_cache=use_cache,
            )
            
            return response_data.get("predictions", [])
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Autocomplete failed: {str(e)}")
    
    def get_medical_types(self) -> List[str]:
        """Get list of medical-related Google place types."""
        return [
            GooglePlaceType.HOSPITAL.value,
            GooglePlaceType.DENTIST.value,
            GooglePlaceType.DOCTOR.value,
            GooglePlaceType.PHYSIOTHERAPIST.value,
            GooglePlaceType.PHARMACY.value,
            GooglePlaceType.VETERINARY_CARE.value,
            GooglePlaceType.HEALTH.value,
        ]