"""
Yelp Fusion API Client

Provides business information and reviews using Yelp Fusion API v3 with
OAuth 2.0 authentication, 5000 requests/day rate limiting, and medical business filtering.
"""

import math
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, Field, field_validator

from .base import CachedAPIClient, APIError, RateLimitError
from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class YelpCoordinates(BaseModel):
    """Yelp business coordinates."""
    
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)


class YelpLocation(BaseModel):
    """Yelp business location information."""
    
    address1: Optional[str] = None
    address2: Optional[str] = None
    address3: Optional[str] = None
    city: Optional[str] = None
    zip_code: Optional[str] = None
    country: Optional[str] = None
    state: Optional[str] = None
    display_address: List[str] = Field(default_factory=list)
    cross_streets: Optional[str] = None


class YelpCategory(BaseModel):
    """Yelp business category."""
    
    alias: str
    title: str


class YelpHours(BaseModel):
    """Yelp business hours."""
    
    open: List[Dict[str, Any]] = Field(default_factory=list)
    hours_type: str = "REGULAR"
    is_open_now: Optional[bool] = None


class YelpBusiness(BaseModel):
    """Yelp business information."""
    
    id: str
    alias: str
    name: str
    image_url: Optional[str] = None
    is_closed: bool = False
    url: str
    review_count: int = Field(ge=0)
    categories: List[YelpCategory] = Field(default_factory=list)
    rating: float = Field(ge=0, le=5)
    coordinates: YelpCoordinates
    transactions: List[str] = Field(default_factory=list)
    price: Optional[str] = None
    location: YelpLocation
    phone: Optional[str] = None
    display_phone: Optional[str] = None
    distance: Optional[float] = None
    hours: Optional[List[YelpHours]] = None
    
    # Business details (from business details endpoint)
    photos: List[str] = Field(default_factory=list)
    is_claimed: Optional[bool] = None
    date_opened: Optional[str] = None
    date_closed: Optional[str] = None
    attributes: Dict[str, Any] = Field(default_factory=dict)
    messaging: Optional[Dict[str, Any]] = None
    special_hours: Optional[List[Dict[str, Any]]] = None


class YelpReview(BaseModel):
    """Yelp review information."""
    
    id: str
    url: str
    text: str
    rating: int = Field(ge=1, le=5)
    time_created: str
    user: Dict[str, Any]


class YelpBusinessSearchParams(BaseModel):
    """Parameters for Yelp business search."""
    
    # Location parameters (one required)
    term: Optional[str] = None
    location: Optional[str] = None
    latitude: Optional[float] = Field(None, ge=-90, le=90)
    longitude: Optional[float] = Field(None, ge=-180, le=180)
    
    # Search parameters
    radius: Optional[int] = Field(None, ge=1, le=40000)  # meters
    categories: Optional[str] = None  # comma-separated category aliases
    locale: Optional[str] = "en_US"
    limit: int = Field(default=20, ge=1, le=50)
    offset: int = Field(default=0, ge=0)
    sort_by: str = Field(default="best_match")  # best_match, rating, review_count, distance
    price: Optional[str] = None  # 1,2,3,4 (comma-separated)
    open_now: Optional[bool] = None
    open_at: Optional[int] = None  # Unix timestamp
    attributes: Optional[str] = None  # comma-separated attributes
    
    @field_validator('sort_by')
    @classmethod
    def validate_sort_by(cls, v):
        """Validate sort_by parameter."""
        valid_sorts = ["best_match", "rating", "review_count", "distance"]
        if v not in valid_sorts:
            raise ValueError(f"sort_by must be one of: {', '.join(valid_sorts)}")
        return v
    
    @field_validator('price')
    @classmethod
    def validate_price(cls, v):
        """Validate price parameter."""
        if v is not None:
            prices = v.split(',')
            for price in prices:
                if price not in ['1', '2', '3', '4']:
                    raise ValueError("price must contain only values 1,2,3,4")
        return v


class YelpSearchResult(BaseModel):
    """Yelp search results."""
    
    businesses: List[YelpBusiness]
    total: int
    region: Dict[str, Any] = Field(default_factory=dict)


class YelpAPIClient(CachedAPIClient):
    """
    Yelp Fusion API v3 client for business information.
    
    Features:
    - OAuth 2.0 API key authentication
    - 5000 requests/day rate limiting (208 requests/hour)
    - Business search with location and category filtering
    - Business details and reviews retrieval
    - Medical business category filtering
    - Response caching with 7-day TTL
    - Comprehensive error handling
    """
    
    # Medical-related Yelp categories
    MEDICAL_CATEGORIES = {
        "doctors", "dentists", "optometrists", "podiatrists", "psychiatrists",
        "psychologists", "chiropractors", "physicaltherapy", "acupuncture",
        "massage", "nutritionists", "dietitians", "speech_therapists",
        "occupationaltherapy", "respiratorytherapy", "hyperbaricoxygen",
        "medicalsupplies", "medicalcenters", "hospitals", "urgentcare",
        "walkinclinics", "emergencyrooms", "rehabilitation_center",
        "addictionmedicine", "alternativemedicine", "homeopathic",
        "naturopathic", "traditional_chinese_medicine", "ayurveda"
    }
    
    def __init__(
        self,
        api_key: Optional[str] = None,
        base_url: str = "https://api.yelp.com/v3",
        cache_ttl_seconds: int = 604800,  # 7 days
        **kwargs
    ):
        # Get API key from settings if not provided
        settings = get_settings()
        self.api_key = api_key or settings.YELP_API_KEY
        
        if not self.api_key:
            raise APIError("Yelp API key is required", retryable=False)
        
        # Yelp rate limiting: 5000 requests/day = ~208/hour = ~3.5/minute
        super().__init__(
            base_url=base_url,
            rate_limit_per_second=208/3600,  # ~0.058 requests/second
            burst_capacity=10,  # Allow small bursts
            daily_limit=5000,
            cache_ttl_seconds=cache_ttl_seconds,
            cache_key_prefix="yelp_api",
            timeout=20,
            max_retries=3,
            **kwargs
        )
    
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default headers for Yelp requests."""
        return {
            "User-Agent": "ClinicLead-CRM/1.0",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
    
    def _get_auth_headers(self) -> Dict[str, str]:
        """Get Yelp API authentication headers."""
        return {
            "Authorization": f"Bearer {self.api_key}",
        }
    
    def _parse_business(self, business_data: Dict[str, Any]) -> YelpBusiness:
        """
        Parse Yelp business data into structured model.
        
        Args:
            business_data: Raw Yelp business data
            
        Returns:
            Structured business information
        """
        # Parse coordinates
        coords_data = business_data.get("coordinates", {})
        coordinates = YelpCoordinates(
            latitude=coords_data.get("latitude", 0),
            longitude=coords_data.get("longitude", 0),
        )
        
        # Parse location
        location_data = business_data.get("location", {})
        location = YelpLocation(
            address1=location_data.get("address1"),
            address2=location_data.get("address2"),
            address3=location_data.get("address3"),
            city=location_data.get("city"),
            zip_code=location_data.get("zip_code"),
            country=location_data.get("country"),
            state=location_data.get("state"),
            display_address=location_data.get("display_address", []),
            cross_streets=location_data.get("cross_streets"),
        )
        
        # Parse categories
        categories = []
        for cat_data in business_data.get("categories", []):
            categories.append(YelpCategory(
                alias=cat_data.get("alias", ""),
                title=cat_data.get("title", ""),
            ))
        
        # Parse hours if available
        hours = None
        if "hours" in business_data and business_data["hours"]:
            hours = []
            for hour_data in business_data["hours"]:
                hours.append(YelpHours(
                    open=hour_data.get("open", []),
                    hours_type=hour_data.get("hours_type", "REGULAR"),
                    is_open_now=hour_data.get("is_open_now"),
                ))
        
        return YelpBusiness(
            id=business_data["id"],
            alias=business_data["alias"],
            name=business_data["name"],
            image_url=business_data.get("image_url"),
            is_closed=business_data.get("is_closed", False),
            url=business_data["url"],
            review_count=business_data.get("review_count", 0),
            categories=categories,
            rating=business_data.get("rating", 0),
            coordinates=coordinates,
            transactions=business_data.get("transactions", []),
            price=business_data.get("price"),
            location=location,
            phone=business_data.get("phone"),
            display_phone=business_data.get("display_phone"),
            distance=business_data.get("distance"),
            hours=hours,
            # Extended details
            photos=business_data.get("photos", []),
            is_claimed=business_data.get("is_claimed"),
            date_opened=business_data.get("date_opened"),
            date_closed=business_data.get("date_closed"),
            attributes=business_data.get("attributes", {}),
            messaging=business_data.get("messaging"),
            special_hours=business_data.get("special_hours"),
        )
    
    async def _handle_response(self, response) -> Dict[str, Any]:
        """Handle Yelp-specific response errors."""
        # Check for Yelp-specific rate limiting
        if response.status_code == 429:
            # Yelp doesn't provide Retry-After header, use default
            raise RateLimitError(retry_after=3600)  # Wait 1 hour
        
        # Handle quota exceeded (daily limit)
        if response.status_code == 403:
            response_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_code = response_data.get("error", {}).get("code")
            if error_code == "QUOTA_EXCEEDED":
                # Calculate time until next day
                now = datetime.now()
                tomorrow = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
                retry_after = int((tomorrow - now).total_seconds())
                raise RateLimitError(retry_after=retry_after, daily_limit_reached=True)
        
        return await super()._handle_response(response)
    
    async def search_businesses(
        self,
        term: Optional[str] = None,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: Optional[int] = None,
        categories: Optional[Union[str, List[str]]] = None,
        limit: int = 20,
        offset: int = 0,
        sort_by: str = "best_match",
        price: Optional[Union[str, List[int]]] = None,
        open_now: Optional[bool] = None,
        medical_only: bool = False,
        use_cache: bool = True,
    ) -> YelpSearchResult:
        """
        Search for businesses on Yelp.
        
        Args:
            term: Search term (e.g., "hyperbaric oxygen therapy")
            location: Location to search in (address, city, state, zip)
            latitude: Latitude for location-based search
            longitude: Longitude for location-based search
            radius: Search radius in meters (max 40000)
            categories: Category aliases to filter by
            limit: Number of results to return (max 50)
            offset: Offset for pagination
            sort_by: Sort order (best_match, rating, review_count, distance)
            price: Price levels (1,2,3,4 or list of integers)
            open_now: Filter for businesses open now
            medical_only: Filter for medical categories only
            use_cache: Whether to use cached results
            
        Returns:
            Search results with businesses
            
        Raises:
            APIError: If search fails
        """
        # Validate location parameters
        if not any([location, (latitude and longitude)]):
            raise APIError("Either location or coordinates must be provided", retryable=False)
        
        # Prepare categories
        category_list = []
        if categories:
            if isinstance(categories, str):
                category_list = [c.strip() for c in categories.split(",")]
            else:
                category_list = categories
        
        # Add medical filter if requested
        if medical_only:
            medical_cats = list(self.MEDICAL_CATEGORIES)
            if category_list:
                # Intersect with medical categories
                category_list = [cat for cat in category_list if cat in medical_cats]
            else:
                category_list = medical_cats
        
        # Prepare price parameter
        price_str = None
        if price:
            if isinstance(price, list):
                price_str = ",".join(str(p) for p in price)
            else:
                price_str = price
        
        # Build search parameters
        params = YelpBusinessSearchParams(
            term=term,
            location=location,
            latitude=latitude,
            longitude=longitude,
            radius=radius,
            categories=",".join(category_list) if category_list else None,
            limit=min(limit, 50),
            offset=offset,
            sort_by=sort_by,
            price=price_str,
            open_now=open_now,
        )
        
        try:
            logger.debug(f"Searching Yelp businesses with term: {term}, location: {location}")
            
            response_data = await self.get(
                endpoint="businesses/search",
                params=params.model_dump(exclude_none=True),
                use_cache=use_cache,
            )
            
            # Parse businesses
            businesses = []
            for business_data in response_data.get("businesses", []):
                try:
                    business = self._parse_business(business_data)
                    businesses.append(business)
                except Exception as e:
                    logger.warning(f"Failed to parse Yelp business: {e}")
                    continue
            
            result = YelpSearchResult(
                businesses=businesses,
                total=response_data.get("total", len(businesses)),
                region=response_data.get("region", {}),
            )
            
            logger.debug(f"Found {len(businesses)} businesses on Yelp")
            return result
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Yelp business search failed: {str(e)}")
    
    async def get_business_details(
        self,
        business_id: str,
        locale: str = "en_US",
        use_cache: bool = True,
    ) -> YelpBusiness:
        """
        Get detailed information about a specific business.
        
        Args:
            business_id: Yelp business ID
            locale: Locale for the response
            use_cache: Whether to use cached results
            
        Returns:
            Detailed business information
            
        Raises:
            APIError: If request fails
        """
        if not business_id:
            raise APIError("Business ID is required", retryable=False)
        
        try:
            logger.debug(f"Getting Yelp business details for: {business_id}")
            
            response_data = await self.get(
                endpoint=f"businesses/{business_id}",
                params={"locale": locale},
                use_cache=use_cache,
            )
            
            business = self._parse_business(response_data)
            logger.debug(f"Retrieved business details for: {business.name}")
            return business
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Failed to get business details: {str(e)}")
    
    async def get_business_reviews(
        self,
        business_id: str,
        locale: str = "en_US",
        sort_by: str = "yelp_sort",
        use_cache: bool = True,
    ) -> List[YelpReview]:
        """
        Get reviews for a specific business.
        
        Args:
            business_id: Yelp business ID
            locale: Locale for the response
            sort_by: Sort order for reviews
            use_cache: Whether to use cached results
            
        Returns:
            List of business reviews
            
        Raises:
            APIError: If request fails
        """
        if not business_id:
            raise APIError("Business ID is required", retryable=False)
        
        try:
            logger.debug(f"Getting Yelp reviews for: {business_id}")
            
            response_data = await self.get(
                endpoint=f"businesses/{business_id}/reviews",
                params={"locale": locale, "sort_by": sort_by},
                use_cache=use_cache,
            )
            
            reviews = []
            for review_data in response_data.get("reviews", []):
                try:
                    review = YelpReview(
                        id=review_data["id"],
                        url=review_data["url"],
                        text=review_data["text"],
                        rating=review_data["rating"],
                        time_created=review_data["time_created"],
                        user=review_data["user"],
                    )
                    reviews.append(review)
                except Exception as e:
                    logger.warning(f"Failed to parse Yelp review: {e}")
                    continue
            
            logger.debug(f"Retrieved {len(reviews)} reviews")
            return reviews
        
        except APIError:
            raise
        except Exception as e:
            raise APIError(f"Failed to get business reviews: {str(e)}")
    
    async def search_medical_businesses(
        self,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: int = 25000,  # 25km default
        limit: int = 50,
        sort_by: str = "rating",
        use_cache: bool = True,
    ) -> YelpSearchResult:
        """
        Search specifically for medical businesses.
        
        Args:
            location: Location to search in
            latitude: Latitude for location-based search
            longitude: Longitude for location-based search
            radius: Search radius in meters
            limit: Number of results to return
            sort_by: Sort order
            use_cache: Whether to use cached results
            
        Returns:
            Medical business search results
        """
        return await self.search_businesses(
            location=location,
            latitude=latitude,
            longitude=longitude,
            radius=radius,
            limit=limit,
            sort_by=sort_by,
            medical_only=True,
            use_cache=use_cache,
        )
    
    async def find_competitors(
        self,
        business_name: str,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: int = 10000,  # 10km
        exclude_business_id: Optional[str] = None,
        use_cache: bool = True,
    ) -> List[YelpBusiness]:
        """
        Find competitor businesses similar to the given business.
        
        Args:
            business_name: Name of the reference business
            location: Location to search in
            latitude: Latitude for location-based search
            longitude: Longitude for location-based search
            radius: Search radius in meters
            exclude_business_id: Business ID to exclude from results
            use_cache: Whether to use cached results
            
        Returns:
            List of competitor businesses
        """
        # Search for similar businesses
        search_result = await self.search_businesses(
            term=business_name,
            location=location,
            latitude=latitude,
            longitude=longitude,
            radius=radius,
            limit=50,
            sort_by="rating",
            medical_only=True,
            use_cache=use_cache,
        )
        
        # Filter out the original business if specified
        competitors = []
        for business in search_result.businesses:
            if exclude_business_id and business.id == exclude_business_id:
                continue
            competitors.append(business)
        
        return competitors
    
    def get_medical_categories(self) -> List[str]:
        """Get list of medical-related Yelp categories."""
        return list(self.MEDICAL_CATEGORIES)