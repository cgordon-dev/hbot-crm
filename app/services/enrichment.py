"""
Data Enrichment Service

High-level service for enriching clinic and lead data with external business information,
reviews, and competitive analysis using Yelp and Google Places APIs.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple, Union

from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.external_apis.manager import APIClientManager, ProviderConfig
from app.external_apis.google_places import GooglePlace
from app.external_apis.yelp import YelpBusiness, YelpSearchResult, YelpReview
from app.models.clinic import Clinic
from app.models.review import Review
from app.services.geocoding import GeocodingService

logger = get_logger(__name__)


class BusinessEnrichmentData(BaseModel):
    """Enriched business data from external APIs."""
    
    # Basic information
    name: str
    formatted_address: Optional[str] = None
    phone_number: Optional[str] = None
    website: Optional[str] = None
    business_status: Optional[str] = None
    
    # Location data
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    place_id: Optional[str] = None
    
    # Business details
    rating: Optional[float] = Field(None, ge=0, le=5)
    review_count: Optional[int] = Field(None, ge=0)
    price_level: Optional[int] = Field(None, ge=1, le=4)
    categories: List[str] = Field(default_factory=list)
    
    # Operating hours
    is_open_now: Optional[bool] = None
    opening_hours: Optional[Dict[str, Any]] = None
    
    # Additional data
    photos: List[str] = Field(default_factory=list)
    attributes: Dict[str, Any] = Field(default_factory=dict)
    
    # Provider information
    provider: str  # google, yelp
    external_id: str  # Provider-specific ID
    data_source_url: Optional[str] = None
    
    # Enrichment metadata
    enriched_at: datetime = Field(default_factory=datetime.utcnow)
    data_freshness_days: int = 0


class CompetitorAnalysis(BaseModel):
    """Competitive analysis results."""
    
    clinic_id: int
    competitors: List[BusinessEnrichmentData]
    market_analysis: Dict[str, Any]
    analysis_date: datetime = Field(default_factory=datetime.utcnow)
    
    @property
    def competitor_count(self) -> int:
        """Get number of competitors found."""
        return len(self.competitors)
    
    @property
    def average_competitor_rating(self) -> Optional[float]:
        """Calculate average rating of competitors."""
        ratings = [c.rating for c in self.competitors if c.rating]
        return sum(ratings) / len(ratings) if ratings else None
    
    @property
    def average_review_count(self) -> Optional[float]:
        """Calculate average review count of competitors."""
        counts = [c.review_count for c in self.competitors if c.review_count]
        return sum(counts) / len(counts) if counts else None


class EnrichmentService:
    """
    Data enrichment service for clinic and business information.
    
    Features:
    - Business information enrichment from multiple providers
    - Review and rating data collection
    - Competitive analysis and market research  
    - Data quality assessment and validation
    - Integration with existing clinic data model
    - Batch processing with rate limiting
    """
    
    def __init__(
        self,
        session: AsyncSession,
        api_manager: Optional[APIClientManager] = None,
        geocoding_service: Optional[GeocodingService] = None,
        config: Optional[ProviderConfig] = None,
    ):
        self.session = session
        self.api_manager = api_manager
        self.geocoding_service = geocoding_service
        self.config = config or ProviderConfig()
    
    async def __aenter__(self):
        """Async context manager entry."""
        if not self.api_manager:
            self.api_manager = APIClientManager(config=self.config)
            await self.api_manager.__aenter__()
        
        if not self.geocoding_service:
            self.geocoding_service = GeocodingService(
                session=self.session,
                api_manager=self.api_manager,
                config=self.config,
            )
            await self.geocoding_service.__aenter__()
        
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.geocoding_service:
            await self.geocoding_service.__aexit__(exc_type, exc_val, exc_tb)
        
        if self.api_manager:
            await self.api_manager.__aexit__(exc_type, exc_val, exc_tb)
    
    def _normalize_business_name(self, name: str) -> str:
        """
        Normalize business name for searching.
        
        Args:
            name: Raw business name
            
        Returns:
            Normalized business name
        """
        if not name:
            return ""
        
        # Basic normalization
        normalized = name.strip()
        
        # Remove common business suffixes for better matching
        suffixes_to_remove = [
            ", LLC", " LLC", ", Inc", " Inc", ", Inc.", " Inc.",
            ", Corp", " Corp", ", Corporation", " Corporation",
            ", LLP", " LLP", ", LP", " LP", ", PA", " PA",
            ", MD", " MD", ", DO", " DO", ", DDS", " DDS",
            ", DMD", " DMD", ", DVM", " DVM"
        ]
        
        normalized_upper = normalized.upper()
        for suffix in suffixes_to_remove:
            if normalized_upper.endswith(suffix.upper()):
                normalized = normalized[:-len(suffix)].strip()
                break
        
        return normalized
    
    def _extract_business_categories(
        self, 
        result: Union[GooglePlace, YelpBusiness]
    ) -> List[str]:
        """
        Extract normalized business categories from provider result.
        
        Args:
            result: Business result from any provider
            
        Returns:
            List of normalized categories
        """
        categories = []
        
        if isinstance(result, GooglePlace):
            # Google Places types
            categories = result.types
        elif isinstance(result, YelpBusiness):
            # Yelp categories
            categories = [cat.alias for cat in result.categories]
        
        return categories
    
    def _parse_business_data(
        self,
        result: Union[GooglePlace, YelpBusiness],
        provider: str,
    ) -> BusinessEnrichmentData:
        """
        Parse business data from provider result into normalized format.
        
        Args:
            result: Business result from provider
            provider: Provider name
            
        Returns:
            Normalized business enrichment data
        """
        if isinstance(result, GooglePlace):
            return BusinessEnrichmentData(
                name=result.name or "",
                formatted_address=result.formatted_address,
                phone_number=result.formatted_phone_number,
                website=result.website,
                business_status=result.business_status,
                latitude=result.latitude,
                longitude=result.longitude,  
                place_id=result.place_id,
                rating=result.rating,
                review_count=result.user_ratings_total,
                price_level=result.price_level,
                categories=result.types,
                is_open_now=result.opening_hours.open_now if result.opening_hours else None,
                opening_hours=result.opening_hours.model_dump() if result.opening_hours else None,
                photos=[photo.photo_reference for photo in result.photos],
                attributes={},  # Google doesn't provide structured attributes
                provider=provider,
                external_id=result.place_id,
                data_source_url=result.url,
            )
        
        elif isinstance(result, YelpBusiness):
            return BusinessEnrichmentData(
                name=result.name,
                formatted_address=", ".join(result.location.display_address),
                phone_number=result.display_phone,
                website=None,  # Yelp doesn't provide website in search results
                business_status="OPERATIONAL" if not result.is_closed else "CLOSED",
                latitude=result.coordinates.latitude,
                longitude=result.coordinates.longitude,
                place_id=result.id,
                rating=result.rating,
                review_count=result.review_count,
                price_level=len(result.price) if result.price else None,
                categories=[cat.alias for cat in result.categories],
                is_open_now=result.hours[0].is_open_now if result.hours else None,
                opening_hours=result.hours[0].model_dump() if result.hours else None,
                photos=result.photos,
                attributes=result.attributes,
                provider=provider,
                external_id=result.id,
                data_source_url=result.url,
            )
        
        else:
            raise ValueError(f"Unsupported result type: {type(result)}")
    
    async def search_business_by_name(
        self,
        business_name: str,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: int = 5000,
        preferred_provider: Optional[str] = None,
    ) -> List[BusinessEnrichmentData]:
        """
        Search for business information by name and location.
        
        Args:
            business_name: Name of the business to search for
            location: Location string (address, city, state)
            latitude: Latitude for location-based search
            longitude: Longitude for location-based search
            radius: Search radius in meters
            preferred_provider: Preferred provider (yelp, google)
            
        Returns:
            List of matching businesses
        """
        if not business_name or not business_name.strip():
            logger.warning("Empty business name provided")
            return []
        
        normalized_name = self._normalize_business_name(business_name)
        
        try:
            logger.debug(f"Searching for business: {normalized_name}")
            
            results, provider = await self.api_manager.search_businesses(
                query=normalized_name,
                location=location,
                latitude=latitude,
                longitude=longitude,
                radius=radius,
                preferred_provider=preferred_provider,
                medical_only=True,  # Focus on medical businesses
            )
            
            if not results:
                logger.info(f"No business results found for: {business_name}")
                return []
            
            # Parse results into normalized format
            businesses = []
            
            if isinstance(results, YelpSearchResult):
                # Yelp results
                for business in results.businesses:
                    try:
                        parsed = self._parse_business_data(business, provider)
                        businesses.append(parsed)
                    except Exception as e:
                        logger.warning(f"Failed to parse Yelp business result: {e}")
                        continue
            
            elif isinstance(results, list):
                # Google results
                for place in results:
                    try:
                        parsed = self._parse_business_data(place, provider)
                        businesses.append(parsed)
                    except Exception as e:
                        logger.warning(f"Failed to parse Google business result: {e}")
                        continue
            
            logger.info(f"Found {len(businesses)} businesses for: {business_name}")
            return businesses
        
        except Exception as e:
            logger.error(f"Business search failed for '{business_name}': {str(e)}")
            return []
    
    async def enrich_clinic_data(
        self,
        clinic: Clinic,
        force_update: bool = False,
        include_reviews: bool = True,
    ) -> bool:
        """
        Enrich clinic data with external business information.
        
        Args:
            clinic: Clinic instance to enrich
            force_update: Force enrichment even if recently updated
            include_reviews: Whether to fetch and store reviews
            
        Returns:
            True if successfully enriched
        """
        # Check if clinic needs enrichment
        if not force_update and clinic.enrichment_metadata:
            last_enriched = clinic.enrichment_metadata.get("last_enriched")
            if last_enriched:
                try:
                    last_enriched_date = datetime.fromisoformat(last_enriched)
                    if (datetime.utcnow() - last_enriched_date).days < 30:
                        logger.debug(f"Clinic {clinic.id} has recent enrichment data")
                        return True
                except ValueError:
                    pass  # Invalid date format, proceed with enrichment
        
        # Ensure clinic has coordinates
        if not clinic.latitude or not clinic.longitude:
            logger.info(f"Geocoding clinic {clinic.id} before enrichment")
            geocoded = await self.geocoding_service.geocode_clinic(clinic)
            if not geocoded:
                logger.warning(f"Cannot enrich clinic {clinic.id} without coordinates")
                return False
        
        # Search for business information
        businesses = await self.search_business_by_name(
            business_name=clinic.name,
            latitude=clinic.latitude,
            longitude=clinic.longitude,
            radius=1000,  # 1km radius for exact matches
        )
        
        if not businesses:
            logger.warning(f"No business information found for clinic {clinic.id}: {clinic.name}")
            return False
        
        # Find best match (first result is usually most relevant)
        best_match = businesses[0]
        
        try:
            # Update clinic with enriched data
            if best_match.phone_number and not clinic.phone:
                clinic.phone = best_match.phone_number
            
            if best_match.website and not clinic.website:
                clinic.website = best_match.website
            
            if best_match.rating:
                clinic.rating = best_match.rating
                clinic.review_count = best_match.review_count or 0
            
            # Store enrichment metadata
            enrichment_data = {
                "business_data": best_match.model_dump(),
                "last_enriched": datetime.utcnow().isoformat(),
                "provider": best_match.provider,
                "external_id": best_match.external_id,
                "data_source_url": best_match.data_source_url,
                "categories": best_match.categories,
                "attributes": best_match.attributes,
            }
            
            clinic.enrichment_metadata = enrichment_data
            
            # Fetch and store reviews if requested
            if include_reviews and best_match.external_id:
                await self._fetch_and_store_reviews(clinic, best_match)
            
            await self.session.commit()
            
            logger.info(
                f"Enriched clinic {clinic.id} with {best_match.provider} data",
                provider=best_match.provider,
                rating=best_match.rating,
                review_count=best_match.review_count,
            )
            
            return True
        
        except Exception as e:
            logger.error(f"Failed to enrich clinic {clinic.id}: {str(e)}")
            await self.session.rollback()
            return False
    
    async def _fetch_and_store_reviews(
        self,
        clinic: Clinic,
        business_data: BusinessEnrichmentData,
    ):
        """
        Fetch and store reviews for a clinic.
        
        Args:
            clinic: Clinic instance
            business_data: Business data containing external ID
        """
        try:
            # Get reviews from the API
            reviews_data, provider = await self.api_manager.get_place_details(
                place_id=business_data.external_id,
                provider=business_data.provider,
            )
            
            if not reviews_data:
                return
            
            # Extract reviews based on provider
            reviews = []
            if business_data.provider == "yelp":
                # Get Yelp reviews separately
                client = self.api_manager._get_client("yelp")
                if client:
                    yelp_reviews = await client.get_business_reviews(business_data.external_id)
                    reviews = yelp_reviews
            elif business_data.provider == "google" and hasattr(reviews_data, 'reviews'):
                reviews = reviews_data.reviews
            
            # Store reviews in database
            stored_count = 0
            for review_data in reviews[:10]:  # Limit to 10 most recent reviews
                try:
                    # Check if review already exists
                    existing_review = await self.session.execute(
                        select(Review).where(
                            Review.clinic_id == clinic.id,
                            Review.external_review_id == (
                                review_data.id if hasattr(review_data, 'id') 
                                else review_data.get('author_name', '')
                            )
                        )
                    )
                    
                    if existing_review.scalar_one_or_none():
                        continue  # Review already exists
                    
                    # Create new review record
                    review = Review(
                        clinic_id=clinic.id,
                        external_review_id=review_data.id if hasattr(review_data, 'id') else review_data.get('author_name', ''),
                        reviewer_name=review_data.user['name'] if hasattr(review_data, 'user') else review_data.get('author_name', ''),
                        rating=review_data.rating,
                        review_text=review_data.text if hasattr(review_data, 'text') else review_data.get('text', ''),
                        review_date=datetime.fromisoformat(review_data.time_created.replace('Z', '+00:00')) if hasattr(review_data, 'time_created') else datetime.utcnow(),
                        source=business_data.provider,
                        source_url=review_data.url if hasattr(review_data, 'url') else business_data.data_source_url,
                    )
                    
                    self.session.add(review)
                    stored_count += 1
                
                except Exception as e:
                    logger.warning(f"Failed to store review for clinic {clinic.id}: {e}")
                    continue
            
            if stored_count > 0:
                logger.info(f"Stored {stored_count} new reviews for clinic {clinic.id}")
        
        except Exception as e:
            logger.error(f"Failed to fetch reviews for clinic {clinic.id}: {e}")
    
    async def analyze_competitors(
        self,
        clinic: Clinic,
        radius: int = 10000,  # 10km
        max_competitors: int = 20,
    ) -> Optional[CompetitorAnalysis]:
        """
        Analyze competitors for a clinic.
        
        Args:
            clinic: Clinic to analyze competitors for
            radius: Search radius in meters
            max_competitors: Maximum number of competitors to analyze
            
        Returns:
            Competitor analysis results
        """
        if not clinic.latitude or not clinic.longitude:
            logger.warning(f"Cannot analyze competitors for clinic {clinic.id} without coordinates")
            return None
        
        try:
            logger.info(f"Analyzing competitors for clinic {clinic.id}")
            
            # Search for similar businesses
            competitors_data, provider = await self.api_manager.search_businesses(
                query=f"{clinic.specialty or 'medical'} clinic",
                latitude=clinic.latitude,
                longitude=clinic.longitude,
                radius=radius,
                limit=max_competitors + 5,  # Get extra to filter out the clinic itself
                medical_only=True,
            )
            
            if not competitors_data:
                logger.info(f"No competitors found for clinic {clinic.id}")
                return None
            
            # Parse and filter competitors
            competitors = []
            
            if isinstance(competitors_data, YelpSearchResult):
                businesses = competitors_data.businesses
            else:
                businesses = competitors_data
            
            for business in businesses:
                try:
                    parsed = self._parse_business_data(business, provider)
                    
                    # Filter out the clinic itself (by name similarity or distance)
                    if self._is_same_business(clinic, parsed):
                        continue
                    
                    competitors.append(parsed)
                    
                    if len(competitors) >= max_competitors:
                        break
                
                except Exception as e:
                    logger.warning(f"Failed to parse competitor data: {e}")
                    continue
            
            if not competitors:
                logger.info(f"No valid competitors found for clinic {clinic.id}")
                return None
            
            # Perform market analysis
            market_analysis = self._analyze_market(clinic, competitors)
            
            analysis = CompetitorAnalysis(
                clinic_id=clinic.id,
                competitors=competitors,
                market_analysis=market_analysis,
            )
            
            # Store analysis in clinic metadata
            clinic.competitor_analysis = {
                "analysis": analysis.model_dump(),
                "analyzed_at": datetime.utcnow().isoformat(),
            }
            
            await self.session.commit()
            
            logger.info(
                f"Completed competitor analysis for clinic {clinic.id}",
                competitor_count=len(competitors),
                average_rating=analysis.average_competitor_rating,
            )
            
            return analysis
        
        except Exception as e:
            logger.error(f"Competitor analysis failed for clinic {clinic.id}: {str(e)}")
            return None
    
    def _is_same_business(self, clinic: Clinic, business_data: BusinessEnrichmentData) -> bool:
        """
        Check if business data represents the same clinic.
        
        Args:
            clinic: Clinic instance
            business_data: Business data to compare
            
        Returns:
            True if they represent the same business
        """
        # Check name similarity
        clinic_name = self._normalize_business_name(clinic.name).lower()
        business_name = self._normalize_business_name(business_data.name).lower()
        
        if clinic_name == business_name:
            return True
        
        # Check distance (if very close, likely the same business)
        if business_data.latitude and business_data.longitude:
            distance = self._calculate_distance(
                clinic.latitude, clinic.longitude,
                business_data.latitude, business_data.longitude
            )
            if distance < 100:  # Within 100 meters
                return True
        
        return False
    
    def _calculate_distance(
        self, 
        lat1: float, lon1: float, 
        lat2: float, lon2: float
    ) -> float:
        """
        Calculate distance between two coordinates in meters.
        
        Args:
            lat1, lon1: First coordinate
            lat2, lon2: Second coordinate
            
        Returns:
            Distance in meters
        """
        import math
        
        # Convert to radians
        lat1, lon1, lat2, lon2 = map(math.radians, [lat1, lon1, lat2, lon2])
        
        # Haversine formula
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
        c = 2 * math.asin(math.sqrt(a))
        
        # Earth radius in meters
        r = 6371000
        return c * r
    
    def _analyze_market(
        self, 
        clinic: Clinic, 
        competitors: List[BusinessEnrichmentData]
    ) -> Dict[str, Any]:
        """
        Perform market analysis based on competitor data.
        
        Args:
            clinic: Target clinic
            competitors: List of competitor businesses
            
        Returns:
            Market analysis results
        """
        # Basic statistics
        competitor_ratings = [c.rating for c in competitors if c.rating]
        competitor_reviews = [c.review_count for c in competitors if c.review_count]
        
        # Category analysis
        all_categories = []
        for competitor in competitors:
            all_categories.extend(competitor.categories)
        
        category_counts = {}
        for category in all_categories:
            category_counts[category] = category_counts.get(category, 0) + 1
        
        top_categories = sorted(category_counts.items(), key=lambda x: x[1], reverse=True)[:10]
        
        # Pricing analysis
        price_levels = [c.price_level for c in competitors if c.price_level]
        
        return {
            "competitor_count": len(competitors),
            "market_statistics": {
                "average_rating": sum(competitor_ratings) / len(competitor_ratings) if competitor_ratings else None,
                "median_rating": sorted(competitor_ratings)[len(competitor_ratings)//2] if competitor_ratings else None,
                "average_review_count": sum(competitor_reviews) / len(competitor_reviews) if competitor_reviews else None,
                "median_review_count": sorted(competitor_reviews)[len(competitor_reviews)//2] if competitor_reviews else None,
                "average_price_level": sum(price_levels) / len(price_levels) if price_levels else None,
            },
            "clinic_positioning": {
                "rating_percentile": self._calculate_percentile(clinic.rating or 0, competitor_ratings) if competitor_ratings else None,
                "review_count_percentile": self._calculate_percentile(clinic.review_count or 0, competitor_reviews) if competitor_reviews else None,
            },
            "top_categories": top_categories,
            "market_density": len(competitors),  # Number of competitors in radius
            "analysis_radius_km": 10,  # Analysis radius
        }
    
    def _calculate_percentile(self, value: float, data: List[float]) -> float:
        """
        Calculate percentile rank of a value in a dataset.
        
        Args:
            value: Value to rank
            data: Dataset to compare against
            
        Returns:
            Percentile rank (0-100)
        """
        if not data:
            return 50.0  # Default to median if no data
        
        below_count = sum(1 for x in data if x < value)
        return (below_count / len(data)) * 100
    
    async def batch_enrich_clinics(
        self,
        clinic_ids: Optional[List[int]] = None,
        force_update: bool = False,
        include_reviews: bool = True,
        include_competitor_analysis: bool = False,
        batch_size: int = 5,
        delay_between_batches: float = 3.0,
    ) -> Dict[str, Any]:
        """
        Batch enrich multiple clinics with rate limiting.
        
        Args:
            clinic_ids: Specific clinic IDs to enrich (None for all)
            force_update: Force enrichment even if recently updated
            include_reviews: Whether to fetch reviews
            include_competitor_analysis: Whether to perform competitor analysis
            batch_size: Number of clinics per batch
            delay_between_batches: Delay between batches
            
        Returns:
            Enrichment operation statistics
        """
        logger.info("Starting batch clinic enrichment")
        
        # Build query for clinics needing enrichment
        query = select(Clinic).where(Clinic.is_active == True)
        
        if clinic_ids:
            query = query.where(Clinic.id.in_(clinic_ids))
        elif not force_update:
            # Only enrich clinics without recent enrichment data
            # This is a simplified check - in practice, you'd query the JSON metadata
            query = query.where(Clinic.enrichment_metadata.is_(None))
        
        result = await self.session.execute(query)
        clinics = result.scalars().all()
        
        if not clinics:
            logger.info("No clinics need enrichment")
            return {"status": "no_enrichment_needed", "clinics_processed": 0}
        
        logger.info(f"Enriching {len(clinics)} clinics in batches of {batch_size}")
        
        stats = {
            "total_clinics": len(clinics),
            "successfully_enriched": 0,
            "enrichment_failed": 0,
            "reviews_collected": 0,
            "competitor_analyses": 0,
            "processing_time": 0,
        }
        
        start_time = datetime.utcnow()
        
        # Process clinics in batches
        for i in range(0, len(clinics), batch_size):
            batch = clinics[i:i + batch_size]
            
            # Process batch sequentially to respect rate limits
            for clinic in batch:
                try:
                    # Enrich clinic data
                    enriched = await self.enrich_clinic_data(
                        clinic=clinic,
                        force_update=force_update,
                        include_reviews=include_reviews,
                    )
                    
                    if enriched:
                        stats["successfully_enriched"] += 1
                        
                        # Count reviews if they were collected
                        if include_reviews and clinic.enrichment_metadata:
                            stats["reviews_collected"] += clinic.review_count or 0
                        
                        # Perform competitor analysis if requested
                        if include_competitor_analysis:
                            analysis = await self.analyze_competitors(clinic)
                            if analysis:
                                stats["competitor_analyses"] += 1
                    else:
                        stats["enrichment_failed"] += 1
                
                except Exception as e:
                    logger.error(f"Exception enriching clinic {clinic.id}: {e}")
                    stats["enrichment_failed"] += 1
            
            # Delay between batches
            if i + batch_size < len(clinics):
                await asyncio.sleep(delay_between_batches)
        
        stats["processing_time"] = (datetime.utcnow() - start_time).total_seconds()
        
        logger.info(f"Batch enrichment completed: {stats}")
        return stats