"""
Geocoding Service

High-level service interface for geocoding operations with provider fallback chains,
quality scoring, and integration with the existing ETL framework.
"""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple, Union

from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.external_apis.manager import APIClientManager, ProviderConfig
from app.external_apis.google_places import GooglePlace
from app.external_apis.osm import OSMGeocodingResult
from app.models.clinic import Clinic

logger = get_logger(__name__)


class GeocodingQuality(BaseModel):
    """Geocoding result quality assessment."""
    
    accuracy_score: float = Field(..., ge=0, le=1)  # 0 = poor, 1 = excellent
    confidence_score: float = Field(..., ge=0, le=1)  # 0 = low confidence, 1 = high confidence
    address_match_score: float = Field(..., ge=0, le=1)  # How well the result matches input
    provider_reliability: float = Field(..., ge=0, le=1)  # Provider's historical reliability
    
    @property
    def overall_score(self) -> float:
        """Calculate overall quality score."""
        return (
            self.accuracy_score * 0.35 +
            self.confidence_score * 0.25 +
            self.address_match_score * 0.25 +
            self.provider_reliability * 0.15
        )
    
    @property
    def is_high_quality(self) -> bool:
        """Check if result meets high quality threshold."""
        return self.overall_score >= 0.8
    
    @property
    def is_acceptable_quality(self) -> bool:
        """Check if result meets minimum acceptable quality."""
        return self.overall_score >= 0.6


class GeocodingResult(BaseModel):
    """Enhanced geocoding result with quality assessment."""
    
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)
    formatted_address: str
    accuracy: str  # high, medium, low, unknown
    provider: str  # google, osm
    quality: GeocodingQuality
    raw_result: Dict[str, Any]  # Original provider response
    
    # Address components (normalized across providers)
    street_number: Optional[str] = None
    street_name: Optional[str] = None
    city: Optional[str] = None
    state: Optional[str] = None
    postal_code: Optional[str] = None
    country: Optional[str] = None
    
    # Metadata
    geocoded_at: datetime = Field(default_factory=datetime.utcnow)
    cache_hit: bool = False


class GeocodingService:
    """
    High-level geocoding service with intelligent provider selection and quality assessment.
    
    Features:
    - Multi-provider fallback (Google Places → OpenStreetMap)
    - Quality scoring for geocoding results
    - Address normalization and validation
    - Batch processing with rate limiting
    - Integration with existing clinic data model
    - Metrics and monitoring
    """
    
    def __init__(
        self,
        session: AsyncSession,
        api_manager: Optional[APIClientManager] = None,
        config: Optional[ProviderConfig] = None,
    ):
        self.session = session
        self.api_manager = api_manager
        self.config = config or ProviderConfig()
    
    async def __aenter__(self):
        """Async context manager entry."""
        if not self.api_manager:
            self.api_manager = APIClientManager(config=self.config)
            await self.api_manager.__aenter__()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.api_manager:
            await self.api_manager.__aexit__(exc_type, exc_val, exc_tb)
    
    def _normalize_address_input(self, address: str) -> str:
        """
        Normalize address input for better geocoding results.
        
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
        
        # Remove common suffixes that might confuse geocoders
        suffixes_to_remove = [
            ", USA", ", United States", ", US"
        ]
        
        for suffix in suffixes_to_remove:
            if normalized.upper().endswith(suffix.upper()):
                normalized = normalized[:-len(suffix)].strip()
        
        return normalized
    
    def _format_clinic_address(self, clinic: Clinic) -> str:
        """
        Format clinic address for geocoding.
        
        Args:
            clinic: Clinic model instance
            
        Returns:
            Formatted address string
        """
        address_parts = []
        
        if clinic.address_line1:
            address_parts.append(clinic.address_line1.strip())
        
        if clinic.address_line2:
            address_parts.append(clinic.address_line2.strip())
        
        if clinic.city:
            address_parts.append(clinic.city.strip())
        
        if clinic.state:
            address_parts.append(clinic.state.strip())
        
        if clinic.zip_code:
            address_parts.append(clinic.zip_code.strip())
        
        return ", ".join(address_parts)
    
    def _extract_address_components(
        self, 
        result: Union[GooglePlace, OSMGeocodingResult]
    ) -> Dict[str, Optional[str]]:
        """
        Extract normalized address components from provider result.
        
        Args:
            result: Geocoding result from any provider
            
        Returns:
            Dictionary of address components
        """
        components = {
            "street_number": None,
            "street_name": None,
            "city": None,
            "state": None,
            "postal_code": None,
            "country": None,
        }
        
        if isinstance(result, GooglePlace):
            # Extract from Google address components
            for component in result.address_components:
                types = component.types
                
                if "street_number" in types:
                    components["street_number"] = component.long_name
                elif "route" in types:
                    components["street_name"] = component.long_name
                elif "locality" in types:
                    components["city"] = component.long_name
                elif "administrative_area_level_1" in types:
                    components["state"] = component.short_name
                elif "postal_code" in types:
                    components["postal_code"] = component.long_name
                elif "country" in types:
                    components["country"] = component.long_name
        
        elif isinstance(result, OSMGeocodingResult):
            # Extract from OSM address components
            if result.address_components:
                addr = result.address_components
                components["street_number"] = addr.house_number
                components["street_name"] = addr.road
                components["city"] = addr.city
                components["state"] = addr.state
                components["postal_code"] = addr.postcode
                components["country"] = addr.country
        
        return components
    
    def _assess_quality(
        self,
        result: Union[GooglePlace, OSMGeocodingResult],
        original_address: str,
        provider: str,
    ) -> GeocodingQuality:
        """
        Assess the quality of a geocoding result.
        
        Args:
            result: Geocoding result
            original_address: Original input address
            provider: Provider name
            
        Returns:
            Quality assessment
        """
        # Accuracy score based on provider's accuracy rating
        accuracy_scores = {
            "high": 1.0,
            "medium": 0.7,
            "low": 0.4,
            "unknown": 0.3,
        }
        
        if isinstance(result, GooglePlace):
            accuracy = "high"  # Google generally provides high accuracy
        else:
            accuracy = result.accuracy
        
        accuracy_score = accuracy_scores.get(accuracy, 0.3)
        
        # Confidence score based on provider and result quality
        confidence_score = 0.9 if provider == "google" else 0.7
        
        # Address match score - simple text similarity
        original_clean = original_address.lower().replace(",", " ").replace("  ", " ").strip()
        result_clean = result.formatted_address.lower().replace(",", " ").replace("  ", " ").strip()
        
        # Simple word overlap scoring
        original_words = set(original_clean.split())
        result_words = set(result_clean.split())
        
        if original_words and result_words:
            overlap = len(original_words.intersection(result_words))
            total = len(original_words.union(result_words))
            address_match_score = overlap / total if total > 0 else 0.0
        else:
            address_match_score = 0.0
        
        # Provider reliability based on historical performance
        provider_reliability = {
            "google": 0.95,
            "osm": 0.85,
        }.get(provider, 0.7)
        
        return GeocodingQuality(
            accuracy_score=accuracy_score,
            confidence_score=confidence_score,
            address_match_score=address_match_score,
            provider_reliability=provider_reliability,
        )
    
    async def geocode_address(
        self,
        address: str,
        preferred_provider: Optional[str] = None,
        quality_threshold: float = 0.6,
        use_cache: bool = True,
    ) -> Optional[GeocodingResult]:
        """
        Geocode a single address with quality assessment.
        
        Args:
            address: Address to geocode
            preferred_provider: Preferred geocoding provider
            quality_threshold: Minimum quality threshold (0-1)
            use_cache: Whether to use cached results
            
        Returns:
            Geocoding result or None if no acceptable result found
        """
        if not address or not address.strip():
            logger.warning("Empty address provided for geocoding")
            return None
        
        normalized_address = self._normalize_address_input(address)
        
        try:
            result, provider = await self.api_manager.geocode_address(
                address=normalized_address,
                preferred_provider=preferred_provider,
                use_cache=use_cache,
            )
            
            if not result:
                logger.warning(f"No geocoding result found for address: {address}")
                return None
            
            # Assess quality
            quality = self._assess_quality(result, address, provider)
            
            if quality.overall_score < quality_threshold:
                logger.warning(
                    f"Geocoding result below quality threshold",
                    address=address,
                    provider=provider,
                    quality_score=quality.overall_score,
                    threshold=quality_threshold,
                )
                return None
            
            # Extract address components
            components = self._extract_address_components(result)
            
            geocoding_result = GeocodingResult(
                latitude=result.latitude if hasattr(result, 'latitude') else result.geometry.location['lat'],
                longitude=result.longitude if hasattr(result, 'longitude') else result.geometry.location['lng'],
                formatted_address=result.formatted_address,
                accuracy=result.accuracy if hasattr(result, 'accuracy') else "high",
                provider=provider,
                quality=quality,
                raw_result=result.model_dump() if hasattr(result, 'model_dump') else result.__dict__,
                **components,
            )
            
            logger.info(
                f"Successfully geocoded address",
                address=address,
                provider=provider,
                quality_score=quality.overall_score,
                accuracy=geocoding_result.accuracy,
            )
            
            return geocoding_result
        
        except Exception as e:
            logger.error(f"Geocoding failed for address '{address}': {str(e)}")
            return None
    
    async def geocode_clinic(
        self,
        clinic: Clinic,
        force_update: bool = False,
        quality_threshold: float = 0.6,
    ) -> bool:
        """
        Geocode a clinic and update its coordinates.
        
        Args:
            clinic: Clinic instance to geocode
            force_update: Force geocoding even if already geocoded
            quality_threshold: Minimum quality threshold
            
        Returns:
            True if successfully geocoded and updated
        """
        # Check if clinic needs geocoding
        if not force_update and clinic.latitude and clinic.longitude and clinic.geocoded_at:
            # Check if geocoding is recent (within 90 days)
            if (datetime.utcnow() - clinic.geocoded_at).days < 90:
                logger.debug(f"Clinic {clinic.id} already has recent geocoding")
                return True
        
        # Format address
        address = self._format_clinic_address(clinic)
        if not address:
            logger.warning(f"No address available for clinic {clinic.id}")
            return False
        
        # Geocode address
        result = await self.geocode_address(
            address=address,
            quality_threshold=quality_threshold,
        )
        
        if not result:
            logger.warning(f"Failed to geocode clinic {clinic.id}: {address}")
            return False
        
        # Validate coordinates
        if not self._validate_coordinates(result.latitude, result.longitude):
            logger.warning(
                f"Invalid coordinates for clinic {clinic.id}",
                latitude=result.latitude,
                longitude=result.longitude,
            )
            return False
        
        # Update clinic with geocoding results
        try:
            clinic.latitude = result.latitude
            clinic.longitude = result.longitude
            clinic.geocoded_address = result.formatted_address
            clinic.geocoding_accuracy = result.accuracy
            clinic.geocoding_service = result.provider
            clinic.geocoded_at = datetime.utcnow()
            
            # Store geocoding metadata
            clinic.geocoding_metadata = {
                "geocoding_result": result.model_dump(),
                "quality_score": result.quality.overall_score,
                "address_components": {
                    "street_number": result.street_number,
                    "street_name": result.street_name,
                    "city": result.city,
                    "state": result.state,
                    "postal_code": result.postal_code,
                    "country": result.country,
                },
                "geocoded_timestamp": datetime.utcnow().isoformat(),
            }
            
            await self.session.commit()
            
            logger.info(
                f"Updated clinic {clinic.id} with geocoding results",
                provider=result.provider,
                quality_score=result.quality.overall_score,
            )
            
            return True
        
        except Exception as e:
            logger.error(f"Failed to update clinic {clinic.id} with geocoding results: {str(e)}")
            await self.session.rollback()
            return False
    
    async def batch_geocode_clinics(
        self,
        clinic_ids: Optional[List[int]] = None,
        force_update: bool = False,
        batch_size: int = 10,
        quality_threshold: float = 0.6,
        delay_between_batches: float = 2.0,
    ) -> Dict[str, Any]:
        """
        Batch geocode multiple clinics with rate limiting.
        
        Args:
            clinic_ids: Specific clinic IDs to geocode (None for all)
            force_update: Force geocoding even if already geocoded
            batch_size: Number of clinics per batch
            quality_threshold: Minimum quality threshold
            delay_between_batches: Delay between batches
            
        Returns:
            Geocoding operation statistics
        """
        logger.info("Starting batch clinic geocoding")
        
        # Build query for clinics needing geocoding
        query = select(Clinic).where(
            Clinic.is_active == True,
            Clinic.address_line1.is_not(None),
            Clinic.city.is_not(None),
            Clinic.state.is_not(None),
        )
        
        if not force_update:
            # Only geocode clinics without coordinates or old geocoding
            cutoff_date = datetime.utcnow() - timedelta(days=90)
            query = query.where(
                or_(
                    Clinic.latitude.is_(None),
                    Clinic.longitude.is_(None),
                    Clinic.geocoded_at.is_(None),
                    Clinic.geocoded_at < cutoff_date,
                )
            )
        
        if clinic_ids:
            query = query.where(Clinic.id.in_(clinic_ids))
        
        result = await self.session.execute(query)
        clinics = result.scalars().all()
        
        if not clinics:
            logger.info("No clinics need geocoding")
            return {"status": "no_geocoding_needed", "clinics_processed": 0}
        
        logger.info(f"Geocoding {len(clinics)} clinics in batches of {batch_size}")
        
        stats = {
            "total_clinics": len(clinics),
            "successfully_geocoded": 0,
            "geocoding_failed": 0,
            "high_quality_results": 0,
            "provider_usage": {},
            "processing_time": 0,
        }
        
        start_time = datetime.utcnow()
        
        # Process clinics in batches
        for i in range(0, len(clinics), batch_size):
            batch = clinics[i:i + batch_size]
            
            # Process batch concurrently (with rate limiting handled by API clients)
            batch_tasks = []
            for clinic in batch:
                task = self.geocode_clinic(
                    clinic=clinic,
                    force_update=force_update,
                    quality_threshold=quality_threshold,
                )
                batch_tasks.append(task)
            
            batch_results = await asyncio.gather(*batch_tasks, return_exceptions=True)
            
            # Process batch results
            for clinic, result in zip(batch, batch_results):
                if isinstance(result, Exception):
                    logger.error(f"Exception geocoding clinic {clinic.id}: {result}")
                    stats["geocoding_failed"] += 1
                elif result:
                    stats["successfully_geocoded"] += 1
                    
                    # Track provider usage
                    provider = clinic.geocoding_service
                    if provider:
                        stats["provider_usage"][provider] = stats["provider_usage"].get(provider, 0) + 1
                    
                    # Track quality
                    if (
                        clinic.geocoding_metadata and
                        clinic.geocoding_metadata.get("quality_score", 0) >= 0.8
                    ):
                        stats["high_quality_results"] += 1
                else:
                    stats["geocoding_failed"] += 1
            
            # Delay between batches
            if i + batch_size < len(clinics):
                await asyncio.sleep(delay_between_batches)
        
        stats["processing_time"] = (datetime.utcnow() - start_time).total_seconds()
        
        logger.info(f"Batch geocoding completed: {stats}")
        return stats
    
    def _validate_coordinates(self, latitude: float, longitude: float) -> bool:
        """
        Validate latitude/longitude coordinates.
        
        Args:
            latitude: Latitude value
            longitude: Longitude value
            
        Returns:
            True if coordinates are valid
        """
        # Basic coordinate validation
        if not (-90 <= latitude <= 90):
            return False
        
        if not (-180 <= longitude <= 180):
            return False
        
        # Check for obviously invalid coordinates (0,0)
        if abs(latitude) < 0.001 and abs(longitude) < 0.001:
            return False
        
        # For US-focused application, check if coordinates are roughly in North America
        if not (15 <= latitude <= 75 and -175 <= longitude <= -50):
            logger.warning(f"Coordinates outside expected US range: {latitude}, {longitude}")
        
        return True
    
    async def get_geocoding_statistics(self) -> Dict[str, Any]:
        """
        Get geocoding statistics for all clinics.
        
        Returns:
            Dictionary with geocoding statistics
        """
        # Query clinic geocoding status
        query = select(Clinic).where(Clinic.is_active == True)
        result = await self.session.execute(query)
        clinics = result.scalars().all()
        
        total_clinics = len(clinics)
        geocoded_clinics = sum(1 for c in clinics if c.latitude and c.longitude)
        recent_geocoding = sum(
            1 for c in clinics
            if c.geocoded_at and (datetime.utcnow() - c.geocoded_at).days <= 30
        )
        
        # Provider usage
        provider_usage = {}
        quality_distribution = {"high": 0, "medium": 0, "low": 0, "unknown": 0}
        
        for clinic in clinics:
            if clinic.geocoding_service:
                provider_usage[clinic.geocoding_service] = provider_usage.get(
                    clinic.geocoding_service, 0
                ) + 1
            
            if clinic.geocoding_metadata:
                quality_score = clinic.geocoding_metadata.get("quality_score", 0)
                if quality_score >= 0.8:
                    quality_distribution["high"] += 1
                elif quality_score >= 0.6:
                    quality_distribution["medium"] += 1
                elif quality_score > 0:
                    quality_distribution["low"] += 1
                else:
                    quality_distribution["unknown"] += 1
        
        return {
            "total_clinics": total_clinics,
            "geocoded_clinics": geocoded_clinics,
            "geocoding_rate": geocoded_clinics / max(total_clinics, 1),
            "recent_geocoding": recent_geocoding,
            "provider_usage": provider_usage,
            "quality_distribution": quality_distribution,
            "api_manager_metrics": self.api_manager.get_aggregated_metrics() if self.api_manager else {},
        }