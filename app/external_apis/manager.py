"""
API Client Manager

Centralized management for all external API clients with health monitoring,
failover logic, metrics aggregation, and configuration validation.
"""

import asyncio
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple, Union

from pydantic import BaseModel, Field
import structlog

from .base import APIError, CircuitBreakerError, RateLimitError
from .google_places import GooglePlacesClient, GooglePlace, PricingTier
from .osm import OpenStreetMapClient, OSMGeocodingResult
from .yelp import YelpAPIClient, YelpBusiness, YelpSearchResult
from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


class ServiceStatus(str, Enum):
    """API service status."""
    
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    DISABLED = "disabled"


class ProviderType(str, Enum):
    """API provider types."""
    
    GEOCODING = "geocoding"
    BUSINESS_SEARCH = "business_search"
    PLACE_DETAILS = "place_details"


class ServiceHealth(BaseModel):
    """Service health information."""
    
    service_name: str
    status: ServiceStatus
    last_check: datetime
    response_time_ms: Optional[float] = None
    error_count: int = 0
    success_count: int = 0
    success_rate: float = 0.0
    circuit_breaker_open: bool = False
    rate_limited: bool = False
    last_error: Optional[str] = None
    last_success: Optional[datetime] = None
    
    @property
    def is_available(self) -> bool:
        """Check if service is available for requests."""
        return self.status in [ServiceStatus.HEALTHY, ServiceStatus.DEGRADED] and not self.circuit_breaker_open


class ProviderConfig(BaseModel):
    """Configuration for API providers."""
    
    enabled: bool = True
    priority: int = Field(default=1, ge=1, le=10)  # Lower = higher priority
    timeout: int = Field(default=30, ge=5, le=300)
    max_retries: int = Field(default=3, ge=0, le=10)
    cache_ttl: int = Field(default=3600, ge=60, le=86400)
    health_check_interval: int = Field(default=300, ge=60, le=1800)  # 5 minutes
    
    # Provider-specific settings
    google_pricing_tier: PricingTier = PricingTier.BASIC
    yelp_medical_only: bool = True
    osm_country_codes: str = "us"


class APIClientManager:
    """
    Centralized manager for all external API clients.
    
    Features:
    - Health monitoring for all services
    - Automatic failover between providers
    - Metrics aggregation and reporting
    - Configuration validation and testing
    - Circuit breaker coordination
    - Rate limit management
    """
    
    def __init__(
        self,
        config: Optional[ProviderConfig] = None,
        health_check_enabled: bool = True,
    ):
        self.config = config or ProviderConfig()
        self.health_check_enabled = health_check_enabled
        
        # Service health tracking
        self.service_health: Dict[str, ServiceHealth] = {}
        self.health_check_tasks: Set[asyncio.Task] = set()
        
        # API clients
        self._google_client: Optional[GooglePlacesClient] = None
        self._osm_client: Optional[OpenStreetMapClient] = None
        self._yelp_client: Optional[YelpAPIClient] = None
        
        # Provider chains for failover
        self.geocoding_providers = ["google", "osm"]
        self.business_search_providers = ["yelp", "google"]
        self.place_details_providers = ["google", "yelp"]
        
        # Settings
        self.settings = get_settings()
    
    async def __aenter__(self):
        """Async context manager entry."""
        await self.initialize()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        await self.shutdown()
    
    async def initialize(self):
        """Initialize all API clients and start health monitoring."""
        logger.info("Initializing API client manager")
        
        # Initialize clients
        await self._initialize_clients()
        
        # Start health monitoring
        if self.health_check_enabled:
            await self._start_health_monitoring()
        
        logger.info("API client manager initialized successfully")
    
    async def shutdown(self):
        """Shutdown all clients and health monitoring."""
        logger.info("Shutting down API client manager")
        
        # Stop health monitoring
        for task in self.health_check_tasks:
            task.cancel()
        
        if self.health_check_tasks:
            await asyncio.gather(*self.health_check_tasks, return_exceptions=True)
        
        # Close clients
        if self._google_client:
            await self._google_client.__aexit__(None, None, None)
        if self._osm_client:
            await self._osm_client.__aexit__(None, None, None)
        if self._yelp_client:
            await self._yelp_client.__aexit__(None, None, None)
        
        logger.info("API client manager shutdown complete")
    
    async def _initialize_clients(self):
        """Initialize all API clients with configuration."""
        try:
            # Initialize Google Places client
            if self.settings.GOOGLE_PLACES_API_KEY:
                self._google_client = GooglePlacesClient(
                    api_key=self.settings.GOOGLE_PLACES_API_KEY,
                    pricing_tier=self.config.google_pricing_tier,
                    timeout=self.config.timeout,
                    max_retries=self.config.max_retries,
                    cache_ttl_seconds=self.config.cache_ttl,
                )
                await self._google_client.__aenter__()
                logger.info("Google Places client initialized")
            else:
                logger.warning("Google Places API key not configured")
            
            # Initialize OpenStreetMap client
            self._osm_client = OpenStreetMapClient(
                timeout=self.config.timeout,
                max_retries=self.config.max_retries,
                cache_ttl_seconds=self.config.cache_ttl,
            )
            await self._osm_client.__aenter__()
            logger.info("OpenStreetMap client initialized")
            
            # Initialize Yelp client
            if self.settings.YELP_API_KEY:
                self._yelp_client = YelpAPIClient(
                    api_key=self.settings.YELP_API_KEY,
                    timeout=self.config.timeout,
                    max_retries=self.config.max_retries,
                    cache_ttl_seconds=self.config.cache_ttl,
                )
                await self._yelp_client.__aenter__()
                logger.info("Yelp API client initialized")
            else:
                logger.warning("Yelp API key not configured")
        
        except Exception as e:
            logger.error(f"Failed to initialize API clients: {e}")
            raise
    
    async def _start_health_monitoring(self):
        """Start background health monitoring tasks."""
        logger.info("Starting health monitoring")
        
        # Create health monitoring tasks for each service
        if self._google_client:
            task = asyncio.create_task(self._monitor_service_health("google"))
            self.health_check_tasks.add(task)
        
        if self._osm_client:
            task = asyncio.create_task(self._monitor_service_health("osm"))
            self.health_check_tasks.add(task)
        
        if self._yelp_client:
            task = asyncio.create_task(self._monitor_service_health("yelp"))
            self.health_check_tasks.add(task)
        
        # Initialize service health records
        for service in ["google", "osm", "yelp"]:
            if self._get_client(service):
                self.service_health[service] = ServiceHealth(
                    service_name=service,
                    status=ServiceStatus.HEALTHY,
                    last_check=datetime.now(),
                )
    
    async def _monitor_service_health(self, service_name: str):
        """Monitor health of a specific service."""
        logger.debug(f"Starting health monitoring for {service_name}")
        
        while True:
            try:
                await asyncio.sleep(self.config.health_check_interval)
                await self._check_service_health(service_name)
            except asyncio.CancelledError:
                logger.debug(f"Health monitoring cancelled for {service_name}")
                break
            except Exception as e:
                logger.error(f"Health monitoring error for {service_name}: {e}")
    
    async def _check_service_health(self, service_name: str):
        """Perform health check for a service."""
        client = self._get_client(service_name)
        if not client:
            return
        
        start_time = datetime.now()
        health = self.service_health.get(service_name)
        if not health:
            return
        
        try:
            # Perform service-specific health check
            if service_name == "google":
                # Simple geocoding test
                await client.geocode("San Francisco, CA", use_cache=False)
            elif service_name == "osm":
                # Simple geocoding test
                await client.geocode("San Francisco, CA", limit=1, use_cache=False)
            elif service_name == "yelp":
                # Simple business search test
                await client.search_businesses(
                    term="restaurant",
                    location="San Francisco, CA",
                    limit=1,
                    use_cache=False,
                )
            
            # Health check successful
            response_time = (datetime.now() - start_time).total_seconds() * 1000
            health.response_time_ms = response_time
            health.success_count += 1
            health.last_success = datetime.now()
            health.circuit_breaker_open = False
            health.rate_limited = False
            health.last_error = None
            
            # Update status based on response time
            if response_time < 1000:  # < 1 second
                health.status = ServiceStatus.HEALTHY
            elif response_time < 5000:  # < 5 seconds
                health.status = ServiceStatus.DEGRADED
            else:
                health.status = ServiceStatus.UNHEALTHY
        
        except CircuitBreakerError:
            health.circuit_breaker_open = True
            health.status = ServiceStatus.UNHEALTHY
            health.error_count += 1
            health.last_error = "Circuit breaker open"
        
        except RateLimitError as e:
            health.rate_limited = True
            if e.daily_limit_reached:
                health.status = ServiceStatus.DISABLED
            else:
                health.status = ServiceStatus.DEGRADED
            health.error_count += 1
            health.last_error = str(e)
        
        except Exception as e:
            health.error_count += 1
            health.last_error = str(e)
            health.status = ServiceStatus.UNHEALTHY
        
        finally:
            health.last_check = datetime.now()
            health.success_rate = health.success_count / max(health.success_count + health.error_count, 1)
        
        # Log health status changes
        if health.status != ServiceStatus.HEALTHY:
            logger.warning(
                f"Service health degraded",
                service=service_name,
                status=health.status.value,
                error=health.last_error,
            )
    
    def _get_client(self, service_name: str) -> Optional[Union[GooglePlacesClient, OpenStreetMapClient, YelpAPIClient]]:
        """Get client instance by service name."""
        if service_name == "google":
            return self._google_client
        elif service_name == "osm":
            return self._osm_client
        elif service_name == "yelp":
            return self._yelp_client
        return None
    
    def _get_healthy_providers(self, provider_type: ProviderType) -> List[str]:
        """Get list of healthy providers for a specific type."""
        if provider_type == ProviderType.GEOCODING:
            candidates = self.geocoding_providers
        elif provider_type == ProviderType.BUSINESS_SEARCH:
            candidates = self.business_search_providers
        elif provider_type == ProviderType.PLACE_DETAILS:
            candidates = self.place_details_providers
        else:
            return []
        
        healthy_providers = []
        for provider in candidates:
            health = self.service_health.get(provider)
            if health and health.is_available and self._get_client(provider):
                healthy_providers.append(provider)
        
        # Sort by priority (lower number = higher priority)
        return sorted(healthy_providers, key=lambda p: self.config.priority)
    
    async def geocode_address(
        self,
        address: str,
        preferred_provider: Optional[str] = None,
        use_cache: bool = True,
    ) -> Tuple[Optional[Union[GooglePlace, OSMGeocodingResult]], str]:
        """
        Geocode an address with automatic failover.
        
        Args:
            address: Address to geocode
            preferred_provider: Preferred provider to try first
            use_cache: Whether to use cached results
            
        Returns:
            Tuple of (result, provider_used) or (None, error_message)
        """
        if not address or not address.strip():
            return None, "Address cannot be empty"
        
        # Get available providers
        providers = self._get_healthy_providers(ProviderType.GEOCODING)
        
        # Try preferred provider first if specified and available
        if preferred_provider and preferred_provider in providers:
            providers.remove(preferred_provider)
            providers.insert(0, preferred_provider)
        
        if not providers:
            return None, "No healthy geocoding providers available"
        
        last_error = None
        for provider in providers:
            try:
                client = self._get_client(provider)
                if not client:
                    continue
                
                logger.debug(f"Attempting geocoding with {provider}")
                
                if provider == "google":
                    results = await client.geocode(address, use_cache=use_cache)
                    if results:
                        return results[0], provider
                elif provider == "osm":
                    results = await client.geocode(address, limit=1, use_cache=use_cache)
                    if results:
                        return results[0], provider
            
            except RateLimitError as e:
                logger.warning(f"Rate limit hit for {provider}: {e}")
                last_error = str(e)
                continue
            except APIError as e:
                logger.warning(f"API error from {provider}: {e}")
                last_error = str(e)
                if not e.retryable:
                    break
                continue
            except Exception as e:
                logger.error(f"Unexpected error from {provider}: {e}")
                last_error = str(e)
                continue
        
        return None, f"All geocoding providers failed. Last error: {last_error}"
    
    async def search_businesses(
        self,
        query: Optional[str] = None,
        location: Optional[str] = None,
        latitude: Optional[float] = None,
        longitude: Optional[float] = None,
        radius: Optional[int] = None,
        limit: int = 20,
        preferred_provider: Optional[str] = None,
        medical_only: bool = False,
        use_cache: bool = True,
    ) -> Tuple[Optional[Union[YelpSearchResult, List[GooglePlace]]], str]:
        """
        Search for businesses with automatic failover.
        
        Args:
            query: Search query
            location: Location to search in
            latitude: Latitude for location-based search
            longitude: Longitude for location-based search
            radius: Search radius in meters
            limit: Number of results
            preferred_provider: Preferred provider to try first
            medical_only: Filter for medical businesses only
            use_cache: Whether to use cached results
            
        Returns:
            Tuple of (results, provider_used) or (None, error_message)
        """
        # Validate location parameters
        if not any([location, (latitude and longitude)]):
            return None, "Either location or coordinates must be provided"
        
        # Get available providers
        providers = self._get_healthy_providers(ProviderType.BUSINESS_SEARCH)
        
        # Try preferred provider first if specified and available
        if preferred_provider and preferred_provider in providers:
            providers.remove(preferred_provider)
            providers.insert(0, preferred_provider)
        
        if not providers:
            return None, "No healthy business search providers available"
        
        last_error = None
        for provider in providers:
            try:
                client = self._get_client(provider)
                if not client:
                    continue
                
                logger.debug(f"Attempting business search with {provider}")
                
                if provider == "yelp":
                    result = await client.search_businesses(
                        term=query,
                        location=location,
                        latitude=latitude,
                        longitude=longitude,
                        radius=radius,
                        limit=limit,
                        medical_only=medical_only,
                        use_cache=use_cache,
                    )
                    if result.businesses:
                        return result, provider
                elif provider == "google":
                    if query:
                        result = await client.text_search(
                            query=query,
                            location=location,
                            latitude=latitude,
                            longitude=longitude,
                            radius=radius,
                            use_cache=use_cache,
                        )
                    else:
                        result = await client.nearby_search(
                            latitude=latitude or 0,
                            longitude=longitude or 0,
                            radius=radius or 1500,
                            use_cache=use_cache,
                        )
                    
                    if result.results:
                        return result.results[:limit], provider
            
            except RateLimitError as e:
                logger.warning(f"Rate limit hit for {provider}: {e}")
                last_error = str(e)
                continue
            except APIError as e:
                logger.warning(f"API error from {provider}: {e}")
                last_error = str(e)
                if not e.retryable:
                    break
                continue
            except Exception as e:
                logger.error(f"Unexpected error from {provider}: {e}")
                last_error = str(e)
                continue
        
        return None, f"All business search providers failed. Last error: {last_error}"
    
    async def get_place_details(
        self,
        place_id: str,
        provider: str,
        use_cache: bool = True,
    ) -> Tuple[Optional[Union[GooglePlace, YelpBusiness]], str]:
        """
        Get detailed place information.
        
        Args:
            place_id: Place/business ID
            provider: Provider to use (google, yelp)
            use_cache: Whether to use cached results
            
        Returns:
            Tuple of (details, provider_used) or (None, error_message)
        """
        if not place_id:
            return None, "Place ID cannot be empty"
        
        client = self._get_client(provider)
        if not client:
            return None, f"Provider {provider} not available"
        
        # Check if provider is healthy
        health = self.service_health.get(provider)
        if not health or not health.is_available:
            return None, f"Provider {provider} is not healthy"
        
        try:
            logger.debug(f"Getting place details from {provider}")
            
            if provider == "google":
                result = await client.get_place_details(place_id, use_cache=use_cache)
                return result, provider
            elif provider == "yelp":
                result = await client.get_business_details(place_id, use_cache=use_cache)
                return result, provider
            else:
                return None, f"Unsupported provider: {provider}"
        
        except Exception as e:
            logger.error(f"Failed to get place details from {provider}: {e}")
            return None, str(e)
    
    def get_service_health(self, service_name: Optional[str] = None) -> Union[ServiceHealth, Dict[str, ServiceHealth]]:
        """Get health information for services."""
        if service_name:
            return self.service_health.get(service_name)
        return self.service_health.copy()
    
    def get_aggregated_metrics(self) -> Dict[str, Any]:
        """Get aggregated metrics from all services."""
        total_requests = 0
        total_successes = 0
        total_errors = 0
        total_response_time = 0.0
        service_count = 0
        
        service_metrics = {}
        
        for service_name, health in self.service_health.items():
            client = self._get_client(service_name)
            if client and hasattr(client, 'metrics'):
                metrics = client.metrics.get_stats()
                service_metrics[service_name] = {
                    **metrics,
                    "health_status": health.status.value,
                    "is_available": health.is_available,
                    "last_check": health.last_check.isoformat(),
                }
                
                total_requests += metrics.get("request_count", 0)
                total_successes += metrics.get("success_count", 0)
                total_errors += metrics.get("error_count", 0)
                total_response_time += metrics.get("average_response_time", 0)
                service_count += 1
        
        return {
            "aggregated": {
                "total_requests": total_requests,
                "total_successes": total_successes,
                "total_errors": total_errors,
                "overall_success_rate": total_successes / max(total_requests, 1),
                "average_response_time": total_response_time / max(service_count, 1),
                "healthy_services": sum(1 for h in self.service_health.values() if h.is_available),
                "total_services": len(self.service_health),
            },
            "services": service_metrics,
        }
    
    async def validate_configuration(self) -> Dict[str, Any]:
        """Validate API client configuration."""
        validation_results = {
            "overall_status": "healthy",
            "services": {},
            "recommendations": [],
        }
        
        # Test each service
        for service_name in ["google", "osm", "yelp"]:
            client = self._get_client(service_name)
            if not client:
                validation_results["services"][service_name] = {
                    "status": "disabled",
                    "message": "Client not initialized (API key missing?)",
                }
                continue
            
            try:
                # Perform validation test
                if service_name == "google":
                    await client.geocode("Test Address", use_cache=False)
                elif service_name == "osm":
                    await client.geocode("Test Address", limit=1, use_cache=False)
                elif service_name == "yelp":
                    await client.search_businesses(
                        term="test",
                        location="San Francisco",
                        limit=1,
                        use_cache=False,
                    )
                
                validation_results["services"][service_name] = {
                    "status": "healthy",
                    "message": "Configuration valid",
                }
            
            except RateLimitError:
                validation_results["services"][service_name] = {
                    "status": "rate_limited",
                    "message": "Rate limit reached (configuration valid)",
                }
            except APIError as e:
                validation_results["services"][service_name] = {
                    "status": "error",
                    "message": str(e),
                }
                validation_results["overall_status"] = "degraded"
            except Exception as e:
                validation_results["services"][service_name] = {
                    "status": "error",
                    "message": f"Unexpected error: {e}",
                }
                validation_results["overall_status"] = "unhealthy"
        
        # Generate recommendations
        healthy_count = sum(1 for s in validation_results["services"].values() if s["status"] == "healthy")
        if healthy_count == 0:
            validation_results["overall_status"] = "unhealthy"
            validation_results["recommendations"].append("No API services are healthy - check API keys and network connectivity")
        elif healthy_count < 2:
            validation_results["recommendations"].append("Consider configuring additional API providers for better redundancy")
        
        return validation_results