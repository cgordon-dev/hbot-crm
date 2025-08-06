"""
Unit tests for external API clients.

Comprehensive test suite for OpenStreetMap, Yelp, Google Places API clients,
and the API client manager with mocking and error handling scenarios.
"""

import asyncio
import json
import pytest
from datetime import datetime, timedelta
from typing import Dict, Any
from unittest.mock import AsyncMock, Mock, patch, MagicMock

import httpx
from pydantic import ValidationError

from app.external_apis.base import (
    BaseAPIClient,
    RateLimitedAPIClient, 
    CachedAPIClient,
    APIError,
    RateLimitError,
    CircuitBreakerError,
    TokenBucket,
    CircuitBreaker,
    CircuitState,
    APIMetrics,
)
from app.external_apis.osm import OpenStreetMapClient, OSMGeocodingResult
from app.external_apis.yelp import YelpAPIClient, YelpBusiness, YelpSearchResult
from app.external_apis.google_places import GooglePlacesClient, GooglePlace, PricingTier
from app.external_apis.manager import APIClientManager, ServiceStatus, ProviderConfig


class MockAPIClient(BaseAPIClient):
    """Mock API client for testing base functionality."""
    
    def _get_default_headers(self) -> Dict[str, str]:
        return {"User-Agent": "Test-Client"}
    
    def _get_auth_headers(self) -> Dict[str, str]:
        return {"Authorization": "Bearer test-token"}


@pytest.fixture
def mock_response():
    """Mock httpx response."""
    response = Mock(spec=httpx.Response)
    response.status_code = 200
    response.is_success = True
    response.headers = {"content-type": "application/json"}
    response.json.return_value = {"status": "OK", "results": []}
    response.text = '{"status": "OK", "results": []}'
    return response


@pytest.fixture
def mock_redis():
    """Mock Redis client."""
    with patch('app.external_apis.base.Redis') as mock_redis_class:
        mock_redis_instance = AsyncMock()
        mock_redis_class.from_url.return_value = mock_redis_instance
        yield mock_redis_instance


class TestTokenBucket:
    """Test token bucket rate limiting algorithm."""
    
    @pytest.mark.asyncio
    async def test_token_consumption(self):
        """Test basic token consumption."""
        bucket = TokenBucket(capacity=5, refill_rate=1.0)
        
        # Should be able to consume initial tokens
        assert await bucket.consume(3) is True
        assert await bucket.consume(2) is True
        
        # Should not be able to consume more tokens
        assert await bucket.consume(1) is False
    
    @pytest.mark.asyncio
    async def test_token_refill(self):
        """Test token refill over time."""
        bucket = TokenBucket(capacity=5, refill_rate=2.0, initial_tokens=0)
        
        # Initially no tokens
        assert await bucket.consume(1) is False
        
        # Wait for refill
        await asyncio.sleep(0.6)  # Should refill ~1.2 tokens
        assert await bucket.consume(1) is True
        assert await bucket.consume(1) is False
    
    @pytest.mark.asyncio
    async def test_wait_for_tokens(self):
        """Test waiting for tokens to be available."""
        bucket = TokenBucket(capacity=5, refill_rate=2.0, initial_tokens=0)
        
        wait_time = await bucket.wait_for_tokens(3)
        assert wait_time == 1.5  # 3 tokens / 2 tokens per second


class TestCircuitBreaker:
    """Test circuit breaker pattern implementation."""
    
    @pytest.mark.asyncio
    async def test_closed_state(self):
        """Test circuit breaker in closed state."""
        breaker = CircuitBreaker(failure_threshold=3)
        
        async def success_func():
            return "success"
        
        result = await breaker.call(success_func)
        assert result == "success"
        assert breaker.state == CircuitState.CLOSED
    
    @pytest.mark.asyncio
    async def test_failure_counting(self):
        """Test failure counting and state transitions."""
        breaker = CircuitBreaker(failure_threshold=2, recovery_timeout=1)
        
        async def failing_func():
            raise APIError("Test error")
        
        # First failure
        with pytest.raises(APIError):
            await breaker.call(failing_func)
        assert breaker.failure_count == 1
        assert breaker.state == CircuitState.CLOSED
        
        # Second failure - should open circuit
        with pytest.raises(APIError):
            await breaker.call(failing_func)
        assert breaker.failure_count == 2
        assert breaker.state == CircuitState.OPEN
    
    @pytest.mark.asyncio
    async def test_open_state(self):
        """Test circuit breaker in open state."""
        breaker = CircuitBreaker(failure_threshold=1, recovery_timeout=1)
        
        async def failing_func():
            raise APIError("Test error")
        
        # Cause failure to open circuit
        with pytest.raises(APIError):
            await breaker.call(failing_func)
        
        # Should now fail fast with CircuitBreakerError
        with pytest.raises(CircuitBreakerError):
            await breaker.call(failing_func)
    
    @pytest.mark.asyncio
    async def test_half_open_recovery(self):
        """Test circuit breaker recovery to half-open state."""
        breaker = CircuitBreaker(failure_threshold=1, recovery_timeout=0.1)
        
        async def failing_func():
            raise APIError("Test error")
        
        async def success_func():
            return "success"
        
        # Open the circuit
        with pytest.raises(APIError):
            await breaker.call(failing_func)
        assert breaker.state == CircuitState.OPEN
        
        # Wait for recovery timeout
        await asyncio.sleep(0.15)
        
        # Should transition to half-open and succeed
        result = await breaker.call(success_func)
        assert result == "success"
        assert breaker.state == CircuitState.CLOSED


class TestAPIMetrics:
    """Test API metrics collection."""
    
    @pytest.mark.asyncio
    async def test_request_recording(self):
        """Test request metrics recording."""
        metrics = APIMetrics()
        
        await metrics.record_request(0.5, success=True)
        await metrics.record_request(1.0, success=False)
        
        stats = metrics.get_stats()
        assert stats['request_count'] == 2
        assert stats['success_count'] == 1
        assert stats['error_count'] == 1
        assert stats['success_rate'] == 0.5
        assert stats['average_response_time'] == 0.75
    
    @pytest.mark.asyncio
    async def test_cache_metrics(self):
        """Test cache metrics recording."""
        metrics = APIMetrics()
        
        await metrics.record_cache_hit()
        await metrics.record_cache_hit()
        await metrics.record_cache_miss()
        
        stats = metrics.get_stats()
        assert stats['cache_hits'] == 2
        assert stats['cache_misses'] == 1
        assert stats['cache_hit_rate'] == 2/3


class TestBaseAPIClient:
    """Test base API client functionality."""
    
    @pytest.mark.asyncio
    async def test_client_initialization(self):
        """Test client initialization."""
        client = MockAPIClient(
            base_url="https://api.example.com",
            timeout=10,
            max_retries=2,
        )
        
        assert client.base_url == "https://api.example.com"
        assert client.timeout == 10
        assert client.max_retries == 2
    
    @pytest.mark.asyncio
    async def test_url_building(self):
        """Test URL building from endpoints."""
        client = MockAPIClient(base_url="https://api.example.com/v1")
        
        assert client._build_url("search") == "https://api.example.com/v1/search"
        assert client._build_url("/search") == "https://api.example.com/v1/search"
    
    @pytest.mark.asyncio
    async def test_header_composition(self):
        """Test header composition."""
        client = MockAPIClient(base_url="https://api.example.com")
        
        headers = {**client._get_default_headers(), **client._get_auth_headers()}
        assert headers["User-Agent"] == "Test-Client"
        assert headers["Authorization"] == "Bearer test-token"
    
    @pytest.mark.asyncio
    async def test_successful_request(self, mock_response):
        """Test successful API request."""
        client = MockAPIClient(base_url="https://api.example.com")
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client_class.return_value = mock_client
            mock_client.request.return_value = mock_response
            
            async with client:
                result = await client.get("/test")
                assert result == {"status": "OK", "results": []}
    
    @pytest.mark.asyncio
    async def test_rate_limit_error_handling(self):
        """Test rate limit error handling."""
        client = MockAPIClient(base_url="https://api.example.com")
        
        # Mock rate limit response
        mock_response = Mock(spec=httpx.Response)
        mock_response.status_code = 429
        mock_response.headers = {"Retry-After": "60"}
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client_class.return_value = mock_client
            mock_client.request.return_value = mock_response
            
            async with client:
                with pytest.raises(RateLimitError) as exc_info:
                    await client.get("/test")
                assert exc_info.value.retry_after == 60
    
    @pytest.mark.asyncio
    async def test_error_response_handling(self):
        """Test API error response handling."""
        client = MockAPIClient(base_url="https://api.example.com")
        
        # Mock error response
        mock_response = Mock(spec=httpx.Response)
        mock_response.status_code = 400
        mock_response.is_success = False
        mock_response.headers = {"content-type": "application/json"}
        mock_response.json.return_value = {"error": "Invalid request"}
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client_class.return_value = mock_client
            mock_client.request.return_value = mock_response
            
            async with client:
                with pytest.raises(APIError) as exc_info:
                    await client.get("/test")
                assert "Invalid request" in str(exc_info.value)
                assert exc_info.value.status_code == 400


class TestRateLimitedAPIClient:
    """Test rate-limited API client."""
    
    @pytest.mark.asyncio
    async def test_rate_limiting(self, mock_response):
        """Test rate limiting functionality."""
        client = RateLimitedAPIClient(
            base_url="https://api.example.com",
            rate_limit_per_second=2.0,
            burst_capacity=3,
        )
        client._get_default_headers = lambda: {"User-Agent": "Test"}
        client._get_auth_headers = lambda: {}
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client_class.return_value = mock_client
            mock_client.request.return_value = mock_response
            
            async with client:
                # Should be able to make 3 requests quickly (burst capacity)
                start_time = asyncio.get_event_loop().time()
                await client.get("/test1")
                await client.get("/test2") 
                await client.get("/test3")
                elapsed = asyncio.get_event_loop().time() - start_time
                
                # Should complete quickly due to burst capacity
                assert elapsed < 1.0
    
    @pytest.mark.asyncio
    async def test_daily_limit_enforcement(self):
        """Test daily limit enforcement."""
        client = RateLimitedAPIClient(
            base_url="https://api.example.com",
            daily_limit=5,
        )
        client._get_default_headers = lambda: {"User-Agent": "Test"}
        client._get_auth_headers = lambda: {}
        
        # Simulate daily limit reached
        client.daily_requests = 5
        
        with pytest.raises(RateLimitError) as exc_info:
            await client._check_daily_limit()
        
        assert exc_info.value.daily_limit_reached is True
        assert exc_info.value.retry_after > 0


class TestCachedAPIClient:
    """Test cached API client."""
    
    @pytest.mark.asyncio
    async def test_cache_key_generation(self, mock_redis):
        """Test cache key generation."""
        client = CachedAPIClient(
            base_url="https://api.example.com",
            cache_key_prefix="test_api",
        )
        client._get_default_headers = lambda: {"User-Agent": "Test"}
        client._get_auth_headers = lambda: {}
        
        key = client._generate_cache_key(
            "GET", 
            "/search", 
            {"q": "test", "limit": 10}
        )
        
        assert key.startswith("test_api:")
        assert len(key.split(":")[1]) == 16  # Hash length
    
    @pytest.mark.asyncio
    async def test_cache_hit(self, mock_redis, mock_response):
        """Test cache hit scenario."""
        mock_redis.get.return_value = json.dumps({"cached": "result"})
        
        client = CachedAPIClient(
            base_url="https://api.example.com",
            cache_ttl_seconds=3600,
        )
        client._get_default_headers = lambda: {"User-Agent": "Test"}
        client._get_auth_headers = lambda: {}
        
        async with client:
            result = await client.get("/test", use_cache=True)
            assert result == {"cached": "result"}
            
            # Should record cache hit
            await asyncio.sleep(0.01)  # Allow metrics to update
            stats = client.metrics.get_stats()
            assert stats['cache_hits'] >= 1
    
    @pytest.mark.asyncio
    async def test_cache_miss(self, mock_redis, mock_response):
        """Test cache miss scenario."""
        mock_redis.get.return_value = None
        
        client = CachedAPIClient(
            base_url="https://api.example.com",
            cache_ttl_seconds=3600,
        )
        client._get_default_headers = lambda: {"User-Agent": "Test"}
        client._get_auth_headers = lambda: {}
        
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client = AsyncMock()
            mock_client_class.return_value = mock_client
            mock_client.request.return_value = mock_response
            
            async with client:
                result = await client.get("/test", use_cache=True)
                assert result == {"status": "OK", "results": []}
                
                # Should record cache miss and cache the result
                mock_redis.setex.assert_called_once()


class TestOpenStreetMapClient:
    """Test OpenStreetMap API client."""
    
    @pytest.fixture
    def osm_response(self):
        """Mock OSM geocoding response."""
        return [{
            "place_id": "12345",
            "lat": "37.7749",
            "lon": "-122.4194",
            "display_name": "San Francisco, CA, USA",
            "osm_type": "way",
            "category": "place",
            "importance": 0.8,
            "address": {
                "city": "San Francisco",
                "state": "California",
                "country": "United States",
                "country_code": "us",
                "postcode": "94102"
            },
            "boundingbox": ["37.7049", "37.8049", "-122.4594", "-122.3794"]
        }]
    
    @pytest.mark.asyncio
    async def test_address_normalization(self):
        """Test address normalization."""
        client = OpenStreetMapClient()
        
        normalized = client._normalize_address("123 Main St, San Francisco, CA")
        assert "street" in normalized.lower()
        assert "main" in normalized.lower()
    
    @pytest.mark.asyncio
    async def test_geocoding(self, osm_response):
        """Test address geocoding."""
        client = OpenStreetMapClient()
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = osm_response
            
            async with client:
                results = await client.geocode("San Francisco, CA")
                assert len(results) == 1
                
                result = results[0]
                assert isinstance(result, OSMGeocodingResult)
                assert result.latitude == 37.7749
                assert result.longitude == -122.4194
                assert result.accuracy in ["high", "medium", "low", "unknown"]
    
    @pytest.mark.asyncio
    async def test_reverse_geocoding(self, osm_response):
        """Test reverse geocoding."""
        client = OpenStreetMapClient()
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = osm_response[0]  # Single result for reverse
            
            async with client:
                result = await client.reverse_geocode(37.7749, -122.4194)
                assert result is not None
                assert isinstance(result, OSMGeocodingResult)
                assert "San Francisco" in result.formatted_address
    
    @pytest.mark.asyncio
    async def test_coordinate_validation(self):
        """Test coordinate validation."""
        client = OpenStreetMapClient()
        
        assert client.validate_coordinates(37.7749, -122.4194) is True
        assert client.validate_coordinates(0, 0) is False
        assert client.validate_coordinates(91, 0) is False
        assert client.validate_coordinates(0, 181) is False
    
    @pytest.mark.asyncio
    async def test_bulk_geocoding(self, osm_response):
        """Test bulk geocoding with rate limiting."""
        client = OpenStreetMapClient()
        
        with patch.object(client, 'geocode') as mock_geocode:
            mock_geocode.return_value = [OSMGeocodingResult(
                latitude=37.7749,
                longitude=-122.4194,
                formatted_address="San Francisco, CA, USA",
                display_name="San Francisco, CA, USA",
                accuracy="high"
            )]
            
            addresses = ["San Francisco, CA", "New York, NY", "Los Angeles, CA"]
            
            async with client:
                results = await client.bulk_geocode(
                    addresses, 
                    batch_size=2, 
                    delay_between_batches=0.1
                )
                
                assert len(results) == 3
                for address, geocode_results in results:
                    assert address in addresses
                    assert len(geocode_results) == 1


class TestYelpAPIClient:
    """Test Yelp API client."""
    
    @pytest.fixture
    def yelp_search_response(self):
        """Mock Yelp search response."""
        return {
            "businesses": [{
                "id": "business-123",
                "alias": "test-clinic",
                "name": "Test Medical Clinic",
                "url": "https://yelp.com/biz/test-clinic",
                "review_count": 42,
                "categories": [
                    {"alias": "doctors", "title": "Doctors"}
                ],
                "rating": 4.5,
                "coordinates": {
                    "latitude": 37.7749,
                    "longitude": -122.4194
                },
                "transactions": [],
                "location": {
                    "address1": "123 Medical St",
                    "city": "San Francisco",
                    "state": "CA",
                    "zip_code": "94102",
                    "display_address": ["123 Medical St", "San Francisco, CA 94102"]
                },
                "phone": "+14155551234",
                "display_phone": "(415) 555-1234",
                "is_closed": False
            }],
            "total": 1,
            "region": {"center": {"latitude": 37.7749, "longitude": -122.4194}}
        }
    
    @pytest.mark.asyncio
    async def test_business_search(self, yelp_search_response):
        """Test business search functionality."""
        client = YelpAPIClient(api_key="test-key")
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = yelp_search_response
            
            async with client:
                result = await client.search_businesses(
                    term="medical clinic",
                    location="San Francisco, CA"
                )
                
                assert isinstance(result, YelpSearchResult)
                assert len(result.businesses) == 1
                
                business = result.businesses[0]
                assert isinstance(business, YelpBusiness)
                assert business.name == "Test Medical Clinic"
                assert business.rating == 4.5
                assert business.coordinates.latitude == 37.7749
    
    @pytest.mark.asyncio
    async def test_medical_category_filtering(self, yelp_search_response):
        """Test medical category filtering."""
        client = YelpAPIClient(api_key="test-key")
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = yelp_search_response
            
            async with client:
                result = await client.search_medical_businesses(
                    location="San Francisco, CA"
                )
                
                assert len(result.businesses) == 1
                # Should have filtered for medical categories
                mock_get.assert_called_once()
                call_args = mock_get.call_args
                assert "medical" in str(call_args) or "doctors" in str(call_args)
    
    @pytest.mark.asyncio
    async def test_business_details(self):
        """Test business details retrieval."""
        client = YelpAPIClient(api_key="test-key")
        
        business_detail = {
            "id": "business-123",
            "name": "Test Medical Clinic",
            "alias": "test-clinic",
            "url": "https://yelp.com/biz/test-clinic",
            "rating": 4.5,
            "review_count": 42,
            "categories": [{"alias": "doctors", "title": "Doctors"}],
            "coordinates": {"latitude": 37.7749, "longitude": -122.4194},
            "location": {
                "address1": "123 Medical St",
                "city": "San Francisco",
                "state": "CA",
                "display_address": ["123 Medical St", "San Francisco, CA 94102"]
            },
            "phone": "+14155551234",
            "display_phone": "(415) 555-1234",
            "is_closed": False,
            "photos": ["https://example.com/photo1.jpg"],
            "hours": [{
                "open": [{"is_overnight": False, "start": "0900", "end": "1700", "day": 1}],
                "hours_type": "REGULAR",
                "is_open_now": True
            }]
        }
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = business_detail
            
            async with client:
                result = await client.get_business_details("business-123")
                
                assert isinstance(result, YelpBusiness)
                assert result.name == "Test Medical Clinic"
                assert len(result.photos) == 1
                assert result.hours is not None
    
    @pytest.mark.asyncio
    async def test_rate_limit_handling(self):
        """Test Yelp rate limit handling."""
        client = YelpAPIClient(api_key="test-key")
        
        # Mock rate limit response
        mock_response = Mock(spec=httpx.Response)
        mock_response.status_code = 429
        mock_response.headers = {}
        
        with patch.object(client, '_handle_response') as mock_handle:
            mock_handle.side_effect = RateLimitError(retry_after=3600)
            
            async with client:
                with pytest.raises(RateLimitError) as exc_info:
                    await client.search_businesses(term="test", location="test")
                
                assert exc_info.value.retry_after == 3600


class TestGooglePlacesClient:
    """Test Google Places API client."""
    
    @pytest.fixture
    def google_geocoding_response(self):
        """Mock Google geocoding response."""
        return {
            "results": [{
                "place_id": "ChIJd8BlQ2BZwokRAFQEcDlJRAI",
                "formatted_address": "San Francisco, CA, USA",
                "geometry": {
                    "location": {"lat": 37.7749295, "lng": -122.4194155},
                    "location_type": "APPROXIMATE"
                },
                "types": ["locality", "political"],
                "address_components": [
                    {"long_name": "San Francisco", "short_name": "SF", "types": ["locality", "political"]},
                    {"long_name": "California", "short_name": "CA", "types": ["administrative_area_level_1", "political"]},
                    {"long_name": "United States", "short_name": "US", "types": ["country", "political"]}
                ]
            }],
            "status": "OK"
        }
    
    @pytest.mark.asyncio
    async def test_geocoding(self, google_geocoding_response):
        """Test Google geocoding."""
        client = GooglePlacesClient(api_key="test-key")
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = google_geocoding_response
            
            async with client:
                results = await client.geocode("San Francisco, CA")
                assert len(results) == 1
                
                result = results[0]
                assert isinstance(result, GooglePlace)
                assert result.place_id == "ChIJd8BlQ2BZwokRAFQEcDlJRAI"
                assert result.latitude == 37.7749295
                assert result.longitude == -122.4194155
    
    @pytest.mark.asyncio
    async def test_places_search(self):
        """Test Places search functionality."""
        client = GooglePlacesClient(api_key="test-key")
        
        search_response = {
            "results": [{
                "place_id": "place-123",
                "name": "Medical Center",
                "formatted_address": "123 Health St, San Francisco, CA",
                "geometry": {
                    "location": {"lat": 37.7749, "lng": -122.4194}
                },
                "types": ["hospital", "health", "establishment"],
                "rating": 4.2,
                "user_ratings_total": 150,
                "business_status": "OPERATIONAL"
            }],
            "status": "OK"
        }
        
        with patch.object(client, 'get') as mock_get:
            mock_get.return_value = search_response
            
            async with client:
                result = await client.text_search(
                    query="medical center",
                    location="San Francisco, CA"
                )
                
                assert len(result.results) == 1
                place = result.results[0]
                assert place.name == "Medical Center"
                assert place.rating == 4.2
    
    @pytest.mark.asyncio
    async def test_pricing_tier_configuration(self):
        """Test pricing tier configuration."""
        # Test different pricing tiers
        basic_client = GooglePlacesClient(
            api_key="test-key", 
            pricing_tier=PricingTier.BASIC
        )
        assert basic_client.pricing_tier == PricingTier.BASIC
        
        contact_client = GooglePlacesClient(
            api_key="test-key", 
            pricing_tier=PricingTier.CONTACT
        )
        assert contact_client.pricing_tier == PricingTier.CONTACT
    
    @pytest.mark.asyncio
    async def test_api_key_in_params(self):
        """Test API key added to request parameters."""
        client = GooglePlacesClient(api_key="test-secret-key")
        
        params = {"query": "test"}
        params_with_key = client._add_api_key(params)
        
        assert params_with_key["key"] == "test-secret-key"
        assert params["query"] == "test"  # Original unchanged


class TestAPIClientManager:
    """Test API client manager."""
    
    @pytest.fixture
    def mock_settings(self):
        """Mock settings with API keys."""
        with patch('app.external_apis.manager.get_settings') as mock_get_settings:
            mock_settings = Mock()
            mock_settings.GOOGLE_PLACES_API_KEY = "google-key"
            mock_settings.YELP_API_KEY = "yelp-key"
            mock_get_settings.return_value = mock_settings
            yield mock_settings
    
    @pytest.mark.asyncio
    async def test_manager_initialization(self, mock_settings):
        """Test manager initialization."""
        config = ProviderConfig(
            google_pricing_tier=PricingTier.BASIC,
            health_check_interval=60,
        )
        
        with patch.multiple(
            'app.external_apis.manager',
            GooglePlacesClient=AsyncMock(),
            OpenStreetMapClient=AsyncMock(), 
            YelpAPIClient=AsyncMock(),
        ):
            manager = APIClientManager(config=config, health_check_enabled=False)
            
            async with manager:
                assert manager.config.google_pricing_tier == PricingTier.BASIC
                assert manager.config.health_check_interval == 60
    
    @pytest.mark.asyncio
    async def test_geocoding_failover(self, mock_settings):
        """Test geocoding provider failover."""
        manager = APIClientManager(health_check_enabled=False)
        
        # Mock Google client to fail
        with patch.object(manager, '_get_client') as mock_get_client:
            google_client = AsyncMock()
            osm_client = AsyncMock()
            
            google_client.geocode.side_effect = APIError("Google API error")
            osm_client.geocode.return_value = [Mock(
                latitude=37.7749,
                longitude=-122.4194,
                formatted_address="San Francisco, CA"
            )]
            
            def client_side_effect(service):
                if service == "google":
                    return google_client
                elif service == "osm":
                    return osm_client
                return None
            
            mock_get_client.side_effect = client_side_effect
            
            # Initialize service health as healthy
            manager.service_health = {
                "google": Mock(is_available=True),
                "osm": Mock(is_available=True),
            }
            
            async with manager:
                result, provider = await manager.geocode_address("San Francisco, CA")
                
                assert result is not None
                assert provider == "osm"  # Should fallback to OSM
    
    @pytest.mark.asyncio
    async def test_service_health_monitoring(self, mock_settings):
        """Test service health monitoring."""
        manager = APIClientManager(health_check_enabled=False)
        
        # Manually set up health records
        manager.service_health["google"] = Mock(
            service_name="google",
            status=ServiceStatus.HEALTHY,
            is_available=True,
            success_count=10,
            error_count=2,
            success_rate=0.83,
        )
        
        health = manager.get_service_health("google")
        assert health.service_name == "google"
        assert health.status == ServiceStatus.HEALTHY
        assert health.success_rate == 0.83
    
    @pytest.mark.asyncio
    async def test_metrics_aggregation(self, mock_settings):
        """Test metrics aggregation."""
        manager = APIClientManager(health_check_enabled=False)
        
        # Mock client metrics
        mock_client = Mock()
        mock_client.metrics.get_stats.return_value = {
            "request_count": 100,
            "success_count": 95,
            "error_count": 5,
            "average_response_time": 0.5,
            "cache_hits": 30,
            "cache_misses": 70,
        }
        
        with patch.object(manager, '_get_client', return_value=mock_client):
            manager.service_health["test"] = Mock(
                status=ServiceStatus.HEALTHY,
                is_available=True,
                last_check=datetime.now(),
            )
            
            metrics = manager.get_aggregated_metrics()
            
            assert "aggregated" in metrics
            assert "services" in metrics
            assert metrics["aggregated"]["total_requests"] == 100
            assert metrics["aggregated"]["overall_success_rate"] == 0.95
    
    @pytest.mark.asyncio
    async def test_configuration_validation(self, mock_settings):
        """Test configuration validation."""
        manager = APIClientManager(health_check_enabled=False)
        
        # Mock successful API calls for validation
        with patch.multiple(
            manager,
            _get_client=Mock(return_value=AsyncMock()),
        ):
            mock_client = manager._get_client.return_value
            mock_client.geocode = AsyncMock(return_value=[Mock()])
            mock_client.search_businesses = AsyncMock(return_value=Mock(businesses=[]))
            
            async with manager:
                validation = await manager.validate_configuration()
                
                assert "overall_status" in validation
                assert "services" in validation
                assert "recommendations" in validation


if __name__ == "__main__":
    pytest.main([__file__, "-v"])