# External API Integration System

Comprehensive external API client system for ClinicLead CRM providing geocoding, business information, and competitive analysis capabilities.

## Overview

The external API system provides:

- **OpenStreetMap/Nominatim**: Free geocoding with 1 req/sec rate limiting
- **Yelp Fusion API**: Business information and reviews with 5000 req/day quota
- **Google Places API**: Enhanced location data with configurable pricing tiers
- **Rate Limiting**: Token bucket algorithm with circuit breaker patterns
- **Caching**: Redis-based response caching with configurable TTL
- **Health Monitoring**: Automatic health checks and failover logic
- **Quality Assessment**: Intelligent quality scoring for geocoding results

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│  API Clients    │────│  Client Manager  │────│  Service Layer  │
│                 │    │                  │    │                 │
│ • OpenStreetMap │    │ • Health Monitor │    │ • Geocoding     │
│ • Yelp Fusion   │    │ • Failover Logic │    │ • Enrichment    │
│ • Google Places │    │ • Metrics        │    │ • Integration   │
└─────────────────┘    └──────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌──────────────────┐
                    │  Infrastructure  │
                    │                  │
                    │ • Rate Limiting  │
                    │ • Circuit Breaker│
                    │ • Redis Caching  │
                    │ • Error Handling │
                    └──────────────────┘
```

## Quick Start

### Basic Usage

```python
from app.external_apis.manager import APIClientManager
from app.external_apis import ProviderConfig

# Initialize API manager
config = ProviderConfig(
    timeout=30,
    max_retries=3,
    google_pricing_tier="basic",
)

async with APIClientManager(config=config) as manager:
    # Geocode an address with automatic failover
    result, provider = await manager.geocode_address(
        "123 Main Street, San Francisco, CA"
    )
    
    # Search for businesses
    businesses, provider = await manager.search_businesses(
        query="medical clinic",
        location="San Francisco, CA",
        medical_only=True,
    )
```

### Service Integration

```python
from app.services.geocoding import GeocodingService
from app.services.enrichment import EnrichmentService

async with APIClientManager() as manager:
    # High-level geocoding service
    async with GeocodingService(session, manager) as geo_service:
        result = await geo_service.geocode_address(
            "123 Main Street, San Francisco, CA",
            quality_threshold=0.8
        )
    
    # Business enrichment service
    async with EnrichmentService(session, manager) as enrich_service:
        success = await enrich_service.enrich_clinic_data(
            clinic,
            include_reviews=True
        )
```

## API Clients

### OpenStreetMap Client

Free geocoding service with comprehensive address normalization.

```python
from app.external_apis.osm import OpenStreetMapClient

async with OpenStreetMapClient() as client:
    # Geocode address
    results = await client.geocode("San Francisco, CA", limit=5)
    
    # Reverse geocode
    result = await client.reverse_geocode(37.7749, -122.4194, zoom=18)
    
    # Bulk geocoding with rate limiting
    results = await client.bulk_geocode(
        addresses=["SF, CA", "NYC, NY", "LA, CA"],
        batch_size=10,
        delay_between_batches=1.0
    )
```

**Features:**
- 1 request/second rate limiting with burst capacity of 5
- Address normalization and validation
- Quality assessment (high/medium/low/unknown)
- 30-day response caching
- Country code filtering (default: US)

### Yelp Fusion API Client

Business information, reviews, and medical category filtering.

```python
from app.external_apis.yelp import YelpAPIClient

async with YelpAPIClient(api_key="your-key") as client:
    # Search businesses
    result = await client.search_businesses(
        term="medical clinic",
        location="San Francisco, CA",
        radius=5000,
        medical_only=True
    )
    
    # Get business details
    business = await client.get_business_details("business-id")
    
    # Get reviews
    reviews = await client.get_business_reviews("business-id")
    
    # Find competitors
    competitors = await client.find_competitors(
        "My Medical Clinic",
        latitude=37.7749,
        longitude=-122.4194,
        radius=10000
    )
```

**Features:**
- 5000 requests/day rate limiting (~208 requests/hour)
- Medical business category filtering
- OAuth 2.0 authentication
- 7-day response caching
- Review and rating collection

### Google Places API Client

Enhanced location data with multiple pricing tiers.

```python
from app.external_apis.google_places import GooglePlacesClient, PricingTier

async with GooglePlacesClient(
    api_key="your-key",
    pricing_tier=PricingTier.BASIC
) as client:
    # Geocoding
    results = await client.geocode("San Francisco, CA")
    
    # Places search
    result = await client.text_search(
        query="medical center",
        location="San Francisco, CA"
    )
    
    # Nearby search
    result = await client.nearby_search(
        latitude=37.7749,
        longitude=-122.4194,
        radius=1500,
        place_type="hospital"
    )
    
    # Place details
    place = await client.get_place_details(
        "place-id",
        fields=["name", "rating", "reviews", "photos"]
    )
    
    # Autocomplete
    predictions = await client.autocomplete(
        "medical clinic san fran",
        types="establishment"
    )
```

**Features:**
- Configurable pricing tiers (Basic/Contact/Atmosphere)
- Advanced rate limiting (50 QPS default)
- Comprehensive place information
- Photo retrieval capabilities
- 24-hour response caching

## Rate Limiting & Circuit Breaker

### Token Bucket Algorithm

```python
from app.external_apis.base import TokenBucket

# Create rate limiter
bucket = TokenBucket(
    capacity=10,        # Burst capacity
    refill_rate=2.0,    # Tokens per second
)

# Consume tokens
if await bucket.consume(1):
    # Make API request
    pass
else:
    # Wait for tokens
    wait_time = await bucket.wait_for_tokens(1)
    await asyncio.sleep(wait_time)
```

### Circuit Breaker Pattern

```python
from app.external_apis.base import CircuitBreaker, APIError

breaker = CircuitBreaker(
    failure_threshold=5,    # Open after 5 failures
    recovery_timeout=30,    # Try again after 30 seconds
)

try:
    result = await breaker.call(api_function, *args)
except CircuitBreakerError:
    # Circuit is open, try alternative
    pass
```

## Caching System

### Redis-based Caching

```python
from app.external_apis.base import CachedAPIClient

class MyAPIClient(CachedAPIClient):
    def __init__(self):
        super().__init__(
            base_url="https://api.example.com",
            cache_ttl_seconds=3600,  # 1 hour
            cache_key_prefix="my_api",
        )

async with MyAPIClient() as client:
    # Cached by default
    result = await client.get("/endpoint")
    
    # Skip cache
    result = await client.get("/endpoint", use_cache=False)
```

**Cache Configuration:**
- **Geocoding Results**: 30-day TTL
- **Business Information**: 7-day TTL  
- **Place Details**: 24-hour TTL
- **Error Responses**: 5-minute TTL

## Health Monitoring

The API Client Manager provides comprehensive health monitoring:

```python
# Get service health
health = manager.get_service_health("google")
print(f"Service: {health.service_name}")
print(f"Status: {health.status}")
print(f"Success Rate: {health.success_rate}")
print(f"Available: {health.is_available}")

# Get aggregated metrics
metrics = manager.get_aggregated_metrics()
print(f"Total Requests: {metrics['aggregated']['total_requests']}")
print(f"Success Rate: {metrics['aggregated']['overall_success_rate']}")
```

### Health Status Levels

- **HEALTHY**: Normal operation, success rate >90%
- **DEGRADED**: Operational but slower response times
- **UNHEALTHY**: High error rates or timeouts
- **DISABLED**: Service unavailable or quota exceeded

## Configuration

### Environment Variables

```bash
# Google Places API
GOOGLE_PLACES_API_KEY=your-google-api-key
GOOGLE_PLACES_PRICING_TIER=basic  # basic|contact|atmosphere

# Yelp Fusion API
YELP_API_KEY=your-yelp-api-key

# OpenStreetMap (no API key required)
OSM_API_BASE_URL=https://nominatim.openstreetmap.org

# Rate Limiting
GOOGLE_PLACES_QPS=50
YELP_DAILY_LIMIT=5000
OSM_REQUESTS_PER_SECOND=1.0

# Circuit Breaker
CIRCUIT_BREAKER_FAILURE_THRESHOLD=5
CIRCUIT_BREAKER_RECOVERY_TIMEOUT=30

# Health Monitoring
ENABLE_API_HEALTH_CHECKS=true
API_HEALTH_CHECK_INTERVAL=300
```

### Provider Configuration

```python
from app.external_apis.manager import ProviderConfig, PricingTier

config = ProviderConfig(
    enabled=True,
    timeout=30,
    max_retries=3,
    cache_ttl=3600,
    health_check_interval=300,
    google_pricing_tier=PricingTier.BASIC,
    yelp_medical_only=True,
    osm_country_codes="us",
)
```

## Error Handling

### Exception Hierarchy

```python
from app.external_apis.base import APIError, RateLimitError, CircuitBreakerError

try:
    result = await client.get("/endpoint")
except RateLimitError as e:
    if e.daily_limit_reached:
        # Wait until next day
        await asyncio.sleep(e.retry_after)
    else:
        # Temporary rate limit
        await asyncio.sleep(e.retry_after or 60)
except CircuitBreakerError as e:
    # Try alternative provider
    alternative_result = await fallback_client.get("/endpoint")
except APIError as e:
    if e.retryable:
        # Retry with exponential backoff
        pass
    else:
        # Permanent error, log and handle
        pass
```

### Failover Chains

The system provides automatic failover between providers:

1. **Geocoding**: Google Places → OpenStreetMap → Cached Results
2. **Business Search**: Yelp → Google Places → Error
3. **Place Details**: Provider-specific (no fallback)

## Integration with ETL Framework

### Celery Tasks

```python
from app.tasks.processing.geocoding_v2 import (
    geocode_clinics_v2,
    enrich_clinic_data_v2,
    analyze_competitors_v2,
)

# Enhanced geocoding task
result = geocode_clinics_v2.delay(
    clinic_ids=[1, 2, 3],
    force_update=False,
    quality_threshold=0.8,
    preferred_provider="google"
)

# Business enrichment task  
result = enrich_clinic_data_v2.delay(
    include_reviews=True,
    include_competitor_analysis=True,
    batch_size=5
)
```

### Service Integration

```python
from app.services.geocoding import GeocodingService
from app.services.enrichment import EnrichmentService

# In your ETL pipeline
async with GeocodingService(session, api_manager) as geo_service:
    stats = await geo_service.batch_geocode_clinics(
        force_update=False,
        batch_size=10,
        quality_threshold=0.7
    )

async with EnrichmentService(session, api_manager) as enrich_service:
    stats = await enrich_service.batch_enrich_clinics(
        include_reviews=True,
        batch_size=5
    )
```

## Monitoring & Metrics

### Key Metrics

- **Request Volume**: Total requests per service
- **Success Rates**: Percentage of successful requests
- **Response Times**: Average and P95 response times
- **Cache Hit Rates**: Percentage of cached responses
- **Circuit Breaker Trips**: Number of circuit breaker activations
- **Quality Scores**: Distribution of geocoding quality assessments

### Performance Targets

- **OpenStreetMap**: <2s response time, >95% success rate
- **Yelp**: <3s response time, >98% success rate, <5000 req/day
- **Google Places**: <1s response time, >99% success rate
- **Cache Hit Rate**: >80% for repeated requests
- **Circuit Breaker**: <1% trip rate under normal conditions

## Testing

Run the comprehensive test suite:

```bash
# Run all external API tests
pytest tests/test_external_apis.py -v

# Run service integration tests
pytest tests/test_services_integration.py -v

# Run with coverage
pytest tests/test_external_apis.py --cov=app.external_apis --cov-report=html
```

## Troubleshooting

### Common Issues

1. **Rate Limit Exceeded**
   - Check daily quotas and usage patterns
   - Implement caching to reduce API calls
   - Consider upgrading API plans

2. **Circuit Breaker Open**
   - Check API service status
   - Review error logs for root cause
   - Verify network connectivity

3. **Low Quality Geocoding**
   - Review address formatting
   - Adjust quality thresholds
   - Use preferred providers for critical data

4. **Cache Issues**
   - Verify Redis connectivity
   - Check cache key generation
   - Monitor cache hit rates

### Debug Mode

Enable detailed logging:

```python
import logging

# Enable debug logging for API clients
logging.getLogger("app.external_apis").setLevel(logging.DEBUG)

# Enable metrics collection
config = ProviderConfig(enable_metrics=True)
```

## Contributing

When adding new API clients:

1. Extend `BaseAPIClient` or `CachedAPIClient`
2. Implement rate limiting and error handling
3. Add comprehensive unit tests
4. Update configuration options
5. Document API-specific features
6. Add integration with the service layer

## License

This module is part of the ClinicLead CRM system and follows the same licensing terms.