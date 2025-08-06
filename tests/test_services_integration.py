"""
Integration tests for geocoding and enrichment services.

Tests the high-level service interfaces with database integration
and API client coordination.
"""

import pytest
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.clinic import Clinic
from app.models.review import Review
from app.services.geocoding import GeocodingService, GeocodingResult, GeocodingQuality
from app.services.enrichment import EnrichmentService, BusinessEnrichmentData, CompetitorAnalysis
from app.external_apis.manager import APIClientManager
from app.external_apis.osm import OSMGeocodingResult
from app.external_apis.google_places import GooglePlace, GoogleGeometry
from app.external_apis.yelp import YelpBusiness, YelpCoordinates, YelpLocation, YelpCategory


@pytest.fixture
def mock_session():
    """Mock database session."""
    session = AsyncMock(spec=AsyncSession)
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    return session


@pytest.fixture
def mock_api_manager():
    """Mock API client manager."""
    manager = AsyncMock(spec=APIClientManager)
    manager.__aenter__ = AsyncMock(return_value=manager)
    manager.__aexit__ = AsyncMock()
    return manager


@pytest.fixture
def sample_clinic():
    """Sample clinic for testing."""
    return Clinic(
        id=1,
        npi="1234567890",
        name="Test Medical Clinic",
        address_line1="123 Medical Street",
        city="San Francisco",
        state="CA",
        zip_code="94102",
        phone="415-555-1234",
        is_active=True,
    )


@pytest.fixture
def sample_osm_result():
    """Sample OSM geocoding result."""
    return OSMGeocodingResult(
        latitude=37.7749,
        longitude=-122.4194,
        formatted_address="123 Medical Street, San Francisco, CA 94102, USA",
        display_name="123 Medical Street, San Francisco, CA 94102, USA",
        accuracy="high",
        osm_type="way",
        category="building",
    )


@pytest.fixture
def sample_google_result():
    """Sample Google Places result."""
    return GooglePlace(
        place_id="ChIJd8BlQ2BZwokRAFQEcDlJRAI",
        name="Test Medical Clinic",
        formatted_address="123 Medical Street, San Francisco, CA 94102, USA",
        geometry=GoogleGeometry(
            location={"lat": 37.7749, "lng": -122.4194},
            location_type="ROOFTOP",
        ),
        types=["doctor", "health", "establishment"],
        rating=4.5,
        user_ratings_total=42,
    )


@pytest.fixture
def sample_yelp_result():
    """Sample Yelp business result."""
    return YelpBusiness(
        id="test-clinic-sf",
        alias="test-medical-clinic",
        name="Test Medical Clinic",
        url="https://yelp.com/biz/test-medical-clinic",
        review_count=42,
        categories=[YelpCategory(alias="doctors", title="Doctors")],
        rating=4.5,
        coordinates=YelpCoordinates(latitude=37.7749, longitude=-122.4194),
        location=YelpLocation(
            address1="123 Medical Street",
            city="San Francisco",
            state="CA",
            zip_code="94102",
            display_address=["123 Medical Street", "San Francisco, CA 94102"],
        ),
        phone="+14155551234",
        display_phone="(415) 555-1234",
        is_closed=False,
    )


class TestGeocodingService:
    """Test geocoding service functionality."""
    
    @pytest.mark.asyncio
    async def test_address_normalization(self, mock_session, mock_api_manager):
        """Test address input normalization."""
        service = GeocodingService(mock_session, mock_api_manager)
        
        # Test various address formats
        assert service._normalize_address_input("123 Main St, SF, CA, USA") == "123 Main St, SF, CA"
        assert service._normalize_address_input("  456   Oak   Ave  ") == "456 Oak Ave"
        assert service._normalize_address_input("") == ""
    
    @pytest.mark.asyncio
    async def test_clinic_address_formatting(self, mock_session, mock_api_manager, sample_clinic):
        """Test clinic address formatting."""
        service = GeocodingService(mock_session, mock_api_manager)
        
        formatted = service._format_clinic_address(sample_clinic)
        expected = "123 Medical Street, San Francisco, CA, 94102"
        assert formatted == expected
    
    @pytest.mark.asyncio
    async def test_geocoding_quality_assessment(self, mock_session, mock_api_manager, sample_osm_result):
        """Test geocoding quality assessment."""
        service = GeocodingService(mock_session, mock_api_manager)
        
        quality = service._assess_quality(
            result=sample_osm_result,
            original_address="123 Medical Street, San Francisco, CA",
            provider="osm",
        )
        
        assert isinstance(quality, GeocodingQuality)
        assert 0 <= quality.accuracy_score <= 1
        assert 0 <= quality.confidence_score <= 1
        assert 0 <= quality.address_match_score <= 1
        assert 0 <= quality.provider_reliability <= 1
        assert 0 <= quality.overall_score <= 1
    
    @pytest.mark.asyncio
    async def test_successful_geocoding(self, mock_session, mock_api_manager, sample_osm_result):
        """Test successful address geocoding."""
        mock_api_manager.geocode_address.return_value = (sample_osm_result, "osm")
        
        service = GeocodingService(mock_session, mock_api_manager)
        
        result = await service.geocode_address("123 Medical Street, San Francisco, CA")
        
        assert isinstance(result, GeocodingResult)
        assert result.latitude == 37.7749
        assert result.longitude == -122.4194
        assert result.provider == "osm"
        assert result.accuracy == "high"
        assert result.quality.overall_score > 0
    
    @pytest.mark.asyncio
    async def test_geocoding_failure(self, mock_session, mock_api_manager):
        """Test geocoding failure handling."""
        mock_api_manager.geocode_address.return_value = (None, "No providers available")
        
        service = GeocodingService(mock_session, mock_api_manager)
        
        result = await service.geocode_address("Invalid Address")
        assert result is None
    
    @pytest.mark.asyncio
    async def test_quality_threshold_filtering(self, mock_session, mock_api_manager, sample_osm_result):
        """Test quality threshold filtering."""
        # Mock a low-quality result
        mock_api_manager.geocode_address.return_value = (sample_osm_result, "osm")
        
        service = GeocodingService(mock_session, mock_api_manager)
        
        # Mock quality assessment to return low score
        with patch.object(service, '_assess_quality') as mock_assess:
            mock_assess.return_value = GeocodingQuality(
                accuracy_score=0.3,
                confidence_score=0.3,
                address_match_score=0.3,
                provider_reliability=0.3,
            )
            
            result = await service.geocode_address(
                "123 Medical Street, San Francisco, CA",
                quality_threshold=0.8  # High threshold
            )
            
            assert result is None  # Should be filtered out
    
    @pytest.mark.asyncio
    async def test_clinic_geocoding(self, mock_session, mock_api_manager, sample_clinic, sample_osm_result):
        """Test clinic geocoding with database update."""
        mock_api_manager.geocode_address.return_value = (sample_osm_result, "osm")
        
        service = GeocodingService(mock_session, mock_api_manager)
        
        success = await service.geocode_clinic(sample_clinic)
        
        assert success is True
        assert sample_clinic.latitude == 37.7749
        assert sample_clinic.longitude == -122.4194
        assert sample_clinic.geocoding_service == "osm"
        assert sample_clinic.geocoded_at is not None
        assert sample_clinic.geocoding_metadata is not None
        
        # Verify commit was called
        mock_session.commit.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_clinic_geocoding_with_existing_coordinates(
        self, mock_session, mock_api_manager, sample_clinic
    ):
        """Test clinic geocoding when coordinates already exist."""
        # Set existing coordinates
        sample_clinic.latitude = 37.7749
        sample_clinic.longitude = -122.4194
        sample_clinic.geocoded_at = datetime.utcnow()
        
        service = GeocodingService(mock_session, mock_api_manager)
        
        success = await service.geocode_clinic(sample_clinic, force_update=False)
        
        # Should return True without calling API
        assert success is True
        mock_api_manager.geocode_address.assert_not_called()
    
    @pytest.mark.asyncio
    async def test_coordinate_validation(self, mock_session, mock_api_manager):
        """Test coordinate validation."""
        service = GeocodingService(mock_session, mock_api_manager)
        
        # Valid coordinates
        assert service._validate_coordinates(37.7749, -122.4194) is True
        
        # Invalid coordinates
        assert service._validate_coordinates(91, 0) is False  # Invalid latitude
        assert service._validate_coordinates(0, 181) is False  # Invalid longitude
        assert service._validate_coordinates(0, 0) is False  # Origin point
    
    @pytest.mark.asyncio
    async def test_batch_geocoding_statistics(self, mock_session, mock_api_manager):
        """Test batch geocoding statistics collection."""
        # Mock database query
        mock_clinic1 = Mock()
        mock_clinic1.id = 1
        mock_clinic1.is_active = True
        mock_clinic1.latitude = 37.7749
        mock_clinic1.longitude = -122.4194
        mock_clinic1.geocoded_at = datetime.utcnow()
        mock_clinic1.geocoding_service = "google"
        mock_clinic1.geocoding_metadata = {"quality_score": 0.9}
        
        mock_clinic2 = Mock()
        mock_clinic2.id = 2
        mock_clinic2.is_active = True
        mock_clinic2.latitude = None
        mock_clinic2.longitude = None
        mock_clinic2.geocoded_at = None
        mock_clinic2.geocoding_service = None
        mock_clinic2.geocoding_metadata = None
        
        mock_result = Mock()
        mock_result.scalars.return_value.all.return_value = [mock_clinic1, mock_clinic2]
        mock_session.execute.return_value = mock_result
        
        service = GeocodingService(mock_session, mock_api_manager)
        
        stats = await service.get_geocoding_statistics()
        
        assert stats["total_clinics"] == 2
        assert stats["geocoded_clinics"] == 1
        assert stats["geocoding_rate"] == 0.5
        assert "google" in stats["provider_usage"]
        assert stats["quality_distribution"]["high"] == 1


class TestEnrichmentService:
    """Test enrichment service functionality."""
    
    @pytest.mark.asyncio
    async def test_business_name_normalization(self, mock_session, mock_api_manager):
        """Test business name normalization."""
        service = EnrichmentService(mock_session, mock_api_manager)
        
        assert service._normalize_business_name("Test Clinic, LLC") == "Test Clinic"
        assert service._normalize_business_name("Dr. Smith Medical, Inc.") == "Dr. Smith Medical"
        assert service._normalize_business_name("  Health Center  ") == "Health Center"
    
    @pytest.mark.asyncio
    async def test_business_data_parsing_yelp(self, mock_session, mock_api_manager, sample_yelp_result):
        """Test business data parsing from Yelp."""
        service = EnrichmentService(mock_session, mock_api_manager)
        
        parsed = service._parse_business_data(sample_yelp_result, "yelp")
        
        assert isinstance(parsed, BusinessEnrichmentData)
        assert parsed.name == "Test Medical Clinic"
        assert parsed.provider == "yelp"
        assert parsed.external_id == "test-clinic-sf"
        assert parsed.rating == 4.5
        assert parsed.review_count == 42
        assert parsed.latitude == 37.7749
        assert parsed.longitude == -122.4194
    
    @pytest.mark.asyncio
    async def test_business_data_parsing_google(self, mock_session, mock_api_manager, sample_google_result):
        """Test business data parsing from Google."""
        service = EnrichmentService(mock_session, mock_api_manager)
        
        parsed = service._parse_business_data(sample_google_result, "google")
        
        assert isinstance(parsed, BusinessEnrichmentData)
        assert parsed.name == "Test Medical Clinic"
        assert parsed.provider == "google"
        assert parsed.external_id == "ChIJd8BlQ2BZwokRAFQEcDlJRAI"
        assert parsed.rating == 4.5
        assert parsed.latitude == 37.7749
        assert parsed.longitude == -122.4194
    
    @pytest.mark.asyncio
    async def test_business_search(self, mock_session, mock_api_manager, sample_yelp_result):
        """Test business search functionality."""
        from app.external_apis.yelp import YelpSearchResult
        
        search_result = YelpSearchResult(
            businesses=[sample_yelp_result],
            total=1,
        )
        mock_api_manager.search_businesses.return_value = (search_result, "yelp")
        
        service = EnrichmentService(mock_session, mock_api_manager)
        
        businesses = await service.search_business_by_name(
            "Test Medical Clinic",
            location="San Francisco, CA"
        )
        
        assert len(businesses) == 1
        assert businesses[0].name == "Test Medical Clinic"
        assert businesses[0].provider == "yelp"
    
    @pytest.mark.asyncio
    async def test_clinic_enrichment(self, mock_session, mock_api_manager, sample_clinic, sample_yelp_result):
        """Test clinic data enrichment."""
        from app.external_apis.yelp import YelpSearchResult
        
        # Mock geocoding service
        mock_geocoding_service = AsyncMock()
        mock_geocoding_service.__aenter__ = AsyncMock(return_value=mock_geocoding_service)
        mock_geocoding_service.__aexit__ = AsyncMock()
        
        # Set clinic coordinates
        sample_clinic.latitude = 37.7749
        sample_clinic.longitude = -122.4194
        
        # Mock business search
        search_result = YelpSearchResult(businesses=[sample_yelp_result], total=1)
        mock_api_manager.search_businesses.return_value = (search_result, "yelp")
        
        service = EnrichmentService(
            mock_session, 
            mock_api_manager, 
            mock_geocoding_service
        )
        
        success = await service.enrich_clinic_data(sample_clinic)
        
        assert success is True
        assert sample_clinic.phone == "+14155551234"
        assert sample_clinic.rating == 4.5
        assert sample_clinic.review_count == 42
        assert sample_clinic.enrichment_metadata is not None
        
        # Verify enrichment metadata
        enrichment_data = sample_clinic.enrichment_metadata
        assert enrichment_data["provider"] == "yelp"
        assert enrichment_data["external_id"] == "test-clinic-sf"
        assert "business_data" in enrichment_data
        
        mock_session.commit.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_clinic_enrichment_without_coordinates(
        self, mock_session, mock_api_manager, sample_clinic, sample_osm_result
    ):
        """Test clinic enrichment when geocoding is needed first."""
        # Mock geocoding service
        mock_geocoding_service = AsyncMock()
        mock_geocoding_service.__aenter__ = AsyncMock(return_value=mock_geocoding_service)
        mock_geocoding_service.__aexit__ = AsyncMock()
        mock_geocoding_service.geocode_clinic.return_value = True
        
        # Set up clinic without coordinates
        sample_clinic.latitude = None
        sample_clinic.longitude = None
        
        service = EnrichmentService(
            mock_session, 
            mock_api_manager, 
            mock_geocoding_service
        )
        
        # Mock no business found
        mock_api_manager.search_businesses.return_value = ([], "No businesses found")
        
        success = await service.enrich_clinic_data(sample_clinic)
        
        # Should call geocoding first
        mock_geocoding_service.geocode_clinic.assert_called_once_with(sample_clinic)
        
        # Should fail due to no business information
        assert success is False
    
    @pytest.mark.asyncio
    async def test_competitor_analysis(self, mock_session, mock_api_manager, sample_clinic):
        """Test competitor analysis."""
        from app.external_apis.yelp import YelpSearchResult
        
        # Set clinic coordinates
        sample_clinic.latitude = 37.7749
        sample_clinic.longitude = -122.4194
        
        # Create competitor businesses
        competitor1 = YelpBusiness(
            id="competitor-1",
            alias="competitor-clinic-1",
            name="Competitor Medical Clinic 1",
            url="https://yelp.com/biz/competitor-1",
            review_count=30,
            categories=[YelpCategory(alias="doctors", title="Doctors")],
            rating=4.0,
            coordinates=YelpCoordinates(latitude=37.7750, longitude=-122.4195),
            location=YelpLocation(
                address1="456 Health Ave",
                city="San Francisco", 
                state="CA",
                display_address=["456 Health Ave", "San Francisco, CA"],
            ),
            is_closed=False,
        )
        
        competitor2 = YelpBusiness(
            id="competitor-2",
            alias="competitor-clinic-2", 
            name="Competitor Medical Clinic 2",
            url="https://yelp.com/biz/competitor-2",
            review_count=50,
            categories=[YelpCategory(alias="doctors", title="Doctors")],
            rating=4.3,
            coordinates=YelpCoordinates(latitude=37.7760, longitude=-122.4200),
            location=YelpLocation(
                address1="789 Medical Blvd",
                city="San Francisco",
                state="CA", 
                display_address=["789 Medical Blvd", "San Francisco, CA"],
            ),
            is_closed=False,
        )
        
        search_result = YelpSearchResult(
            businesses=[competitor1, competitor2],
            total=2,
        )
        mock_api_manager.search_businesses.return_value = (search_result, "yelp")
        
        service = EnrichmentService(mock_session, mock_api_manager)
        
        analysis = await service.analyze_competitors(sample_clinic)
        
        assert isinstance(analysis, CompetitorAnalysis)
        assert analysis.clinic_id == sample_clinic.id
        assert len(analysis.competitors) == 2
        assert analysis.competitor_count == 2
        assert analysis.average_competitor_rating == 4.15  # (4.0 + 4.3) / 2
        
        # Check market analysis
        market_analysis = analysis.market_analysis
        assert market_analysis["competitor_count"] == 2
        assert "market_statistics" in market_analysis
        assert "clinic_positioning" in market_analysis
        
        # Verify clinic metadata updated
        assert sample_clinic.competitor_analysis is not None
        mock_session.commit.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_same_business_detection(self, mock_session, mock_api_manager, sample_clinic):
        """Test detection of same business to avoid self-inclusion."""
        service = EnrichmentService(mock_session, mock_api_manager)
        
        # Create business data that represents same clinic
        same_business = BusinessEnrichmentData(
            name="Test Medical Clinic",  # Same name
            latitude=37.7749,  # Same location
            longitude=-122.4194,
            provider="yelp",
            external_id="test-id",
        )
        
        different_business = BusinessEnrichmentData(
            name="Different Medical Center",
            latitude=37.8000,  # Different location
            longitude=-122.5000,
            provider="yelp", 
            external_id="different-id",
        )
        
        # Set clinic coordinates
        sample_clinic.latitude = 37.7749
        sample_clinic.longitude = -122.4194
        
        assert service._is_same_business(sample_clinic, same_business) is True
        assert service._is_same_business(sample_clinic, different_business) is False
    
    @pytest.mark.asyncio
    async def test_distance_calculation(self, mock_session, mock_api_manager):
        """Test distance calculation between coordinates."""
        service = EnrichmentService(mock_session, mock_api_manager)
        
        # San Francisco to Los Angeles (approximate)
        sf_lat, sf_lon = 37.7749, -122.4194
        la_lat, la_lon = 34.0522, -118.2437
        
        distance = service._calculate_distance(sf_lat, sf_lon, la_lat, la_lon)
        
        # Should be approximately 560km (560,000m)
        assert 500000 < distance < 600000
        
        # Same location should be 0 distance
        same_distance = service._calculate_distance(sf_lat, sf_lon, sf_lat, sf_lon)
        assert same_distance == 0
    
    @pytest.mark.asyncio
    async def test_market_analysis(self, mock_session, mock_api_manager, sample_clinic):
        """Test market analysis calculations."""
        service = EnrichmentService(mock_session, mock_api_manager)
        
        # Create competitor data
        competitors = [
            BusinessEnrichmentData(
                name="Competitor 1",
                rating=4.0,
                review_count=30,
                price_level=2,
                categories=["doctors", "medical"],
                provider="yelp",
                external_id="comp1",
            ),
            BusinessEnrichmentData(
                name="Competitor 2", 
                rating=4.5,
                review_count=50,
                price_level=3,
                categories=["doctors", "specialists"],
                provider="yelp",
                external_id="comp2",
            ),
        ]
        
        # Set clinic rating for comparison
        sample_clinic.rating = 4.2
        sample_clinic.review_count = 40
        
        market_analysis = service._analyze_market(sample_clinic, competitors)
        
        assert market_analysis["competitor_count"] == 2
        
        stats = market_analysis["market_statistics"]
        assert stats["average_rating"] == 4.25  # (4.0 + 4.5) / 2
        assert stats["average_review_count"] == 40  # (30 + 50) / 2
        assert stats["average_price_level"] == 2.5  # (2 + 3) / 2
        
        positioning = market_analysis["clinic_positioning"]
        assert 0 <= positioning["rating_percentile"] <= 100
        assert 0 <= positioning["review_count_percentile"] <= 100
        
        # Check top categories
        assert len(market_analysis["top_categories"]) > 0
        assert market_analysis["top_categories"][0][0] == "doctors"  # Most common


if __name__ == "__main__":
    pytest.main([__file__, "-v"])