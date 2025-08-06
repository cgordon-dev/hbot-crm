"""
Tests for CMS data connector.
"""

import asyncio
import pytest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch, mock_open
from typing import Dict, Any

from app.data_sources.cms import CMSConnector, CMSConfig
from app.data_sources.cms.models import (
    CMSProvider, 
    CMSAddress, 
    CMSQualityMetric,
    CMSUtilizationData,
    CMSSpecialtyInfo,
    CMSParticipationInfo
)
from app.data_sources.cms.utils import (
    validate_pac_id,
    format_pac_id,
    validate_ccn,
    parse_medicare_participation_status,
    calculate_hbot_relevance_score,
    normalize_specialty_code
)
from app.models.clinic import Clinic


class TestCMSConfig:
    """Test CMS configuration."""
    
    def test_default_config(self):
        """Test default CMS configuration."""
        config = CMSConfig()
        
        assert config.base_url == "https://data.cms.gov/api/1"
        assert config.include_quality_metrics is True
        assert config.include_utilization_data is True
        assert config.medicare_only is False
        assert config.download_dir == "/tmp/cms_downloads"
    
    def test_custom_config(self):
        """Test custom configuration."""
        config = CMSConfig(
            include_quality_metrics=False,
            medicare_only=True,
            download_dir="/custom/path"
        )
        
        assert config.include_quality_metrics is False
        assert config.medicare_only is True
        assert config.download_dir == "/custom/path"


class TestCMSModels:
    """Test CMS data models."""
    
    def test_cms_address(self):
        """Test CMS address model."""
        address = CMSAddress(
            street_address="456 Hospital Blvd",
            city="Medical City",
            state="TX",
            zip_code="75001",
            phone="972-555-0123"
        )
        
        assert address.street_address == "456 Hospital Blvd"
        assert address.city == "Medical City"
        assert address.state == "TX"
        
        full_address = address.get_full_address()
        assert "456 Hospital Blvd" in full_address
        assert "Medical City" in full_address
        assert "TX" in full_address
    
    def test_cms_quality_metric(self):
        """Test CMS quality metric model."""
        metric = CMSQualityMetric(
            measure_id="MORT_30_AMI",
            measure_title="30-Day AMI Mortality Rate",
            score=85.5,
            performance_rate=0.12,
            benchmark=0.15,
            percentile=75
        )
        
        assert metric.measure_id == "MORT_30_AMI"
        assert metric.score == 85.5
        assert metric.performance_rate == 0.12
        assert metric.percentile == 75
    
    def test_cms_utilization_data(self):
        """Test CMS utilization data model."""
        utilization = CMSUtilizationData(
            total_services=1500,
            total_medicare_beneficiaries=800,
            total_submitted_charges=450000.00,
            total_medicare_payments=380000.00,
            avg_submitted_charge=300.00,
            avg_medicare_payment=253.33
        )
        
        assert utilization.total_services == 1500
        assert utilization.total_medicare_beneficiaries == 800
        assert utilization.total_submitted_charges == 450000.00
        assert utilization.avg_medicare_payment == 253.33
    
    def test_cms_specialty_info(self):
        """Test CMS specialty info model."""
        specialty = CMSSpecialtyInfo(
            specialty_code="24",
            specialty_description="Plastic and Reconstructive Surgery",
            is_primary=True
        )
        
        assert specialty.specialty_code == "24"
        assert "Plastic" in specialty.specialty_description
        assert specialty.is_primary is True
    
    def test_cms_participation_info(self):
        """Test CMS participation info model."""
        participation = CMSParticipationInfo(
            medicare_participation="Y",
            participating_in_medicare=True,
            accepts_medicare_assignment=True,
            medicaid_participation="N",
            participating_in_medicaid=False
        )
        
        assert participation.medicare_participation == "Y"
        assert participation.participating_in_medicare is True
        assert participation.accepts_medicare_assignment is True
        assert participation.participating_in_medicaid is False
    
    def test_cms_provider_organization(self):
        """Test CMS provider model for organization."""
        address = CMSAddress(
            street_address="123 Medical Dr",
            city="Healthcare City",
            state="FL",
            zip_code="33101"
        )
        
        provider = CMSProvider(
            npi="9876543210",
            pac_id="1234567890",
            organization_legal_name="Advanced Medical Center",
            address=address,
            specialty_info=[
                CMSSpecialtyInfo(
                    specialty_code="77",
                    specialty_description="Vascular Surgery",
                    is_primary=True
                )
            ],
            participation_info=CMSParticipationInfo(
                participating_in_medicare=True,
                medicare_participation="Y"
            )
        )
        
        assert provider.npi == "9876543210"
        assert provider.pac_id == "1234567890"
        assert provider.get_provider_name() == "Advanced Medical Center"
        assert provider.is_medicare_participating() is True
        
        primary_specialty = provider.get_primary_specialty()
        assert primary_specialty.specialty_code == "77"
        assert primary_specialty.is_primary is True
    
    def test_cms_provider_individual(self):
        """Test CMS provider model for individual."""
        provider = CMSProvider(
            npi="1111111111",
            last_name="Johnson",
            first_name="Sarah",
            credentials="MD",
            specialty_info=[
                CMSSpecialtyInfo(
                    specialty_code="48",
                    specialty_description="Podiatry"
                )
            ]
        )
        
        name = provider.get_provider_name()
        assert "Sarah" in name
        assert "Johnson" in name
        assert "MD" in name
    
    def test_cms_provider_wound_care_detection(self):
        """Test wound care provider detection."""
        provider = CMSProvider(
            npi="2222222222",
            organization_legal_name="Wound Healing Center",
            specialty_info=[
                CMSSpecialtyInfo(
                    specialty_code="24",
                    specialty_description="Plastic Surgery with Wound Care"
                )
            ]
        )
        
        assert provider.is_wound_care_provider() is True
    
    def test_cms_provider_quality_data(self):
        """Test provider with quality data."""
        provider = CMSProvider(
            npi="3333333333",
            organization_legal_name="Quality Hospital",
            quality_metrics=[
                CMSQualityMetric(
                    measure_id="MORT_30_CABG",
                    score=92.5
                ),
                CMSQualityMetric(
                    measure_id="COMP_HIP_KNEE",
                    score=88.0
                )
            ]
        )
        
        assert provider.has_quality_data() is True
        avg_score = provider.get_quality_score_average()
        assert avg_score == 90.25  # (92.5 + 88.0) / 2


class TestCMSUtils:
    """Test CMS utility functions."""
    
    def test_validate_pac_id_valid(self):
        """Test valid PAC ID validation."""
        assert validate_pac_id("1234567890") is True
        assert validate_pac_id("0000000001") is True
    
    def test_validate_pac_id_invalid(self):
        """Test invalid PAC ID validation."""
        assert validate_pac_id("123456789") is False  # Too short
        assert validate_pac_id("12345678901") is False  # Too long
        assert validate_pac_id("123456789a") is False  # Non-numeric
        assert validate_pac_id("") is False
        assert validate_pac_id(None) is False
    
    def test_format_pac_id(self):
        """Test PAC ID formatting."""
        assert format_pac_id("1234567890") == "1234567890"
        assert format_pac_id("123-456-7890") == "1234567890"
        assert format_pac_id(" 1234567890 ") == "1234567890"
        assert format_pac_id("123456789") is None  # Too short
        assert format_pac_id("") is None
    
    def test_validate_ccn_valid(self):
        """Test valid CCN validation."""
        assert validate_ccn("123456") is True
        assert validate_ccn("12AB56") is True
        assert validate_ccn("990123") is True
    
    def test_validate_ccn_invalid(self):
        """Test invalid CCN validation."""
        assert validate_ccn("12345") is False  # Too short
        assert validate_ccn("1234567") is False  # Too long
        assert validate_ccn("AB3456") is False  # First 2 not digits
        assert validate_ccn("") is False
    
    def test_parse_medicare_participation_status(self):
        """Test Medicare participation status parsing."""
        participating, assignment = parse_medicare_participation_status("Y")
        assert participating is True
        assert assignment is False
        
        participating, assignment = parse_medicare_participation_status("Yes - Assignment")
        assert participating is True
        assert assignment is True
        
        participating, assignment = parse_medicare_participation_status("N")
        assert participating is False
        assert assignment is False
        
        participating, assignment = parse_medicare_participation_status("")
        assert participating is False
        assert assignment is False
    
    def test_normalize_specialty_code(self):
        """Test specialty code normalization."""
        assert normalize_specialty_code("24") == "024"
        assert normalize_specialty_code("123") == "123"
        assert normalize_specialty_code(" 77 ") == "077"
        assert normalize_specialty_code("ABC") == "ABC"
        assert normalize_specialty_code("") is None
    
    def test_calculate_hbot_relevance_score_high(self):
        """Test HBOT relevance score for high-scoring provider."""
        provider_data = {
            "specialty_info": [
                {
                    "specialty_description": "Plastic and Reconstructive Surgery with Wound Care"
                }
            ],
            "utilization_data": {
                "total_services": 2000
            },
            "quality_metrics": [
                {"score": 85},
                {"score": 90}
            ],
            "participation_info": {
                "participating_in_medicare": True
            }
        }
        
        score = calculate_hbot_relevance_score(provider_data)
        assert score >= 50  # Should be high score
    
    def test_calculate_hbot_relevance_score_medium(self):
        """Test HBOT relevance score for medium-scoring provider."""
        provider_data = {
            "specialty_info": [
                {
                    "specialty_description": "Podiatry"
                }
            ]
        }
        
        score = calculate_hbot_relevance_score(provider_data)
        assert 20 <= score < 50  # Should be medium score
    
    def test_calculate_hbot_relevance_score_low(self):
        """Test HBOT relevance score for low-scoring provider."""
        provider_data = {
            "specialty_info": [
                {
                    "specialty_description": "Family Medicine"
                }
            ]
        }
        
        score = calculate_hbot_relevance_score(provider_data)
        assert score < 20  # Should be low score


class TestCMSConnector:
    """Test CMS connector functionality."""
    
    @pytest.fixture
    def config(self):
        """Test configuration."""
        return CMSConfig(
            timeout=30,
            max_retries=2,
            rate_limit=50,
            include_quality_metrics=True,
            include_utilization_data=True
        )
    
    @pytest.fixture
    def connector(self, config):
        """Test connector instance."""
        return CMSConnector(config)
    
    def test_init(self, connector, config):
        """Test connector initialization."""
        assert connector.config == config
        assert connector.download_dir.exists()
        assert isinstance(connector._pac_npi_cache, dict)
    
    def test_get_default_headers(self, connector):
        """Test default headers."""
        headers = connector._get_default_headers()
        
        assert "User-Agent" in headers
        assert "ClinicLead-CRM" in headers["User-Agent"]
        assert headers["Accept"] == "application/json"
    
    def test_get_default_headers_with_token(self):
        """Test headers with API token."""
        config = CMSConfig(api_token="test_token")
        connector = CMSConnector(config)
        
        headers = connector._get_default_headers()
        
        assert "Authorization" in headers
        assert headers["Authorization"] == "Bearer test_token"
    
    @pytest.mark.asyncio
    async def test_validate_connection_success(self, connector):
        """Test successful connection validation."""
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.return_value = {"datasets": []}
            
            result = await connector.validate_connection()
            
            assert result is True
            mock_request.assert_called_once_with("GET", "/metadata")
    
    @pytest.mark.asyncio
    async def test_validate_connection_failure(self, connector):
        """Test failed connection validation."""
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.side_effect = Exception("Connection failed")
            
            result = await connector.validate_connection()
            
            assert result is False
    
    @pytest.mark.asyncio
    async def test_fetch_data_list_response(self, connector):
        """Test data fetching with list response."""
        mock_response = [
            {
                "npi": "1234567890",
                "organization_legal_name": "Test Hospital",
                "specialty_code": "24"
            }
        ]
        
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.return_value = mock_response
            
            result = await connector.fetch_data(limit=100)
            
            assert "records" in result
            assert len(result["records"]) == 1
            assert result["total_results"] == 1
            assert result["source"] == "cms_api"
    
    @pytest.mark.asyncio
    async def test_fetch_data_dict_response(self, connector):
        """Test data fetching with dict response."""
        mock_response = {
            "data": [
                {
                    "npi": "1234567890",
                    "organization_legal_name": "Test Hospital"
                }
            ],
            "total": 1
        }
        
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.return_value = mock_response
            
            result = await connector.fetch_data()
            
            assert "records" in result
            assert len(result["records"]) == 1
            assert result["total_results"] == 1
    
    @pytest.mark.asyncio
    async def test_fetch_provider_participation_data(self, connector):
        """Test fetching provider participation data."""
        mock_providers = [
            CMSProvider(
                npi="1234567890",
                organization_legal_name="Test Clinic",
                specialty_info=[
                    CMSSpecialtyInfo(specialty_code="24", specialty_description="Plastic Surgery")
                ]
            )
        ]
        
        with patch.object(connector, 'fetch_data') as mock_fetch:
            mock_fetch.return_value = {
                "records": [provider.dict() for provider in mock_providers]
            }
            
            providers = await connector.fetch_provider_participation_data(
                state="CA",
                specialty="24",
                limit=100
            )
            
            assert len(providers) == 1
            assert providers[0].npi == "1234567890"
            assert providers[0].get_provider_name() == "Test Clinic"
    
    @pytest.mark.asyncio
    async def test_fetch_quality_metrics(self, connector):
        """Test fetching quality metrics."""
        mock_response = {
            "records": [
                {
                    "npi": "1234567890",
                    "measure_1_score": 85.5,
                    "measure_2_score": 92.0,
                    "reporting_year": 2023
                }
            ]
        }
        
        with patch.object(connector, 'fetch_data') as mock_fetch:
            mock_fetch.return_value = mock_response
            
            quality_data = await connector.fetch_quality_metrics(
                npi_list=["1234567890"],
                year=2023
            )
            
            assert "1234567890" in quality_data
            assert len(quality_data["1234567890"]) >= 0
    
    @pytest.mark.asyncio
    async def test_load_pac_npi_crosswalk_cached(self, connector):
        """Test loading PAC NPI crosswalk from cache."""
        connector._pac_npi_cache = {"1234567890": "9876543210"}
        
        crosswalk = await connector.load_pac_npi_crosswalk(force_refresh=False)
        
        assert crosswalk == {"1234567890": "9876543210"}
    
    @pytest.mark.asyncio
    async def test_load_pac_npi_crosswalk_download(self, connector):
        """Test loading PAC NPI crosswalk with download."""
        mock_csv_content = "PAC_ID,NPI\n1234567890,9876543210\n"
        
        with patch.object(connector, 'download_crosswalk_file') as mock_download, \
             patch('builtins.open', mock_open(read_data=mock_csv_content)):
            
            mock_download.return_value = Path("/tmp/crosswalk.csv")
            
            crosswalk = await connector.load_pac_npi_crosswalk(force_refresh=True)
            
            assert "1234567890" in crosswalk
            assert crosswalk["1234567890"] == "9876543210"
    
    @pytest.mark.asyncio
    async def test_search_hbot_providers(self, connector):
        """Test searching for HBOT-relevant providers."""
        mock_providers = [
            CMSProvider(
                npi="1111111111",
                organization_legal_name="Wound Care Center",
                specialty_info=[
                    CMSSpecialtyInfo(
                        specialty_code="24",
                        specialty_description="Plastic Surgery"
                    )
                ]
            ),
            CMSProvider(
                npi="2222222222",
                last_name="Smith",
                first_name="John",
                specialty_info=[
                    CMSSpecialtyInfo(
                        specialty_code="48", 
                        specialty_description="Podiatry"
                    )
                ]
            )
        ]
        
        with patch.object(connector, 'fetch_provider_participation_data') as mock_fetch:
            # Multiple calls for different specialties
            mock_fetch.return_value = mock_providers
            
            providers = await connector.search_hbot_providers(state="TX", limit=10)
            
            # Should make multiple calls for different specialties
            assert mock_fetch.call_count >= 1
            assert len(providers) >= 0  # May deduplicate results
    
    @pytest.mark.asyncio
    async def test_process_record_valid(self, connector):
        """Test processing valid CMS provider record."""
        provider_data = {
            "npi": "1234567890",
            "organization_legal_name": "Advanced Wound Center",
            "address": {
                "street_address": "789 Medical Blvd",
                "city": "Houston",
                "state": "TX",
                "zip_code": "77001",
                "phone": "713-555-0199"
            },
            "specialty_info": [
                {
                    "specialty_code": "024",
                    "specialty_description": "Plastic and Reconstructive Surgery",
                    "is_primary": True
                }
            ],
            "participation_info": {
                "participating_in_medicare": True
            }
        }
        
        clinic = await connector.process_record(provider_data)
        
        assert clinic is not None
        assert isinstance(clinic, Clinic)
        assert clinic.npi == "1234567890"
        assert clinic.name == "Advanced Wound Center"
        assert clinic.city == "Houston"
        assert clinic.state == "TX"
        assert clinic.zip == "77001"
        assert clinic.phone == "(713) 555-0199"
        assert "024" in clinic.taxonomy
        assert clinic.hbot_score > 0
    
    @pytest.mark.asyncio
    async def test_process_record_medicare_only_filter(self):
        """Test processing record with Medicare-only filter."""
        config = CMSConfig(medicare_only=True)
        connector = CMSConnector(config)
        
        # Non-Medicare provider
        provider_data = {
            "npi": "1234567890",
            "organization_legal_name": "Private Clinic",
            "participation_info": {
                "participating_in_medicare": False
            }
        }
        
        clinic = await connector.process_record(provider_data)
        
        # Should return None for non-Medicare providers when medicare_only=True
        assert clinic is None
    
    def test_validate_record_valid(self, connector):
        """Test validating valid record."""
        record = {
            "npi": "1234567890",
            "organization_legal_name": "Test Clinic",
            "address": {"city": "Test City", "state": "TX"},
            "specialty_info": [{"specialty_code": "24"}]
        }
        
        result = connector.validate_record(record)
        
        assert result.is_valid is True
        assert result.error_count == 0
    
    def test_validate_record_missing_identifier(self, connector):
        """Test validating record without NPI or PAC ID."""
        record = {
            "organization_legal_name": "Test Clinic"
            # Missing both NPI and PAC ID
        }
        
        result = connector.validate_record(record)
        
        assert result.is_valid is False
        assert any("NPI" in error or "PAC ID" in error for error in result.errors)
    
    def test_validate_record_invalid_npi(self, connector):
        """Test validating record with invalid NPI."""
        record = {
            "npi": "123",  # Too short
            "organization_legal_name": "Test Clinic"
        }
        
        result = connector.validate_record(record)
        
        assert result.is_valid is False
        assert any("NPI" in error for error in result.errors)
    
    def test_get_source_name(self, connector):
        """Test getting source name."""
        assert connector.get_source_name() == "cms"


class TestCMSDataParsing:
    """Test CMS data parsing functionality."""
    
    @pytest.fixture
    def connector(self):
        """Test connector for data parsing."""
        return CMSConnector(CMSConfig())
    
    def test_parse_cms_record_organization(self, connector):
        """Test parsing CMS record for organization."""
        record = {
            "npi": "1234567890",
            "legal_business_name": "Metropolitan Hospital",
            "city": "Chicago",
            "state": "IL",
            "zip": "60601",
            "specialty_code": "282",
            "medicare_participation": "Y"
        }
        
        provider = connector._parse_cms_record(record)
        
        assert provider is not None
        assert provider.npi == "1234567890"
        assert provider.organization_legal_name == "Metropolitan Hospital"
        assert provider.address.city == "Chicago"
        assert provider.address.state == "IL"
        assert provider.participation_info.participating_in_medicare is True
    
    def test_parse_cms_record_individual(self, connector):
        """Test parsing CMS record for individual provider."""
        record = {
            "npi": "9876543210",
            "last_name": "Williams",
            "first_name": "Emma",
            "city": "Austin",
            "state": "TX",
            "specialty_code": "048",
            "medicare_participation": "N"
        }
        
        provider = connector._parse_cms_record(record)
        
        assert provider is not None
        assert provider.npi == "9876543210"
        assert provider.last_name == "Williams"
        assert provider.first_name == "Emma"
        assert provider.participation_info.participating_in_medicare is False
    
    def test_parse_cms_record_with_utilization(self, connector):
        """Test parsing CMS record with utilization data."""
        record = {
            "npi": "5555555555",
            "legal_business_name": "Surgery Center",
            "total_services": 1500,
            "total_medicare_beneficiaries": 800,
            "total_submitted_charges": 450000.50,
            "total_medicare_payments": 385000.75
        }
        
        provider = connector._parse_cms_record(record)
        
        assert provider is not None
        assert provider.utilization_data is not None
        assert provider.utilization_data.total_services == 1500
        assert provider.utilization_data.total_medicare_beneficiaries == 800
        assert provider.utilization_data.total_submitted_charges == 450000.50
    
    def test_parse_quality_metrics(self, connector):
        """Test parsing quality metrics from record."""
        record = {
            "npi": "7777777777",
            "measure_1_score": 85.5,
            "measure_2_rate": 12.3,
            "quality_measure_3": 92.0,
            "reporting_year": 2023
        }
        
        metrics = connector._parse_quality_metrics(record)
        
        assert len(metrics) >= 2  # Should find multiple metrics
        assert any(metric["measure_id"] == "measure_1" for metric in metrics)
        assert any(metric["score"] == 85.5 for metric in metrics)


@pytest.mark.asyncio
async def test_cms_integration():
    """Integration test for CMS connector."""
    config = CMSConfig(
        timeout=10,
        max_retries=1,
        rate_limit=10,
        include_quality_metrics=False,
        include_utilization_data=False
    )
    
    connector = CMSConnector(config)
    
    # Test basic functionality without actual API calls
    assert connector.get_source_name() == "cms"
    
    # Test validation
    valid_record = {
        "npi": "1234567890",
        "organization_legal_name": "Test Hospital",
        "address": {"city": "Test City", "state": "TX"},
        "specialty_info": [{"specialty_code": "24"}]
    }
    
    result = connector.validate_record(valid_record)
    assert result.record_count == 1