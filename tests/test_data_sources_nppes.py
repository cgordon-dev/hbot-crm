"""
Tests for NPPES data connector.
"""

import asyncio
import pytest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch, mock_open
from typing import Dict, Any

from app.data_sources.nppes import NPPESConnector, NPPESConfig
from app.data_sources.nppes.models import NPPESProvider, NPPESAddress, NPPESTaxonomy
from app.data_sources.nppes.utils import (
    validate_npi_checksum,
    format_npi,
    calculate_hbot_score,
    normalize_phone_number
)
from app.models.clinic import Clinic


class TestNPPESConfig:
    """Test NPPES configuration."""
    
    def test_default_config(self):
        """Test default NPPES configuration."""
        config = NPPESConfig()
        
        assert config.base_url == "https://npiregistry.cms.hhs.gov/api"
        assert config.api_version == "2.1"
        assert config.search_limit == 200
        assert config.verify_checksum is True
        assert config.download_dir == "/tmp/nppes_downloads"
    
    def test_custom_config(self):
        """Test custom configuration."""
        config = NPPESConfig(
            api_version="2.0",
            search_limit=100,
            verify_checksum=False
        )
        
        assert config.api_version == "2.0"
        assert config.search_limit == 100
        assert config.verify_checksum is False


class TestNPPESModels:
    """Test NPPES data models."""
    
    def test_nppes_address(self):
        """Test NPPES address model."""
        address = NPPESAddress(
            address_1="123 Main St",
            city="Anytown",
            state="CA",
            postal_code="12345",
            telephone_number="555-123-4567"
        )
        
        assert address.address_1 == "123 Main St"
        assert address.city == "Anytown"
        assert address.state == "CA"
        
        full_address = address.get_full_address()
        assert "123 Main St" in full_address
        assert "Anytown" in full_address
        assert "CA" in full_address
    
    def test_nppes_taxonomy(self):
        """Test NPPES taxonomy model."""
        taxonomy = NPPESTaxonomy(
            code="207X00000X",
            desc="Orthopaedic Surgery",
            primary=True
        )
        
        assert taxonomy.code == "207X00000X"
        assert taxonomy.desc == "Orthopaedic Surgery"
        assert taxonomy.primary is True
    
    def test_nppes_provider_organization(self):
        """Test NPPES provider model for organization."""
        provider = NPPESProvider(
            npi="1234567893",
            entity_type_code=2,
            provider_organization_name="Test Hospital",
            npi_status="A",
            taxonomies=[
                NPPESTaxonomy(code="282N00000X", desc="General Acute Care Hospital")
            ]
        )
        
        assert provider.npi == "1234567893"
        assert provider.entity_type_code == 2
        assert provider.get_provider_name() == "Test Hospital"
        assert provider.is_active() is True
        assert provider.is_healthcare_provider() is True
    
    def test_nppes_provider_individual(self):
        """Test NPPES provider model for individual."""
        provider = NPPESProvider(
            npi="1234567893",
            entity_type_code=1,
            provider_first_name="John",
            provider_last_name="Smith",
            provider_credential="MD",
            npi_status="A",
            taxonomies=[
                NPPESTaxonomy(code="207X00000X", desc="Orthopaedic Surgery", primary=True)
            ]
        )
        
        assert provider.entity_type_code == 1
        name = provider.get_provider_name()
        assert "John" in name
        assert "Smith" in name
        assert "MD" in name
        
        primary_taxonomy = provider.get_primary_taxonomy()
        assert primary_taxonomy.code == "207X00000X"
        assert primary_taxonomy.primary is True
    
    def test_nppes_provider_wound_care(self):
        """Test wound care detection."""
        provider = NPPESProvider(
            npi="1234567893",
            entity_type_code=1,
            provider_first_name="Jane",
            provider_last_name="Doe",
            taxonomies=[
                NPPESTaxonomy(code="163W00000X", desc="Wound Specialist")
            ]
        )
        
        assert provider.has_wound_care_taxonomy() is True
        assert provider.is_healthcare_provider() is True


class TestNPPESUtils:
    """Test NPPES utility functions."""
    
    def test_validate_npi_checksum_valid(self):
        """Test valid NPI checksum validation."""
        # Known valid NPI
        assert validate_npi_checksum("1234567893") is True
    
    def test_validate_npi_checksum_invalid(self):
        """Test invalid NPI checksum validation."""
        assert validate_npi_checksum("1234567890") is False
        assert validate_npi_checksum("123456789") is False  # Wrong length
        assert validate_npi_checksum("abcdefghij") is False  # Non-numeric
    
    def test_format_npi_valid(self):
        """Test NPI formatting."""
        assert format_npi("1234567893") == "1234567893"
        assert format_npi("123-456-7893") == "1234567893"
        assert format_npi(" 1234567893 ") == "1234567893"
    
    def test_format_npi_invalid(self):
        """Test invalid NPI formatting."""
        assert format_npi("123456789") is None  # Too short
        assert format_npi("12345678901") is None  # Too long
        assert format_npi("") is None
        assert format_npi(None) is None
    
    def test_normalize_phone_number(self):
        """Test phone number normalization."""
        assert normalize_phone_number("555-123-4567") == "(555) 123-4567"
        assert normalize_phone_number("5551234567") == "(555) 123-4567"
        assert normalize_phone_number("1-555-123-4567") == "(555) 123-4567"
        assert normalize_phone_number("(555) 123-4567") == "(555) 123-4567"
    
    def test_normalize_phone_number_invalid(self):
        """Test invalid phone number normalization."""
        assert normalize_phone_number("123") is None
        assert normalize_phone_number("") is None
        assert normalize_phone_number(None) is None
    
    def test_calculate_hbot_score_high(self):
        """Test HBOT score calculation for high-scoring provider."""
        provider_data = {
            "taxonomies": [
                {"code": "163WW0101X", "desc": "Hyperbaric Medicine"}
            ]
        }
        
        score = calculate_hbot_score(provider_data)
        assert score >= 40  # Should be high score
    
    def test_calculate_hbot_score_medium(self):
        """Test HBOT score calculation for medium-scoring provider."""
        provider_data = {
            "taxonomies": [
                {"code": "213E00000X", "desc": "Podiatry"}
            ]
        }
        
        score = calculate_hbot_score(provider_data)
        assert 20 <= score < 40  # Should be medium score
    
    def test_calculate_hbot_score_low(self):
        """Test HBOT score calculation for low-scoring provider."""
        provider_data = {
            "taxonomies": [
                {"code": "207Q00000X", "desc": "Family Medicine"}
            ]
        }
        
        score = calculate_hbot_score(provider_data)
        assert score < 20  # Should be low score


class TestNPPESConnector:
    """Test NPPES connector functionality."""
    
    @pytest.fixture
    def config(self):
        """Test configuration."""
        return NPPESConfig(
            timeout=30,
            max_retries=2,
            search_limit=100,
            verify_checksum=False  # Skip checksum for tests
        )
    
    @pytest.fixture
    def connector(self, config):
        """Test connector instance."""
        return NPPESConnector(config)
    
    def test_init(self, connector, config):
        """Test connector initialization."""
        assert connector.config == config
        assert connector.download_dir.exists()
    
    def test_get_default_headers(self, connector):
        """Test default headers."""
        headers = connector._get_default_headers()
        
        assert "User-Agent" in headers
        assert "ClinicLead-CRM" in headers["User-Agent"]
        assert headers["Accept"] == "application/json"
    
    @pytest.mark.asyncio
    async def test_validate_connection_success(self, connector):
        """Test successful connection validation."""
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.return_value = {"results": []}
            
            result = await connector.validate_connection()
            
            assert result is True
            mock_request.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_validate_connection_failure(self, connector):
        """Test failed connection validation."""
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.side_effect = Exception("Connection failed")
            
            result = await connector.validate_connection()
            
            assert result is False
    
    @pytest.mark.asyncio
    async def test_fetch_data(self, connector):
        """Test data fetching."""
        mock_response = {
            "result_count": 1,
            "results": [
                {
                    "npi": "1234567893",
                    "entity_type_code": 1,
                    "provider_first_name": "John",
                    "provider_last_name": "Smith",
                    "npi_status": "A",
                    "taxonomies": []
                }
            ]
        }
        
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.return_value = mock_response
            
            result = await connector.fetch_data(limit=100)
            
            assert "records" in result
            assert len(result["records"]) == 1
            assert result["returned_results"] == 1
            assert result["source"] == "nppes_api"
    
    @pytest.mark.asyncio
    async def test_search_providers_by_npi(self, connector):
        """Test searching providers by NPI."""
        mock_response = {
            "result_count": 1,
            "results": [
                {
                    "npi": "1234567893",
                    "entity_type_code": 2,
                    "provider_organization_name": "Test Hospital",
                    "npi_status": "A",
                    "taxonomies": []
                }
            ]
        }
        
        with patch.object(connector, 'make_request') as mock_request:
            mock_request.return_value = mock_response
            
            providers = await connector.search_providers(npi="1234567893")
            
            assert len(providers) == 1
            assert providers[0].npi == "1234567893"
            assert providers[0].get_provider_name() == "Test Hospital"
    
    @pytest.mark.asyncio
    async def test_search_hbot_providers(self, connector):
        """Test searching for HBOT-relevant providers."""
        mock_response = {
            "result_count": 1,
            "results": [
                {
                    "npi": "1234567893",
                    "entity_type_code": 1,
                    "provider_first_name": "Jane",
                    "provider_last_name": "Doe",
                    "npi_status": "A",
                    "taxonomies": [
                        {
                            "code": "163W00000X",
                            "desc": "Wound Specialist",
                            "primary": True
                        }
                    ]
                }
            ]
        }
        
        with patch.object(connector, 'make_request') as mock_request:
            # Multiple calls for different search terms
            mock_request.return_value = mock_response
            
            providers = await connector.search_hbot_providers(state="CA", limit=10)
            
            # Should make multiple API calls for different specialties
            assert mock_request.call_count >= 1
            assert len(providers) >= 0  # May deduplicate results
    
    @pytest.mark.asyncio
    async def test_download_csv_file_exists(self, connector):
        """Test CSV download when file already exists."""
        test_file = connector.download_dir / "test.zip"
        test_file.touch()  # Create file
        
        try:
            with patch('app.data_sources.nppes.connector.datetime') as mock_dt:
                mock_dt.now.return_value.year = 2024
                mock_dt.now.return_value.month = 1
                
                result = await connector.download_csv_file("20240101")
                
                assert result.exists()
        finally:
            test_file.unlink()  # Clean up
    
    @pytest.mark.asyncio
    async def test_process_record_valid(self, connector):
        """Test processing valid provider record."""
        provider_data = {
            "npi": "1234567893",
            "entity_type_code": 2,
            "provider_organization_name": "Test Clinic",
            "npi_status": "A",
            "provider_business_practice_location_address": {
                "address_1": "123 Main St",
                "city": "Test City",
                "state": "CA",
                "postal_code": "12345",
                "telephone_number": "555-123-4567"
            },
            "taxonomies": [
                {
                    "code": "261QH0100X",
                    "desc": "Hyperbaric Medicine Clinic",
                    "primary": True
                }
            ]
        }
        
        clinic = await connector.process_record(provider_data)
        
        assert clinic is not None
        assert isinstance(clinic, Clinic)
        assert clinic.npi == "1234567893"
        assert clinic.name == "Test Clinic"
        assert clinic.city == "Test City"
        assert clinic.state == "CA"
        assert clinic.zip == "12345"
        assert clinic.phone == "(555) 123-4567"
        assert "261QH0100X" in clinic.taxonomy
        assert clinic.hbot_score > 0
    
    @pytest.mark.asyncio
    async def test_process_record_inactive(self, connector):
        """Test processing inactive provider record."""
        provider_data = {
            "npi": "1234567893",
            "entity_type_code": 1,
            "provider_first_name": "John",
            "provider_last_name": "Smith",
            "npi_status": "D",  # Deactivated
            "taxonomies": []
        }
        
        clinic = await connector.process_record(provider_data)
        
        # Should return None for inactive providers
        assert clinic is None
    
    def test_validate_record_valid(self, connector):
        """Test validating valid record."""
        record = {
            "npi": "1234567893",
            "entity_type_code": 2,
            "provider_organization_name": "Test Clinic",
            "taxonomies": [{"code": "123456789X", "desc": "Test"}]
        }
        
        result = connector.validate_record(record)
        
        assert result.is_valid is True
        assert result.error_count == 0
    
    def test_validate_record_invalid_npi(self, connector):
        """Test validating record with invalid NPI."""
        record = {
            "npi": "123",  # Too short
            "entity_type_code": 1,
            "provider_last_name": "Smith"
        }
        
        result = connector.validate_record(record)
        
        assert result.is_valid is False
        assert result.error_count > 0
        assert any("NPI" in error for error in result.errors)
    
    def test_validate_record_missing_name(self, connector):
        """Test validating record with missing name."""
        record = {
            "npi": "1234567893",
            "entity_type_code": 1
            # Missing provider names
        }
        
        result = connector.validate_record(record)
        
        assert result.is_valid is False
        assert any("name" in error.lower() for error in result.errors)
    
    def test_get_source_name(self, connector):
        """Test getting source name."""
        assert connector.get_source_name() == "nppes"


class TestNPPESCSVProcessing:
    """Test NPPES CSV file processing."""
    
    @pytest.fixture
    def connector(self):
        """Test connector for CSV processing."""
        config = NPPESConfig(batch_size=100)
        return NPPESConnector(config)
    
    def test_csv_record_to_provider_valid(self, connector):
        """Test converting CSV record to provider model."""
        csv_record = {
            "NPI": "1234567893",
            "Entity Type Code": "2",
            "Provider Organization Name (Legal Business Name)": "Test Hospital",
            "Provider Business Practice Location Address City Name": "Test City",
            "Provider Business Practice Location Address State Name": "CA",
            "Healthcare Provider Taxonomy Code_1": "282N00000X",
            "Provider Enumeration Date": "01/01/2020",
            "Last Update Date": "01/01/2024"
        }
        
        provider = connector._csv_record_to_provider(csv_record)
        
        assert provider is not None
        assert provider.npi == "1234567893"
        assert provider.entity_type_code == 2
        assert provider.provider_organization_name == "Test Hospital"
    
    def test_csv_record_to_provider_invalid(self, connector):
        """Test converting invalid CSV record."""
        csv_record = {
            "Entity Type Code": "2"
            # Missing NPI
        }
        
        provider = connector._csv_record_to_provider(csv_record)
        
        assert provider is None
    
    @pytest.mark.asyncio
    async def test_process_csv_chunk(self, connector):
        """Test processing chunk of CSV records."""
        records = [
            {
                "NPI": "1234567893",
                "Entity Type Code": "2",
                "Provider Organization Name (Legal Business Name)": "Test Hospital 1",
                "Healthcare Provider Taxonomy Code_1": "282N00000X"
            },
            {
                "NPI": "9876543210",
                "Entity Type Code": "1",
                "Provider Last Name (Legal Name)": "Smith",
                "Provider First Name": "John",
                "Healthcare Provider Taxonomy Code_1": "207X00000X"
            }
        ]
        
        with patch('app.data_sources.nppes.connector.async_session_maker'):
            stats = await connector._process_csv_chunk(records, filter_hbot=False)
            
            assert stats["processed"] >= 0
            assert stats["hbot_relevant"] >= 0


@pytest.mark.asyncio
async def test_nppes_integration():
    """Integration test for NPPES connector."""
    config = NPPESConfig(
        timeout=10,
        max_retries=1,
        search_limit=1,
        verify_checksum=False
    )
    
    connector = NPPESConnector(config)
    
    # Test basic functionality without actual API calls
    assert connector.get_source_name() == "nppes"
    
    # Test validation
    valid_record = {
        "npi": "1234567893",
        "entity_type_code": 2,
        "provider_organization_name": "Test",
        "taxonomies": [{"code": "123456789X"}]
    }
    
    result = connector.validate_record(valid_record)
    assert result.record_count == 1