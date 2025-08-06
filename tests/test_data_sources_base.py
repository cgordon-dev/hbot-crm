"""
Tests for base data connector functionality.
"""

import asyncio
import pytest
from datetime import datetime
from unittest.mock import AsyncMock, Mock, patch

from app.data_sources.base import (
    BaseDataConnector, 
    ConnectorConfig,
    ValidationResult,
    IncrementalSync,
    DataConnectorError,
    ValidationError
)
from app.models.clinic import Clinic


class TestConnectorConfig:
    """Test connector configuration model."""
    
    def test_default_config(self):
        """Test default configuration values."""
        config = ConnectorConfig(base_url="https://api.example.com")
        
        assert config.base_url == "https://api.example.com"
        assert config.timeout == 30
        assert config.max_retries == 3
        assert config.retry_delay == 1.0
        assert config.rate_limit == 100
        assert config.batch_size == 1000
        assert config.incremental_field == "updated_at"
    
    def test_custom_config(self):
        """Test custom configuration values."""
        config = ConnectorConfig(
            base_url="https://custom.api.com",
            timeout=60,
            max_retries=5,
            rate_limit=200,
            batch_size=500
        )
        
        assert config.base_url == "https://custom.api.com"
        assert config.timeout == 60
        assert config.max_retries == 5
        assert config.rate_limit == 200
        assert config.batch_size == 500


class TestValidationResult:
    """Test validation result model."""
    
    def test_valid_result(self):
        """Test valid validation result."""
        result = ValidationResult(
            is_valid=True,
            record_count=100,
            error_count=0,
            quality_score=95.5
        )
        
        assert result.is_valid is True
        assert result.record_count == 100
        assert result.error_count == 0
        assert result.quality_score == 95.5
        assert len(result.errors) == 0
    
    def test_add_error(self):
        """Test adding validation errors."""
        result = ValidationResult(is_valid=True, record_count=1)
        
        result.add_error("Test error")
        
        assert result.is_valid is False
        assert result.error_count == 1
        assert "Test error" in result.errors
    
    def test_calculate_quality_score(self):
        """Test quality score calculation."""
        result = ValidationResult(
            is_valid=True,
            record_count=100,
            error_count=5
        )
        
        score = result.calculate_quality_score()
        assert score == 95.0  # (100-5)/100 * 100
        assert result.quality_score == 95.0


class TestIncrementalSync:
    """Test incremental sync model."""
    
    def test_should_sync_no_previous_data(self):
        """Test sync decision with no previous data."""
        sync = IncrementalSync(source_name="test")
        
        assert sync.should_sync("new_checksum") is True
    
    def test_should_sync_different_checksum(self):
        """Test sync decision with different checksum."""
        sync = IncrementalSync(
            source_name="test",
            last_checksum="old_checksum"
        )
        
        assert sync.should_sync("new_checksum") is True
    
    def test_should_sync_same_checksum(self):
        """Test sync decision with same checksum."""
        sync = IncrementalSync(
            source_name="test",
            last_checksum="same_checksum"
        )
        
        assert sync.should_sync("same_checksum") is False
    
    def test_force_sync(self):
        """Test forced sync regardless of checksum."""
        sync = IncrementalSync(
            source_name="test",
            last_checksum="same_checksum"
        )
        
        assert sync.should_sync("same_checksum", force=True) is True


class MockConnector(BaseDataConnector):
    """Mock connector for testing base functionality."""
    
    def _get_default_headers(self):
        return {"User-Agent": "Test"}
    
    async def validate_connection(self):
        return True
    
    async def fetch_data(self, since=None, limit=None):
        return {"records": [{"id": "1", "name": "Test"}]}
    
    async def process_record(self, record):
        if record.get("id") == "1":
            return Clinic(name=record["name"], npi="1234567890")
        return None
    
    def validate_record(self, record):
        result = ValidationResult(record_count=1)
        if not record.get("id"):
            result.add_error("ID is required")
        return result


class TestBaseDataConnector:
    """Test base data connector functionality."""
    
    @pytest.fixture
    def config(self):
        """Test configuration."""
        return ConnectorConfig(
            base_url="https://api.test.com",
            timeout=30,
            max_retries=2,
            rate_limit=50
        )
    
    @pytest.fixture
    def connector(self, config):
        """Test connector instance."""
        return MockConnector(config)
    
    def test_init(self, connector, config):
        """Test connector initialization."""
        assert connector.config == config
        assert connector._http_client is None
        assert connector._session is None
    
    @pytest.mark.asyncio
    async def test_context_manager(self, connector):
        """Test async context manager."""
        async with connector as conn:
            assert conn is connector
            assert conn._http_client is not None
    
    def test_calculate_checksum_string(self, connector):
        """Test checksum calculation for string."""
        checksum = connector.calculate_checksum("test data")
        assert isinstance(checksum, str)
        assert len(checksum) == 32  # MD5 hex length
    
    def test_calculate_checksum_dict(self, connector):
        """Test checksum calculation for dictionary."""
        data = {"key": "value", "number": 123}
        checksum = connector.calculate_checksum(data)
        assert isinstance(checksum, str)
        assert len(checksum) == 32
    
    def test_calculate_checksum_consistent(self, connector):
        """Test checksum consistency."""
        data = {"b": 2, "a": 1}  # Keys will be sorted
        checksum1 = connector.calculate_checksum(data)
        checksum2 = connector.calculate_checksum({"a": 1, "b": 2})
        assert checksum1 == checksum2
    
    @pytest.mark.asyncio
    async def test_validate_connection(self, connector):
        """Test connection validation."""
        result = await connector.validate_connection()
        assert result is True
    
    @pytest.mark.asyncio
    async def test_fetch_data(self, connector):
        """Test data fetching."""
        data = await connector.fetch_data()
        assert "records" in data
        assert len(data["records"]) == 1
        assert data["records"][0]["name"] == "Test"
    
    @pytest.mark.asyncio
    async def test_process_record_valid(self, connector):
        """Test processing valid record."""
        record = {"id": "1", "name": "Test Clinic"}
        clinic = await connector.process_record(record)
        
        assert clinic is not None
        assert isinstance(clinic, Clinic)
        assert clinic.name == "Test Clinic"
        assert clinic.npi == "1234567890"
    
    @pytest.mark.asyncio
    async def test_process_record_invalid(self, connector):
        """Test processing invalid record."""
        record = {"id": "999", "name": "Invalid"}
        clinic = await connector.process_record(record)
        
        assert clinic is None
    
    def test_validate_record_valid(self, connector):
        """Test validating valid record."""
        record = {"id": "1", "name": "Test"}
        result = connector.validate_record(record)
        
        assert result.is_valid is True
        assert result.error_count == 0
    
    def test_validate_record_invalid(self, connector):
        """Test validating invalid record."""
        record = {"name": "Test"}  # Missing ID
        result = connector.validate_record(record)
        
        assert result.is_valid is False
        assert result.error_count == 1
        assert "ID is required" in result.errors
    
    def test_validate_data_batch(self, connector):
        """Test validating batch of records."""
        records = [
            {"id": "1", "name": "Valid"},
            {"name": "Invalid"},  # Missing ID
            {"id": "2", "name": "Valid"}
        ]
        
        result = connector.validate_data_batch(records)
        
        assert result.record_count == 3
        assert result.error_count == 1
        assert result.is_valid is False
        assert result.quality_score == pytest.approx(66.67, rel=1e-2)
    
    @pytest.mark.asyncio
    async def test_get_last_sync_state_no_data(self, connector):
        """Test getting sync state with no previous data."""
        with patch('app.data_sources.base.async_session_maker') as mock_session:
            mock_session.return_value.__aenter__.return_value.execute.return_value.scalar_one_or_none.return_value = None
            
            sync_state = await connector.get_last_sync_state("test_source")
            
            assert sync_state.source_name == "test_source"
            assert sync_state.last_sync_time is None
            assert sync_state.last_checksum is None
    
    @pytest.mark.asyncio
    async def test_sync_incremental_no_changes(self, connector):
        """Test incremental sync with no changes."""
        with patch.object(connector, 'get_last_sync_state') as mock_get_state, \
             patch.object(connector, 'fetch_data') as mock_fetch, \
             patch.object(connector, 'calculate_checksum') as mock_checksum:
            
            # Setup mocks
            sync_state = IncrementalSync(
                source_name="test",
                last_checksum="same_checksum"
            )
            mock_get_state.return_value = sync_state
            mock_fetch.return_value = {"records": []}
            mock_checksum.return_value = "same_checksum"
            
            result = await connector.sync_incremental("test")
            
            assert result["status"] == "skipped"
            assert result["reason"] == "no_changes"
    
    def test_get_source_name(self, connector):
        """Test getting source name."""
        source_name = connector.get_source_name()
        assert source_name == "mock"  # MockConnector -> mock


class TestDataConnectorErrors:
    """Test connector error handling."""
    
    def test_data_connector_error(self):
        """Test base connector error."""
        error = DataConnectorError("Test error")
        assert str(error) == "Test error"
    
    def test_validation_error(self):
        """Test validation error."""
        error = ValidationError("Validation failed")
        assert str(error) == "Validation failed"
        assert isinstance(error, DataConnectorError)


@pytest.mark.asyncio
async def test_cleanup_on_exception():
    """Test cleanup when exception occurs."""
    config = ConnectorConfig(base_url="https://api.test.com")
    connector = MockConnector(config)
    
    try:
        async with connector:
            # Simulate initialization
            assert connector._http_client is not None
            # Raise exception to trigger cleanup
            raise ValueError("Test exception")
    except ValueError:
        pass
    
    # Cleanup should have been called
    # In real implementation, _http_client would be closed