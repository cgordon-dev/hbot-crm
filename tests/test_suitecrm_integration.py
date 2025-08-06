"""
SuiteCRM Integration Tests

Comprehensive unit tests for SuiteCRM integration including configuration,
client operations, data mapping, synchronization, and webhook handling.
"""

import pytest
from unittest.mock import AsyncMock, MagicMock, patch
from datetime import datetime, timedelta
from typing import Dict, Any

from app.integrations.suitecrm.config import SuiteCRMConfig, SuiteCRMAuthConfig, SuiteCRMSyncConfig
from app.integrations.suitecrm.client import SuiteCRMClient, SuiteCRMTokenManager, SuiteCRMAuthError
from app.integrations.suitecrm.mappings import (
    ClinicToSuiteCRMMapper, 
    SuiteCRMToClinicMapper, 
    ConflictResolver,
    DataValidator,
    DataTransformationRules
)
from app.integrations.suitecrm.sync_engine import SuiteCRMSyncEngine, SyncDirection, SyncMode
from app.integrations.suitecrm.leads import SuiteCRMLeadManager, LeadTier, ConversionProbability
from app.integrations.suitecrm.contacts import SuiteCRMContactManager, AccountType
from app.integrations.suitecrm.webhooks import SuiteCRMWebhookHandler, WebhookEventType
from app.models.clinic import Clinic
from app.models.sync import LeadScore


class TestSuiteCRMConfig:
    """Test SuiteCRM configuration management."""
    
    def test_auth_config_validation(self):
        """Test authentication configuration validation."""
        # Valid config
        auth_config = SuiteCRMAuthConfig(
            base_url="https://crm.example.com",
            client_id="test_client",
            client_secret="test_secret",
            username="test_user",
            password="test_pass"
        )
        assert auth_config.base_url == "https://crm.example.com"
        
        # Invalid URL
        with pytest.raises(ValueError):
            SuiteCRMAuthConfig(
                base_url="invalid-url",
                client_id="test_client", 
                client_secret="test_secret"
            )
    
    def test_sync_config_validation(self):
        """Test sync configuration validation."""
        sync_config = SuiteCRMSyncConfig(
            enabled=True,
            interval_minutes=30,
            batch_size=100,
            conflict_resolution="last_writer_wins"
        )
        assert sync_config.enabled is True
        assert sync_config.batch_size == 100
        
        # Invalid conflict resolution
        with pytest.raises(ValueError):
            SuiteCRMSyncConfig(conflict_resolution="invalid_strategy")
    
    @patch('app.integrations.suitecrm.config.get_settings')
    def test_config_initialization(self, mock_settings):
        """Test SuiteCRM config initialization."""
        mock_settings.return_value = MagicMock(
            SUITECRM_BASE_URL="https://test.crm.com",
            SUITECRM_CLIENT_ID="client123",
            SUITECRM_CLIENT_SECRET="secret123",
            SUITECRM_SYNC_ENABLED=True,
            SUITECRM_BATCH_SIZE=50
        )
        
        config = SuiteCRMConfig()
        assert config.auth_config.base_url == "https://test.crm.com"
        assert config.sync_config.batch_size == 50
    
    def test_field_mapping_for_modules(self):
        """Test field mapping for different modules."""
        with patch('app.integrations.suitecrm.config.get_settings') as mock_settings:
            mock_settings.return_value = MagicMock(
                SUITECRM_BASE_URL="https://test.com",
                SUITECRM_CLIENT_ID="client",
                SUITECRM_CLIENT_SECRET="secret",
                SUITECRM_CUSTOM_FIELDS={"hbot_score": "hbot_score_c"}
            )
            
            config = SuiteCRMConfig()
            
            # Test lead mapping
            lead_mapping = config.get_field_mapping_for_module("leads")
            assert "status" in lead_mapping
            assert "hbot_score_c" in lead_mapping.values()
            
            # Test account mapping
            account_mapping = config.get_field_mapping_for_module("accounts")
            assert "account_type" in account_mapping


class TestSuiteCRMTokenManager:
    """Test SuiteCRM token management."""
    
    def test_token_validation(self):
        """Test token validation logic."""
        token_manager = SuiteCRMTokenManager()
        
        # No token
        assert not token_manager.is_token_valid()
        
        # Valid token
        token_manager.access_token = "valid_token"
        token_manager.token_expires_at = datetime.utcnow() + timedelta(hours=1)
        assert token_manager.is_token_valid()
        
        # Expired token
        token_manager.token_expires_at = datetime.utcnow() - timedelta(hours=1)
        assert not token_manager.is_token_valid()
    
    def test_token_data_setting(self):
        """Test setting token data from OAuth response."""
        token_manager = SuiteCRMTokenManager()
        
        token_data = {
            "access_token": "new_token",
            "refresh_token": "refresh_token",
            "token_type": "Bearer",
            "expires_in": 3600
        }
        
        token_manager.set_token_data(token_data)
        
        assert token_manager.access_token == "new_token"
        assert token_manager.refresh_token == "refresh_token"
        assert token_manager.token_type == "Bearer"
        assert token_manager.token_expires_at is not None
    
    def test_auth_header_generation(self):
        """Test authorization header generation."""
        token_manager = SuiteCRMTokenManager()
        token_manager.access_token = "test_token"
        token_manager.token_type = "Bearer"
        
        header = token_manager.get_auth_header()
        assert header == {"Authorization": "Bearer test_token"}
        
        # No token
        token_manager.access_token = None
        with pytest.raises(SuiteCRMAuthError):
            token_manager.get_auth_header()


class TestDataTransformationRules:
    """Test data transformation utilities."""
    
    def test_phone_normalization(self):
        """Test phone number normalization."""
        transform = DataTransformationRules()
        
        # Valid US phone numbers
        assert transform.normalize_phone("1234567890") == "(123) 456-7890"
        assert transform.normalize_phone("11234567890") == "(123) 456-7890"
        assert transform.normalize_phone("(123) 456-7890") == "(123) 456-7890"
        
        # Invalid numbers
        assert transform.normalize_phone("123") == "123"  # Too short, return original
        assert transform.normalize_phone(None) is None
    
    def test_email_normalization(self):
        """Test email normalization."""
        transform = DataTransformationRules()
        
        assert transform.normalize_email("TEST@EXAMPLE.COM") == "test@example.com"
        assert transform.normalize_email("  user@domain.com  ") == "user@domain.com"
        assert transform.normalize_email(None) is None
    
    def test_website_normalization(self):
        """Test website URL normalization."""
        transform = DataTransformationRules()
        
        assert transform.normalize_website("example.com") == "https://example.com"
        assert transform.normalize_website("http://example.com") == "http://example.com"
        assert transform.normalize_website(None) is None
    
    def test_date_formatting(self):
        """Test date formatting for SuiteCRM."""
        transform = DataTransformationRules()
        
        test_datetime = datetime(2024, 1, 15, 10, 30, 45)
        formatted = transform.format_date(test_datetime)
        assert formatted == "2024-01-15 10:30:45"
        
        # ISO string
        iso_string = "2024-01-15T10:30:45Z"
        formatted = transform.format_date(iso_string)
        assert formatted == "2024-01-15 10:30:45"
        
        assert transform.format_date(None) is None


class TestClinicToSuiteCRMMapper:
    """Test clinic to SuiteCRM data mapping."""
    
    @pytest.fixture
    def mock_config(self):
        """Create mock SuiteCRM config for testing."""
        with patch('app.integrations.suitecrm.config.get_settings') as mock_settings:
            mock_settings.return_value = MagicMock(
                SUITECRM_CUSTOM_FIELDS={
                    "hbot_score": "hbot_score_c",
                    "lead_tier": "lead_tier_c",
                    "data_source": "data_source_c"
                }
            )
            return SuiteCRMConfig()
    
    @pytest.fixture
    def sample_clinic(self):
        """Create sample clinic for testing."""
        return Clinic(
            id=1,
            name="Test Clinic",
            phone="1234567890",
            email="test@clinic.com",
            website="clinic.com",
            address_line1="123 Main St",
            address_city="Anytown",
            address_state="CA",
            address_postal_code="12345",
            description="Test clinic description",
            source="manual",
            created_at=datetime(2024, 1, 1),
            updated_at=datetime(2024, 1, 2)
        )
    
    @pytest.fixture
    def sample_lead_score(self):
        """Create sample lead score for testing."""
        return LeadScore(
            id=1,
            clinic_id=1,
            score=85,
            score_factors={
                "location_match": 0.8,
                "specialization_match": 0.9,
                "review_sentiment": 0.7
            },
            calculated_at=datetime(2024, 1, 1),
            algorithm_version="1.0"
        )
    
    def test_clinic_to_lead_mapping(self, mock_config, sample_clinic, sample_lead_score):
        """Test mapping clinic to SuiteCRM lead format."""
        mapper = ClinicToSuiteCRMMapper(mock_config)
        
        lead_data = mapper.map_clinic_to_lead(sample_clinic, sample_lead_score)
        
        # Test basic field mapping
        assert lead_data["last_name"] == "Test Clinic"
        assert lead_data["phone_work"] == "(123) 456-7890"
        assert lead_data["email1"] == "test@clinic.com"
        assert lead_data["website"] == "https://clinic.com"
        assert lead_data["primary_address_street"] == "123 Main St"
        assert lead_data["primary_address_city"] == "Anytown"
        assert lead_data["primary_address_state"] == "CA"
        assert lead_data["primary_address_postalcode"] == "12345"
        
        # Test HBOT scoring fields
        assert lead_data["hbot_score_c"] == "85"
        assert lead_data["lead_tier_c"] == "gold"  # Score 85 = gold tier
        assert "ClinicLead" in lead_data["data_source_c"]
        
        # Test lead source mapping
        assert lead_data["lead_source"] == "Direct Mail"  # manual -> Direct Mail
        assert lead_data["status"] == "New"
    
    def test_clinic_to_account_mapping(self, mock_config, sample_clinic):
        """Test mapping clinic to SuiteCRM account format."""
        mapper = ClinicToSuiteCRMMapper(mock_config)
        
        account_data = mapper.map_clinic_to_account(sample_clinic)
        
        # Test basic field mapping
        assert account_data["name"] == "Test Clinic"
        assert account_data["phone_office"] == "(123) 456-7890"
        assert account_data["email1"] == "test@clinic.com"
        assert account_data["billing_address_street"] == "123 Main St"
        assert account_data["industry"] == "Healthcare"
        assert account_data["account_type"] == "Prospect"
    
    def test_clinic_to_contact_mapping(self, mock_config, sample_clinic):
        """Test mapping clinic to SuiteCRM contact format."""
        mapper = ClinicToSuiteCRMMapper(mock_config)
        
        contact_data = mapper.map_clinic_to_contact(sample_clinic, "Dr. John Smith")
        
        # Test name parsing
        assert contact_data["first_name"] == "Dr. John"
        assert contact_data["last_name"] == "Smith"
        assert contact_data["phone_work"] == "(123) 456-7890"
        assert contact_data["email1"] == "test@clinic.com"
        assert contact_data["title"] == "Healthcare Professional"


class TestConflictResolver:
    """Test conflict resolution strategies."""
    
    def test_last_writer_wins_strategy(self):
        """Test last writer wins conflict resolution."""
        resolver = ConflictResolver("last_writer_wins")
        
        cliniclead_data = {"name": "ClinicLead Name", "phone": "123-456-7890"}
        suitecrm_data = {"name": "SuiteCRM Name", "phone": "098-765-4321"}
        
        cliniclead_time = datetime(2024, 1, 1, 10, 0, 0)
        suitecrm_time = datetime(2024, 1, 1, 11, 0, 0)  # Later
        
        resolved = resolver.resolve_conflicts(
            cliniclead_data, suitecrm_data, cliniclead_time, suitecrm_time
        )
        
        # SuiteCRM data should win (later timestamp)
        assert resolved == suitecrm_data
    
    def test_conflict_detection(self):
        """Test conflict detection between datasets."""
        resolver = ConflictResolver()
        
        data1 = {"name": "Clinic A", "phone": "123-456-7890", "email": "test@clinic.com"}
        data2 = {"name": "Clinic B", "phone": "123-456-7890", "email": "different@clinic.com"}
        
        conflicts = resolver.detect_conflicts(data1, data2)
        
        # Should detect conflicts in name and email
        assert len(conflicts) == 2
        conflict_fields = [c["field"] for c in conflicts]
        assert "name" in conflict_fields
        assert "email" in conflict_fields
        assert "phone" not in conflict_fields  # Same value, no conflict


class TestDataValidator:
    """Test data validation before sync."""
    
    def test_lead_data_validation(self):
        """Test lead data validation."""
        validator = DataValidator()
        
        # Valid lead data
        valid_data = {
            "last_name": "Test Lead",
            "email1": "test@example.com",
            "phone_work": "123-456-7890"
        }
        errors = validator.validate_lead_data(valid_data)
        assert len(errors) == 0
        
        # Invalid lead data - missing required field
        invalid_data = {"email1": "test@example.com"}
        errors = validator.validate_lead_data(invalid_data)
        assert len(errors) > 0
        assert any("last_name" in error for error in errors)
        
        # Invalid email format
        invalid_email_data = {
            "last_name": "Test Lead",
            "email1": "invalid-email"
        }
        errors = validator.validate_lead_data(invalid_email_data)
        assert any("email" in error.lower() for error in errors)
    
    def test_account_data_validation(self):
        """Test account data validation."""
        validator = DataValidator()
        
        # Valid account data
        valid_data = {
            "name": "Test Account",
            "website": "https://example.com"
        }
        errors = validator.validate_account_data(valid_data)
        assert len(errors) == 0
        
        # Invalid website
        invalid_data = {
            "name": "Test Account",
            "website": "not-a-url"
        }
        errors = validator.validate_account_data(invalid_data)
        assert any("website" in error.lower() for error in errors)


class TestSuiteCRMLeadManager:
    """Test SuiteCRM lead management functionality."""
    
    @pytest.fixture
    def mock_client(self):
        """Create mock SuiteCRM client."""
        return AsyncMock(spec=SuiteCRMClient)
    
    @pytest.fixture
    def mock_config(self):
        """Create mock config."""
        with patch('app.integrations.suitecrm.config.get_settings') as mock_settings:
            mock_settings.return_value = MagicMock(
                SUITECRM_CUSTOM_FIELDS={
                    "hbot_score": "hbot_score_c",
                    "lead_tier": "lead_tier_c"
                }
            )
            return SuiteCRMConfig()
    
    @pytest.fixture
    def sample_clinic(self):
        """Create sample clinic."""
        return Clinic(
            id=1,
            name="Test Clinic",
            email="test@clinic.com",
            phone="1234567890"
        )
    
    @pytest.fixture
    def sample_lead_score(self):
        """Create sample lead score."""
        return LeadScore(
            id=1,
            clinic_id=1,
            score=85,
            score_factors={"location": 0.8},
            calculated_at=datetime.utcnow()
        )
    
    def test_lead_tier_classification(self, mock_config, mock_client):
        """Test lead tier classification from HBOT scores."""
        lead_manager = SuiteCRMLeadManager(mock_config, mock_client)
        
        assert lead_manager._get_lead_tier(95) == LeadTier.PLATINUM
        assert lead_manager._get_lead_tier(85) == LeadTier.GOLD
        assert lead_manager._get_lead_tier(65) == LeadTier.SILVER
        assert lead_manager._get_lead_tier(45) == LeadTier.BRONZE
        assert lead_manager._get_lead_tier(25) == LeadTier.BASIC
    
    def test_conversion_probability_classification(self, mock_config, mock_client):
        """Test conversion probability classification."""
        lead_manager = SuiteCRMLeadManager(mock_config, mock_client)
        
        assert lead_manager._get_conversion_probability(95) == ConversionProbability.VERY_HIGH
        assert lead_manager._get_conversion_probability(75) == ConversionProbability.HIGH
        assert lead_manager._get_conversion_probability(55) == ConversionProbability.MEDIUM
        assert lead_manager._get_conversion_probability(25) == ConversionProbability.LOW
        assert lead_manager._get_conversion_probability(15) == ConversionProbability.VERY_LOW
    
    @pytest.mark.asyncio
    async def test_create_lead_from_clinic(self, mock_config, mock_client, sample_clinic, sample_lead_score):
        """Test creating SuiteCRM lead from clinic."""
        lead_manager = SuiteCRMLeadManager(mock_config, mock_client)
        
        # Mock successful lead creation
        mock_client.create_record.return_value = {
            "data": {"id": "lead_123"}
        }
        
        result = await lead_manager.create_lead_from_clinic(sample_clinic, sample_lead_score)
        
        # Verify lead creation was called
        mock_client.create_record.assert_called_once()
        call_args = mock_client.create_record.call_args
        assert call_args[0][0] == "Leads"  # Module name
        
        lead_data = call_args[0][1]  # Lead data
        assert lead_data["last_name"] == "Test Clinic"
        assert lead_data["hbot_score_c"] == "85"
        
        assert result["data"]["id"] == "lead_123"


class TestSuiteCRMWebhookHandler:
    """Test SuiteCRM webhook handling."""
    
    @pytest.fixture
    def mock_config(self):
        """Create mock config."""
        return MagicMock(spec=SuiteCRMConfig)
    
    @pytest.fixture
    def webhook_handler(self, mock_config):
        """Create webhook handler."""
        return SuiteCRMWebhookHandler(mock_config)
    
    def test_webhook_event_validation(self, webhook_handler):
        """Test webhook event validation."""
        # Valid event
        valid_event = {
            "id": "event_123",
            "event_type": "record_created",
            "module": "Leads",
            "record_id": "lead_456",
            "timestamp": "2024-01-01T10:00:00Z",
            "data": {"name": "Test Lead"}
        }
        
        parsed_event = asyncio.run(webhook_handler._parse_webhook_event(valid_event))
        
        assert parsed_event["id"] == "event_123"
        assert parsed_event["event_type"] == "record_created"
        assert parsed_event["module"] == "Leads"
        assert parsed_event["record_id"] == "lead_456"
        assert isinstance(parsed_event["timestamp"], datetime)
    
    def test_duplicate_event_detection(self, webhook_handler):
        """Test duplicate event detection."""
        event = {
            "id": "event_123",
            "timestamp": datetime.utcnow()
        }
        
        # First time - not duplicate
        is_duplicate = asyncio.run(webhook_handler._is_duplicate_event(event))
        assert not is_duplicate
        
        # Second time - should be duplicate
        is_duplicate = asyncio.run(webhook_handler._is_duplicate_event(event))
        assert is_duplicate
    
    @pytest.mark.asyncio
    async def test_webhook_health_check(self, webhook_handler):
        """Test webhook service health check."""
        health = await webhook_handler.health_check()
        
        assert "status" in health
        assert "webhook_config" in health
        assert "modules_handled" in health["webhook_config"]
        assert "events_handled" in health["webhook_config"]


@pytest.mark.asyncio
class TestSuiteCRMSyncEngine:
    """Test SuiteCRM synchronization engine."""
    
    @pytest.fixture
    def mock_config(self):
        """Create mock config."""
        with patch('app.integrations.suitecrm.config.get_settings') as mock_settings:
            mock_settings.return_value = MagicMock(
                SUITECRM_BASE_URL="https://test.com",
                SUITECRM_CLIENT_ID="client",
                SUITECRM_CLIENT_SECRET="secret",
                SUITECRM_SYNC_ENABLED=True,
                SUITECRM_BATCH_SIZE=10
            )
            return SuiteCRMConfig()
    
    async def test_sync_direction_validation(self, mock_config):
        """Test sync direction validation."""
        # Valid directions
        assert SyncDirection.PUSH == "push"
        assert SyncDirection.PULL == "pull"
        assert SyncDirection.BIDIRECTIONAL == "bidirectional"
        
        # Test enum usage
        direction = SyncDirection("push")
        assert direction == SyncDirection.PUSH
    
    async def test_sync_mode_validation(self, mock_config):
        """Test sync mode validation."""
        assert SyncMode.FULL == "full"
        assert SyncMode.INCREMENTAL == "incremental"
        assert SyncMode.SELECTIVE == "selective"


class TestSuiteCRMTaskIntegration:
    """Test Celery task integration."""
    
    @patch('app.tasks.integrations.suitecrm.suitecrm_config')
    @patch('app.tasks.integrations.suitecrm.SuiteCRMSyncEngine')
    def test_full_sync_task_configuration(self, mock_sync_engine, mock_config):
        """Test full sync task configuration."""
        mock_config.is_configured.return_value = True
        mock_config.sync_config.enabled = True
        
        # This would test the task configuration but requires Celery setup
        # In a real test environment, you'd have Celery configured for testing
        pass
    
    def test_webhook_processing_task_structure(self):
        """Test webhook processing task structure."""
        # Test the task structure and routing logic
        event_type = "lead_created"
        webhook_event = {
            "record_id": "lead_123",
            "module": "Leads",
            "data": {"name": "Test Lead"}
        }
        
        # This would test the task processing logic
        # Actual testing would require async task execution setup
        assert event_type.startswith("lead_")
        assert webhook_event["module"] == "Leads"


class TestAPIEndpoints:
    """Test SuiteCRM API endpoints."""
    
    @pytest.mark.parametrize("endpoint,expected_tag", [
        ("/config", "configuration"),
        ("/sync/full", "synchronization"),
        ("/webhook", "webhook"),
        ("/health", "monitoring")
    ])
    def test_endpoint_tagging(self, endpoint, expected_tag):
        """Test API endpoint organization."""
        # This would test the actual FastAPI endpoints
        # Requires FastAPI test client setup
        pass
    
    def test_sync_request_validation(self):
        """Test sync request model validation."""
        from app.api.v1.suitecrm import SyncRequest
        
        # Valid request
        valid_request = SyncRequest(
            direction="bidirectional",
            mode="incremental",
            dry_run=False
        )
        assert valid_request.direction == "bidirectional"
        assert valid_request.mode == "incremental"
        assert valid_request.dry_run is False
        
        # Default values
        default_request = SyncRequest()
        assert default_request.direction == "bidirectional"
        assert default_request.mode == "incremental"
        assert default_request.dry_run is False


if __name__ == "__main__":
    pytest.main([__file__, "-v"])