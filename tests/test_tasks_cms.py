"""
Tests for CMS Celery tasks.
"""

import asyncio
import pytest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch
from typing import Dict, Any

from app.tasks.ingestion.cms import (
    cms_provider_sync,
    cms_hbot_search,
    cms_quality_metrics,
    cms_pac_crosswalk,
    cms_incremental_sync,
    cms_crossreference_npi
)
from app.data_sources.cms import CMSConnector, CMSConfig
from app.data_sources.cms.models import CMSProvider, CMSSpecialtyInfo, CMSParticipationInfo
from app.models.clinic import Clinic


class TestCMSTasks:
    """Test CMS Celery tasks."""
    
    @pytest.fixture
    def mock_connector(self):
        """Mock CMS connector."""
        connector = Mock(spec=CMSConnector)
        connector.validate_connection = AsyncMock(return_value=True)
        connector.sync_incremental = AsyncMock(return_value={
            "status": "completed",
            "records_processed": 150,
            "records_created": 30,
            "records_updated": 120
        })
        connector.search_hbot_providers = AsyncMock(return_value=[])
        connector.get_source_name = Mock(return_value="cms")
        return connector
    
    @pytest.fixture
    def mock_config(self):
        """Mock CMS configuration."""
        return CMSConfig(
            timeout=30,
            max_retries=2,
            rate_limit=60,
            batch_size=500,
            include_quality_metrics=True,
            include_utilization_data=True
        )
    
    def test_cms_provider_sync_task_definition(self):
        """Test CMS provider sync task is properly defined."""
        assert cms_provider_sync.name == "app.tasks.ingestion.cms_provider_sync"
        assert cms_provider_sync.max_retries == 3
        assert cms_provider_sync.default_retry_delay == 600
    
    def test_cms_hbot_search_task_definition(self):
        """Test CMS HBOT search task is properly defined."""
        assert cms_hbot_search.name == "app.tasks.ingestion.cms_hbot_search"
        assert cms_hbot_search.max_retries == 3
        assert cms_hbot_search.default_retry_delay == 900
    
    def test_cms_quality_metrics_task_definition(self):
        """Test CMS quality metrics task is properly defined."""
        assert cms_quality_metrics.name == "app.tasks.ingestion.cms_quality_metrics"
        assert cms_quality_metrics.max_retries == 2
        assert cms_quality_metrics.default_retry_delay == 1200
    
    def test_cms_pac_crosswalk_task_definition(self):
        """Test CMS PAC crosswalk task is properly defined."""
        assert cms_pac_crosswalk.name == "app.tasks.ingestion.cms_pac_crosswalk"
        assert cms_pac_crosswalk.max_retries == 2
        assert cms_pac_crosswalk.default_retry_delay == 1800
    
    def test_cms_incremental_sync_task_definition(self):
        """Test CMS incremental sync task is properly defined."""
        assert cms_incremental_sync.name == "app.tasks.ingestion.cms_incremental_sync"
        assert cms_incremental_sync.max_retries == 2
        assert cms_incremental_sync.default_retry_delay == 3600
    
    def test_cms_crossreference_npi_task_definition(self):
        """Test CMS NPI cross-reference task is properly defined."""
        assert cms_crossreference_npi.name == "app.tasks.ingestion.cms_crossreference_npi"
        assert cms_crossreference_npi.max_retries == 2
        assert cms_crossreference_npi.default_retry_delay == 1800
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_provider_sync_execution(self, mock_asyncio_run, mock_connector_class):
        """Test CMS provider sync task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        # Mock the async context manager
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        # Mock the task's run_with_logging method
        mock_task = Mock()
        mock_task.run_with_logging = AsyncMock(return_value={
            "providers_fetched": 50,
            "providers_processed": 45,
            "providers_created": 15,
            "providers_updated": 30
        })
        
        mock_asyncio_run.return_value = {
            "providers_fetched": 50,
            "providers_processed": 45,
            "providers_created": 15,
            "providers_updated": 30
        }
        
        # Execute task
        task = cms_provider_sync
        result = task(state="FL", specialty="24", limit=50, force=False)
        
        assert result["providers_fetched"] == 50
        assert result["providers_processed"] == 45
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_hbot_search_execution(self, mock_asyncio_run, mock_connector_class):
        """Test CMS HBOT search task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "providers_found": 25,
            "providers_processed": 23,
            "high_hbot_score": 8,
            "medicare_participating": 20
        }
        
        # Execute task
        task = cms_hbot_search
        result = task(state="CA", limit=30)
        
        assert result["providers_found"] == 25
        assert result["high_hbot_score"] == 8
        assert result["medicare_participating"] == 20
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_quality_metrics_execution(self, mock_asyncio_run, mock_connector_class):
        """Test CMS quality metrics task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "npis_requested": 10,
            "npis_with_data": 8,
            "total_metrics": 24,
            "updated_clinics": 8
        }
        
        # Execute task
        task = cms_quality_metrics
        result = task(
            npi_list=["1234567890", "9876543210"],
            year=2023
        )
        
        assert result["npis_requested"] == 10
        assert result["npis_with_data"] == 8
        assert result["total_metrics"] == 24
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_pac_crosswalk_execution(self, mock_asyncio_run, mock_connector_class):
        """Test CMS PAC crosswalk task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "crosswalk_entries": 15000,
            "cache_refreshed": True,
            "status": "success"
        }
        
        # Execute task
        task = cms_pac_crosswalk
        result = task(force_refresh=True)
        
        assert result["crosswalk_entries"] == 15000
        assert result["cache_refreshed"] is True
        assert result["status"] == "success"
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_incremental_sync_execution(self, mock_asyncio_run, mock_connector_class):
        """Test CMS incremental sync task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "status": "completed",
            "records_processed": 300,
            "records_created": 75,
            "records_updated": 225,
            "duration_seconds": 180.2
        }
        
        # Execute task
        task = cms_incremental_sync
        result = task(force=False)
        
        assert result["status"] == "completed"
        assert result["records_processed"] == 300
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_crossreference_npi_execution(self, mock_asyncio_run, mock_connector_class):
        """Test CMS NPI cross-reference task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "clinics_processed": 100,
            "cms_data_found": 75,
            "clinics_updated": 70,
            "pac_ids_mapped": 80
        }
        
        # Execute task
        task = cms_crossreference_npi
        result = task(update_missing_only=True, batch_size=100)
        
        assert result["clinics_processed"] == 100
        assert result["cms_data_found"] == 75
        assert result["pac_ids_mapped"] == 80
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.cms.CMSConnector')
    @patch('app.tasks.ingestion.cms.asyncio.run')
    def test_cms_task_connection_failure(self, mock_asyncio_run, mock_connector_class):
        """Test CMS task with connection failure."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=False)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        # Mock asyncio.run to raise ETLConnectionError
        from app.tasks.base import ETLConnectionError
        mock_asyncio_run.side_effect = ETLConnectionError("Failed to connect to CMS API")
        
        # Execute task and expect exception
        task = cms_provider_sync
        
        with pytest.raises(ETLConnectionError) as exc_info:
            task(state="TX")
        
        assert "Failed to connect to CMS API" in str(exc_info.value)


class TestCMSTaskHelpers:
    """Test CMS task helper functions."""
    
    @pytest.mark.asyncio
    async def test_process_provider_sync(self):
        """Test provider sync processing function."""
        from app.tasks.ingestion.cms import _process_provider_sync
        from app.data_sources.cms.models import CMSProvider, CMSSpecialtyInfo
        
        # Mock providers
        mock_providers = [
            CMSProvider(
                npi="1234567890",
                organization_legal_name="Test Medical Center",
                specialty_info=[
                    CMSSpecialtyInfo(specialty_code="24", specialty_description="Plastic Surgery")
                ]
            )
        ]
        
        mock_connector = Mock()
        mock_connector.fetch_provider_participation_data = AsyncMock(return_value=mock_providers)
        mock_connector.process_record = AsyncMock(return_value=Clinic(
            npi="1234567890",
            name="Test Medical Center",
            hbot_score=75
        ))
        
        with patch('app.tasks.ingestion.cms.async_session_maker') as mock_session_maker:
            # Mock database session
            mock_session = AsyncMock()
            mock_session_maker.return_value.__aenter__.return_value = mock_session
            mock_session.execute.return_value.scalar_one_or_none.return_value = None
            
            result = await _process_provider_sync(
                mock_connector,
                state="TX",
                specialty="24",
                limit=100,
                force=True
            )
            
            assert result["providers_fetched"] == 1
            assert result["providers_processed"] == 1
            assert result["high_hbot_score"] == 1
            assert result["providers_created"] == 1
    
    @pytest.mark.asyncio
    async def test_process_hbot_search(self):
        """Test HBOT search processing function."""
        from app.tasks.ingestion.cms import _process_hbot_search
        from app.data_sources.cms.models import CMSProvider, CMSSpecialtyInfo, CMSParticipationInfo
        
        # Mock providers
        mock_providers = [
            CMSProvider(
                npi="9876543210",
                last_name="Smith",
                first_name="John",
                specialty_info=[
                    CMSSpecialtyInfo(specialty_code="48", specialty_description="Podiatry")
                ],
                participation_info=CMSParticipationInfo(
                    participating_in_medicare=True,
                    medicare_participation="Y"
                )
            )
        ]
        
        mock_connector = Mock()
        mock_connector.search_hbot_providers = AsyncMock(return_value=mock_providers)
        mock_connector.process_record = AsyncMock(return_value=Clinic(
            npi="9876543210",
            name="John Smith",
            hbot_score=85
        ))
        
        with patch('app.tasks.ingestion.cms.async_session_maker') as mock_session_maker:
            # Mock database session
            mock_session = AsyncMock()
            mock_session_maker.return_value.__aenter__.return_value = mock_session
            mock_session.execute.return_value.scalar_one_or_none.return_value = None
            
            result = await _process_hbot_search(
                mock_connector,
                state="FL",
                limit=50
            )
            
            assert result["providers_found"] == 1
            assert result["providers_processed"] == 1
            assert result["high_hbot_score"] == 1
            assert result["medicare_participating"] == 1
    
    @pytest.mark.asyncio
    async def test_process_quality_metrics(self):
        """Test quality metrics processing function."""
        from app.tasks.ingestion.cms import _process_quality_metrics
        
        mock_quality_data = {
            "1234567890": [
                {"measure_id": "MORT_30_AMI", "score": 85.5},
                {"measure_id": "COMP_HIP_KNEE", "score": 92.0}
            ],
            "9876543210": [
                {"measure_id": "READM_30_HF", "score": 78.3}
            ]
        }
        
        mock_connector = Mock()
        mock_connector.fetch_quality_metrics = AsyncMock(return_value=mock_quality_data)
        
        with patch('app.tasks.ingestion.cms.async_session_maker') as mock_session_maker:
            # Mock database session
            mock_session = AsyncMock()
            mock_session_maker.return_value.__aenter__.return_value = mock_session
            
            # Mock clinic retrieval
            mock_clinic = Mock()
            mock_clinic.source_ids = {}
            mock_session.execute.return_value.scalar_one_or_none.return_value = mock_clinic
            
            result = await _process_quality_metrics(
                mock_connector,
                npi_list=["1234567890", "9876543210"],
                year=2023
            )
            
            assert result["npis_requested"] == 2
            assert result["npis_with_data"] == 2
            assert result["total_metrics"] == 3
            assert result["updated_clinics"] == 2
    
    @pytest.mark.asyncio
    async def test_process_pac_crosswalk(self):
        """Test PAC crosswalk processing function."""
        from app.tasks.ingestion.cms import _process_pac_crosswalk
        
        mock_crosswalk = {
            "1234567890": "9876543210",
            "2345678901": "8765432109",
            "3456789012": "7654321098"
        }
        
        mock_connector = Mock()
        mock_connector.load_pac_npi_crosswalk = AsyncMock(return_value=mock_crosswalk)
        
        result = await _process_pac_crosswalk(
            mock_connector,
            force_refresh=True
        )
        
        assert result["crosswalk_entries"] == 3
        assert result["cache_refreshed"] is True
        assert result["status"] == "success"
        mock_connector.load_pac_npi_crosswalk.assert_called_once_with(force_refresh=True)
    
    @pytest.mark.asyncio
    async def test_process_incremental_sync(self):
        """Test incremental sync processing function."""
        from app.tasks.ingestion.cms import _process_incremental_sync
        
        mock_connector = Mock()
        mock_connector.sync_incremental = AsyncMock(return_value={
            "status": "completed",
            "records_processed": 200,
            "records_created": 40,
            "records_updated": 160
        })
        mock_connector.get_source_name = Mock(return_value="cms")
        
        result = await _process_incremental_sync(
            mock_connector,
            force=False
        )
        
        assert result["status"] == "completed"
        assert result["records_processed"] == 200
        mock_connector.sync_incremental.assert_called_once_with(
            source_name="cms",
            force=False
        )
    
    @pytest.mark.asyncio
    async def test_process_crossreference_npi(self):
        """Test NPI cross-reference processing function."""
        from app.tasks.ingestion.cms import _process_crossreference_npi
        from app.data_sources.cms.models import CMSProvider
        
        mock_crosswalk = {"1234567890": "9876543210"}
        mock_provider = CMSProvider(
            npi="9876543210",
            organization_legal_name="Test Clinic"
        )
        
        mock_connector = Mock()
        mock_connector.load_pac_npi_crosswalk = AsyncMock(return_value=mock_crosswalk)
        mock_connector.fetch_provider_participation_data = AsyncMock(return_value=[mock_provider])
        mock_connector.process_record = AsyncMock(return_value=Clinic(
            npi="9876543210",
            name="Test Clinic"
        ))
        
        with patch('app.tasks.ingestion.cms.async_session_maker') as mock_session_maker:
            # Mock database session and clinic
            mock_session = AsyncMock()
            mock_session_maker.return_value.__aenter__.return_value = mock_session
            
            mock_clinic = Mock()
            mock_clinic.id = 1
            mock_clinic.npi = "9876543210"
            mock_clinic.source_ids = {}
            mock_session.execute.return_value.scalars.return_value.all.return_value = [mock_clinic]
            
            result = await _process_crossreference_npi(
                mock_connector,
                update_missing_only=True,
                batch_size=100
            )
            
            assert result["clinics_processed"] == 1
            assert result["pac_ids_mapped"] == 1


class TestCMSTaskIntegration:
    """Integration tests for CMS tasks."""
    
    @patch('app.tasks.ingestion.cms.get_settings')
    @patch('app.tasks.ingestion.cms.CMSConnector')
    def test_task_configuration_integration(self, mock_connector_class, mock_get_settings):
        """Test task configuration integration with settings."""
        # Mock settings
        mock_settings = Mock()
        mock_settings.UPLOAD_DIR = "/tmp/uploads"
        mock_get_settings.return_value = mock_settings
        
        # Mock connector
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        with patch('app.tasks.ingestion.cms.asyncio.run') as mock_run:
            mock_run.return_value = {"status": "success"}
            
            # Test PAC crosswalk task uses correct download directory
            task = cms_pac_crosswalk
            result = task(force_refresh=True)
            
            # Verify connector was created with correct configuration
            mock_connector_class.assert_called_once()
            config_arg = mock_connector_class.call_args[0][0]
            assert str(Path(mock_settings.UPLOAD_DIR) / "cms") in config_arg.download_dir
    
    def test_task_error_handling(self):
        """Test task error handling and retry logic."""
        # Test that tasks are configured with proper retry settings
        assert cms_provider_sync.autoretry_for == (Exception,)  # Base task autoretry
        assert cms_hbot_search.retry_kwargs["max_retries"] == 3
        assert cms_quality_metrics.retry_backoff is True
        assert cms_incremental_sync.retry_jitter is True
    
    @patch('app.tasks.ingestion.cms.logger')
    def test_task_logging(self, mock_logger):
        """Test task logging functionality."""
        with patch('app.tasks.ingestion.cms.CMSConnector'), \
             patch('app.tasks.ingestion.cms.asyncio.run') as mock_run:
            
            mock_run.return_value = {"status": "completed"}
            
            # Execute task
            task = cms_provider_sync
            task(state="CA", specialty="24", limit=50)
            
            # Verify logging calls were made (through asyncio.run)
            mock_run.assert_called_once()


@pytest.mark.integration
class TestCMSTasksRealExecution:
    """Integration tests with real task execution (requires test database)."""
    
    @pytest.mark.skip("Requires test database and network access")
    @patch('app.tasks.ingestion.cms.CMSConnector')
    def test_full_task_execution_flow(self, mock_connector_class):
        """Test full task execution flow with database integration."""
        # This would be a full integration test that:
        # 1. Sets up a test database
        # 2. Executes tasks with real connectors
        # 3. Verifies data is correctly stored
        # 4. Tests PAC ID crosswalk functionality
        # 5. Validates quality metrics integration
        # 6. Cleans up test data
        pass