"""
Tests for NPPES Celery tasks.
"""

import asyncio
import pytest
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch
from typing import Dict, Any

from app.tasks.ingestion.nppes import (
    nppes_api_sync,
    nppes_hbot_search,
    nppes_csv_download,
    nppes_csv_process,
    nppes_incremental_sync
)
from app.data_sources.nppes import NPPESConnector, NPPESConfig
from app.models.clinic import Clinic


class TestNPPESTasks:
    """Test NPPES Celery tasks."""
    
    @pytest.fixture
    def mock_connector(self):
        """Mock NPPES connector."""
        connector = Mock(spec=NPPESConnector)
        connector.validate_connection = AsyncMock(return_value=True)
        connector.sync_incremental = AsyncMock(return_value={
            "status": "completed",
            "records_processed": 100,
            "records_created": 25,
            "records_updated": 75
        })
        connector.search_hbot_providers = AsyncMock(return_value=[])
        connector.get_source_name = Mock(return_value="nppes")
        return connector
    
    @pytest.fixture
    def mock_config(self):
        """Mock NPPES configuration."""
        return NPPESConfig(
            timeout=30,
            max_retries=2,
            rate_limit=60,
            batch_size=500
        )
    
    def test_nppes_api_sync_task_definition(self):
        """Test NPPES API sync task is properly defined."""
        assert nppes_api_sync.name == "app.tasks.ingestion.nppes_api_sync"
        assert nppes_api_sync.max_retries == 3
        assert nppes_api_sync.default_retry_delay == 300
    
    def test_nppes_hbot_search_task_definition(self):
        """Test NPPES HBOT search task is properly defined."""
        assert nppes_hbot_search.name == "app.tasks.ingestion.nppes_hbot_search"
        assert nppes_hbot_search.max_retries == 3
        assert nppes_hbot_search.default_retry_delay == 600
    
    def test_nppes_csv_download_task_definition(self):
        """Test NPPES CSV download task is properly defined."""
        assert nppes_csv_download.name == "app.tasks.ingestion.nppes_csv_download"
        assert nppes_csv_download.max_retries == 2
        assert nppes_csv_download.default_retry_delay == 1800
    
    def test_nppes_csv_process_task_definition(self):
        """Test NPPES CSV process task is properly defined."""
        assert nppes_csv_process.name == "app.tasks.ingestion.nppes_csv_process"
        assert nppes_csv_process.max_retries == 2
        assert nppes_csv_process.soft_time_limit == 7200
        assert nppes_csv_process.time_limit == 10800
    
    def test_nppes_incremental_sync_task_definition(self):
        """Test NPPES incremental sync task is properly defined."""
        assert nppes_incremental_sync.name == "app.tasks.ingestion.nppes_incremental_sync"
        assert nppes_incremental_sync.max_retries == 2
        assert nppes_incremental_sync.default_retry_delay == 3600
    
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    @patch('app.tasks.ingestion.nppes.asyncio.run')
    def test_nppes_api_sync_execution(self, mock_asyncio_run, mock_connector_class):
        """Test NPPES API sync task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        # Mock the async context manager
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        # Mock the task's run_with_logging method
        mock_task = Mock()
        mock_task.run_with_logging = AsyncMock(return_value={"status": "completed"})
        
        def mock_async_func():
            async def _sync():
                async with mock_connector as connector:
                    return await mock_task.run_with_logging(
                        "nppes_api_sync",
                        "nppes",
                        connector=connector,
                        state="CA",
                        limit=100,
                        force=False
                    )
            return _sync()
        
        mock_asyncio_run.return_value = {"status": "completed"}
        
        # Execute task
        task = nppes_api_sync
        result = task(state="CA", limit=100, force=False)
        
        assert result["status"] == "completed"
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    @patch('app.tasks.ingestion.nppes.asyncio.run')
    def test_nppes_hbot_search_execution(self, mock_asyncio_run, mock_connector_class):
        """Test NPPES HBOT search task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "providers_found": 10,
            "providers_processed": 10,
            "high_hbot_score": 3
        }
        
        # Execute task
        task = nppes_hbot_search
        result = task(state="TX", limit=50)
        
        assert result["providers_found"] == 10
        assert result["high_hbot_score"] == 3
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    @patch('app.tasks.ingestion.nppes.asyncio.run')
    def test_nppes_csv_download_execution(self, mock_asyncio_run, mock_connector_class):
        """Test NPPES CSV download task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "status": "success",
            "file_path": "/tmp/nppes_data.zip",
            "file_size": 1024000,
            "downloaded": True
        }
        
        # Execute task
        task = nppes_csv_download
        result = task(date_string="20240101", force=True)
        
        assert result["status"] == "success"
        assert result["downloaded"] is True
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    @patch('app.tasks.ingestion.nppes.asyncio.run')
    def test_nppes_csv_process_execution(self, mock_asyncio_run, mock_connector_class):
        """Test NPPES CSV process task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "total_records": 1000,
            "processed_records": 950,
            "successful_records": 900,
            "failed_records": 50,
            "hbot_relevant_records": 150,
            "success_rate": 94.7
        }
        
        # Execute task
        task = nppes_csv_process
        result = task(
            file_path="/tmp/nppes_data.csv",
            chunk_size=500,
            filter_hbot=True,
            force=False
        )
        
        assert result["total_records"] == 1000
        assert result["processed_records"] == 950
        assert result["hbot_relevant_records"] == 150
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    @patch('app.tasks.ingestion.nppes.asyncio.run')
    def test_nppes_incremental_sync_execution(self, mock_asyncio_run, mock_connector_class):
        """Test NPPES incremental sync task execution."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=True)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        mock_asyncio_run.return_value = {
            "status": "completed",
            "records_processed": 500,
            "records_created": 100,
            "records_updated": 400,
            "duration_seconds": 120.5
        }
        
        # Execute task
        task = nppes_incremental_sync
        result = task(force=False)
        
        assert result["status"] == "completed"
        assert result["records_processed"] == 500
        mock_asyncio_run.assert_called_once()
    
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    @patch('app.tasks.ingestion.nppes.asyncio.run')
    def test_nppes_task_connection_failure(self, mock_asyncio_run, mock_connector_class):
        """Test NPPES task with connection failure."""
        # Setup mocks
        mock_connector = Mock()
        mock_connector.validate_connection = AsyncMock(return_value=False)
        mock_connector_class.return_value = mock_connector
        
        mock_connector.__aenter__ = AsyncMock(return_value=mock_connector)
        mock_connector.__aexit__ = AsyncMock(return_value=None)
        
        # Mock asyncio.run to raise ETLConnectionError
        from app.tasks.base import ETLConnectionError
        mock_asyncio_run.side_effect = ETLConnectionError("Failed to connect to NPPES API")
        
        # Execute task and expect exception
        task = nppes_api_sync
        
        with pytest.raises(ETLConnectionError) as exc_info:
            task(state="CA")
        
        assert "Failed to connect to NPPES API" in str(exc_info.value)


class TestNPPESTaskHelpers:
    """Test NPPES task helper functions."""
    
    @pytest.mark.asyncio
    async def test_process_api_sync(self):
        """Test API sync processing function."""
        from app.tasks.ingestion.nppes import _process_api_sync
        
        mock_connector = Mock()
        mock_connector.sync_incremental = AsyncMock(return_value={
            "status": "completed",
            "records_processed": 100
        })
        mock_connector.get_source_name = Mock(return_value="nppes")
        
        result = await _process_api_sync(
            mock_connector,
            state="FL",
            limit=200,
            force=True
        )
        
        assert result["status"] == "completed"
        assert result["records_processed"] == 100
        mock_connector.sync_incremental.assert_called_once_with(
            source_name="nppes",
            force=True
        )
    
    @pytest.mark.asyncio
    async def test_process_hbot_search(self):
        """Test HBOT search processing function."""
        from app.tasks.ingestion.nppes import _process_hbot_search
        from app.data_sources.nppes.models import NPPESProvider, NPPESTaxonomy
        
        # Mock providers
        mock_providers = [
            NPPESProvider(
                npi="1234567893",
                entity_type_code=1,
                provider_first_name="John",
                provider_last_name="Smith",
                npi_status="A",
                taxonomies=[
                    NPPESTaxonomy(code="163W00000X", desc="Wound Specialist", primary=True)
                ]
            )
        ]
        
        mock_connector = Mock()
        mock_connector.search_hbot_providers = AsyncMock(return_value=mock_providers)
        mock_connector.process_record = AsyncMock(return_value=Clinic(
            npi="1234567893",
            name="John Smith",
            hbot_score=85
        ))
        
        with patch('app.tasks.ingestion.nppes.async_session_maker') as mock_session_maker:
            # Mock database session
            mock_session = AsyncMock()
            mock_session_maker.return_value.__aenter__.return_value = mock_session
            mock_session.execute.return_value.scalar_one_or_none.return_value = None
            
            result = await _process_hbot_search(
                mock_connector,
                state="CA",
                limit=100
            )
            
            assert result["providers_found"] == 1
            assert result["providers_processed"] == 1
            assert result["high_hbot_score"] == 1
            assert result["providers_created"] == 1
    
    @pytest.mark.asyncio
    async def test_process_csv_download(self):
        """Test CSV download processing function."""
        from app.tasks.ingestion.nppes import _process_csv_download
        
        mock_connector = Mock()
        mock_file_path = Path("/tmp/test_file.zip")
        mock_file_path.touch()  # Create test file
        
        try:
            mock_connector.download_csv_file = AsyncMock(return_value=mock_file_path)
            
            result = await _process_csv_download(
                mock_connector,
                date_string="20240101",
                force=True
            )
            
            assert result["status"] == "success"
            assert result["file_path"] == str(mock_file_path)
            assert result["downloaded"] is True
            assert result["file_size"] > 0
        finally:
            mock_file_path.unlink()  # Clean up
    
    @pytest.mark.asyncio
    async def test_process_csv_file(self):
        """Test CSV file processing function."""
        from app.tasks.ingestion.nppes import _process_csv_file
        
        mock_connector = Mock()
        mock_connector.process_csv_file = AsyncMock(return_value={
            "total_records": 500,
            "processed_records": 480,
            "successful_records": 450,
            "failed_records": 30,
            "success_rate": 93.75
        })
        
        result = await _process_csv_file(
            mock_connector,
            file_path="/tmp/test.csv",
            filter_hbot=True,
            force=False
        )
        
        assert result["total_records"] == 500
        assert result["processed_records"] == 480
        assert result["success_rate"] == 93.75
        mock_connector.process_csv_file.assert_called_once_with(
            file_path="/tmp/test.csv",
            filter_hbot=True
        )
    
    @pytest.mark.asyncio
    async def test_process_incremental_sync(self):
        """Test incremental sync processing function."""
        from app.tasks.ingestion.nppes import _process_incremental_sync
        
        mock_connector = Mock()
        mock_connector.sync_incremental = AsyncMock(return_value={
            "status": "completed",
            "records_processed": 250,
            "records_created": 50,
            "records_updated": 200
        })
        mock_connector.get_source_name = Mock(return_value="nppes")
        
        result = await _process_incremental_sync(
            mock_connector,
            force=True
        )
        
        assert result["status"] == "completed"
        assert result["records_processed"] == 250
        mock_connector.sync_incremental.assert_called_once_with(
            source_name="nppes",
            force=True
        )


class TestNPPESTaskIntegration:
    """Integration tests for NPPES tasks."""
    
    @patch('app.tasks.ingestion.nppes.get_settings')
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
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
        
        with patch('app.tasks.ingestion.nppes.asyncio.run') as mock_run:
            mock_run.return_value = {"status": "success"}
            
            # Test CSV download task uses correct download directory
            task = nppes_csv_download
            result = task(date_string="20240101")
            
            # Verify connector was created with correct configuration
            mock_connector_class.assert_called_once()
            config_arg = mock_connector_class.call_args[0][0]
            assert str(Path(mock_settings.UPLOAD_DIR) / "nppes") in config_arg.download_dir
    
    def test_task_error_handling(self):
        """Test task error handling and retry logic."""
        # Test that tasks are configured with proper retry settings
        assert nppes_api_sync.autoretry_for == (Exception,)  # Base task autoretry
        assert nppes_hbot_search.retry_kwargs["max_retries"] == 3
        assert nppes_csv_process.retry_backoff is True
        assert nppes_incremental_sync.retry_jitter is True
    
    @patch('app.tasks.ingestion.nppes.logger')
    def test_task_logging(self, mock_logger):
        """Test task logging functionality."""
        with patch('app.tasks.ingestion.nppes.NPPESConnector'), \
             patch('app.tasks.ingestion.nppes.asyncio.run') as mock_run:
            
            mock_run.return_value = {"status": "completed"}
            
            # Execute task
            task = nppes_api_sync
            task(state="NY", limit=50)
            
            # Verify logging calls were made (through asyncio.run)
            mock_run.assert_called_once()


@pytest.mark.integration
class TestNPPESTasksRealExecution:
    """Integration tests with real task execution (requires test database)."""
    
    @pytest.mark.skip("Requires test database and network access")
    @patch('app.tasks.ingestion.nppes.NPPESConnector')
    def test_full_task_execution_flow(self, mock_connector_class):
        """Test full task execution flow with database integration."""
        # This would be a full integration test that:
        # 1. Sets up a test database
        # 2. Executes tasks with real connectors
        # 3. Verifies data is correctly stored
        # 4. Cleans up test data
        pass