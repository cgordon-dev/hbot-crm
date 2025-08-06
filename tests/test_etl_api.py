"""
Unit Tests for ETL API Endpoints

Tests for the ETL management API endpoints including job triggering,
status monitoring, and system health checks.
"""

import pytest
from unittest.mock import Mock, patch, AsyncMock
from datetime import datetime, timedelta
from fastapi.testclient import TestClient
from httpx import AsyncClient

from app.main import app
from app.models.etl import ETLJobStatus


class TestETLEndpoints:
    """Test ETL API endpoints."""
    
    @pytest.fixture
    def client(self):
        """Create test client."""
        return TestClient(app)
    
    @pytest.fixture
    def mock_db_session(self):
        """Mock database session."""
        return AsyncMock()
    
    def test_health_endpoint(self, client):
        """Test ETL health endpoint."""
        with patch('app.tasks.monitoring.health_check_workers') as mock_health:
            # Mock successful health check
            mock_task = Mock()
            mock_task.get.return_value = {
                'status': 'healthy',
                'workers': {'worker1': {'status': 'online'}},
                'queues': {'etl_high_priority': 0}
            }
            mock_health.apply_async.return_value = mock_task
            
            response = client.get("/api/v1/etl/health")
            
            assert response.status_code == 200
            data = response.json()
            assert data['status'] == 'healthy'
            assert 'workers' in data
    
    def test_nppes_download_trigger(self, client):
        """Test NPPES download trigger endpoint."""
        with patch('app.tasks.ingestion.nppes.download_nppes_data') as mock_task:
            # Mock Celery task
            mock_result = Mock()
            mock_result.id = 'test-task-id-123'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post(
                "/api/v1/etl/nppes/download",
                json={"force": False, "priority": 8}
            )
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-task-id-123'
            assert data['job_type'] == 'nppes_download'
            assert data['source'] == 'nppes'
            assert data['status'] == 'pending'
    
    def test_nppes_processing_trigger(self, client):
        """Test NPPES processing trigger endpoint."""
        with patch('app.tasks.ingestion.nppes.process_nppes_file') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-process-id-456'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post(
                "/api/v1/etl/nppes/process",
                params={
                    "file_path": "/test/path/nppes.csv",
                    "chunk_size": 5000,
                    "force_update": False
                },
                json={"priority": 9}
            )
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-process-id-456'
            assert data['job_type'] == 'nppes_processing'
            assert data['estimated_duration'] == 7200
    
    def test_deduplication_trigger(self, client):
        """Test deduplication trigger endpoint."""
        with patch('app.tasks.processing.deduplication.deduplicate_clinics') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-dedup-id-789'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post(
                "/api/v1/etl/processing/deduplicate",
                params={
                    "auto_merge_threshold": 0.95,
                    "batch_size": 1000
                },
                json={"priority": 7}
            )
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-dedup-id-789'
            assert data['job_type'] == 'deduplication'
    
    def test_lead_scoring_trigger(self, client):
        """Test lead scoring trigger endpoint."""
        with patch('app.tasks.processing.lead_scoring.calculate_hbot_potential_scores') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-scoring-id-101'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post(
                "/api/v1/etl/processing/lead-scoring",
                params={
                    "batch_size": 1000,
                    "update_database": True
                },
                json={"priority": 6}
            )
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-scoring-id-101'
            assert data['job_type'] == 'lead_scoring'
    
    def test_task_status_endpoint(self, client):
        """Test task status endpoint."""
        with patch('app.celery.celery_app') as mock_celery:
            # Mock Celery AsyncResult
            mock_result = Mock()
            mock_result.status = 'SUCCESS'
            mock_result.ready.return_value = True
            mock_result.successful.return_value = True
            mock_result.result = {
                'records_processed': 1000,
                'records_successful': 950,
                'records_failed': 50
            }
            mock_celery.AsyncResult.return_value = mock_result
            
            response = client.get("/api/v1/etl/tasks/test-task-id/status")
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-task-id'
            assert data['status'] == 'success'
            assert 'result' in data
    
    def test_task_cancel_endpoint(self, client):
        """Test task cancellation endpoint."""
        with patch('app.celery.celery_app') as mock_celery:
            mock_celery.control.revoke.return_value = None
            
            response = client.delete("/api/v1/etl/tasks/test-task-id")
            
            assert response.status_code == 200
            data = response.json()
            assert data['status'] == 'cancelled'
            assert 'test-task-id' in data['message']
    
    def test_csv_upload_endpoint(self, client):
        """Test CSV file upload endpoint."""
        with patch('app.tasks.ingestion.manual_uploads.process_manual_csv_upload') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-upload-id-202'
            mock_task.apply_async.return_value = mock_result
            
            # Create test CSV content
            csv_content = "npi,name,address\n1234567893,Test Clinic,123 Main St"
            
            response = client.post(
                "/api/v1/etl/upload/csv",
                files={"file": ("test.csv", csv_content, "text/csv")},
                params={"batch_size": 500, "validate_first": True}
            )
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-upload-id-202'
            assert data['job_type'] == 'csv_upload'
    
    def test_metrics_endpoint(self, client):
        """Test metrics collection endpoint."""
        with patch('app.tasks.monitoring.collect_performance_metrics') as mock_task:
            mock_result = Mock()
            mock_result.get.return_value = {
                'task_counts': {'completed': 100, 'failed': 5},
                'avg_execution_time': 45.2,
                'queue_lengths': {'etl_high_priority': 2, 'etl_processing': 5}
            }
            mock_task.apply_async.return_value = mock_result
            
            response = client.get("/api/v1/etl/metrics?hours_back=24")
            
            assert response.status_code == 200
            data = response.json()
            assert 'task_counts' in data
            assert 'avg_execution_time' in data
    
    def test_queue_info_endpoint(self, client):
        """Test queue information endpoint."""
        with patch('app.celery.get_worker_stats') as mock_stats, \
             patch('app.celery.get_queue_lengths') as mock_lengths:
            
            mock_stats.return_value = {
                'worker1@hostname': {'status': 'online', 'active_tasks': 2}
            }
            mock_lengths.return_value = {
                'etl_high_priority': 3,
                'etl_processing': 7,
                'default': 1
            }
            
            response = client.get("/api/v1/etl/queues")
            
            assert response.status_code == 200
            data = response.json()
            assert 'workers' in data
            assert 'queues' in data
            assert 'system_info' in data
    
    def test_maintenance_cleanup_trigger(self, client):
        """Test maintenance cleanup trigger."""
        with patch('app.tasks.maintenance.cleanup_old_task_logs') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-cleanup-id-303'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post(
                "/api/v1/etl/maintenance/cleanup",
                params={"days_old": 30}
            )
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-cleanup-id-303'
            assert data['job_type'] == 'cleanup'
    
    def test_database_optimization_trigger(self, client):
        """Test database optimization trigger."""
        with patch('app.tasks.maintenance.optimize_database') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-optimize-id-404'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post("/api/v1/etl/maintenance/optimize")
            
            assert response.status_code == 200
            data = response.json()
            assert data['task_id'] == 'test-optimize-id-404'
            assert data['job_type'] == 'database_optimization'


class TestETLErrorHandling:
    """Test error handling in ETL endpoints."""
    
    @pytest.fixture
    def client(self):
        return TestClient(app)
    
    def test_invalid_task_id_status(self, client):
        """Test error handling for invalid task ID."""
        with patch('app.celery.celery_app') as mock_celery:
            mock_result = Mock()
            mock_result.status = 'FAILURE'
            mock_result.ready.return_value = True
            mock_result.successful.return_value = False
            mock_result.info = 'Task failed with error'
            mock_celery.AsyncResult.return_value = mock_result
            
            response = client.get("/api/v1/etl/tasks/invalid-task-id/status")
            
            assert response.status_code == 200
            data = response.json()
            assert data['status'] == 'failure'
            assert 'error' in data
    
    def test_task_trigger_failure(self, client):
        """Test error handling when task trigger fails."""
        with patch('app.tasks.ingestion.nppes.download_nppes_data') as mock_task:
            mock_task.apply_async.side_effect = Exception("Task trigger failed")
            
            response = client.post("/api/v1/etl/nppes/download")
            
            assert response.status_code == 500
            assert "Failed to trigger NPPES download" in response.json()['detail']
    
    def test_health_check_timeout(self, client):
        """Test health check timeout handling."""
        with patch('app.tasks.monitoring.health_check_workers') as mock_health:
            mock_task = Mock()
            mock_task.get.side_effect = Exception("Health check timeout")
            mock_health.apply_async.return_value = mock_task
            
            response = client.get("/api/v1/etl/health")
            
            assert response.status_code == 500
            assert "Health check failed" in response.json()['detail']


class TestETLValidation:
    """Test input validation for ETL endpoints."""
    
    @pytest.fixture
    def client(self):
        return TestClient(app)
    
    def test_invalid_priority_value(self, client):
        """Test validation of priority parameter."""
        with patch('app.tasks.ingestion.nppes.download_nppes_data') as mock_task:
            mock_result = Mock()
            mock_result.id = 'test-id'
            mock_task.apply_async.return_value = mock_result
            
            response = client.post(
                "/api/v1/etl/nppes/download",
                json={"priority": 15}  # Invalid: should be 1-10
            )
            
            # Should still work but priority should be clamped
            assert response.status_code == 200
    
    def test_invalid_batch_size(self, client):
        """Test validation of batch size parameters."""
        response = client.post(
            "/api/v1/etl/nppes/process",
            params={
                "file_path": "/test/path/nppes.csv",
                "chunk_size": 50  # Invalid: below minimum
            }
        )
        
        # Should return validation error
        assert response.status_code == 422
    
    def test_missing_required_params(self, client):
        """Test missing required parameters."""
        response = client.post("/api/v1/etl/nppes/process")
        
        # Should return validation error for missing file_path
        assert response.status_code == 422


if __name__ == "__main__":
    pytest.main([__file__])