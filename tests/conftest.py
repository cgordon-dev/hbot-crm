"""
Simplified Test Configuration

Basic pytest configuration with mock fixtures for testing ETL functionality
without requiring all dependencies to be installed.
"""

import pytest
from unittest.mock import Mock, AsyncMock, MagicMock
from datetime import datetime


@pytest.fixture
def mock_async_session():
    """Mock async database session."""
    session = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.close = AsyncMock()
    session.execute = AsyncMock()
    session.scalar = AsyncMock()
    return session


@pytest.fixture
def sample_clinic_data():
    """Sample clinic data for testing."""
    return {
        "npi": "1234567893",
        "name": "Advanced Medical Center",
        "entity_type": "Organization",
        "address_line1": "123 Main Street",
        "city": "Beverly Hills",
        "state": "CA",
        "zip_code": "90210",
        "phone": "5551234567",
        "primary_taxonomy": "207X00000X",
        "is_active": True,
        "data_source": "nppes"
    }


@pytest.fixture
def sample_nppes_record():
    """Sample NPPES record for testing."""
    return {
        'NPI': '1234567893',
        'Entity Type Code': '1',
        'Provider Organization Name (Legal Business Name)': 'Advanced Medical Center',
        'Provider First Line Business Practice Location Address': '123 Main Street',
        'Provider Business Practice Location Address City Name': 'Beverly Hills',
        'Provider Business Practice Location Address State Name': 'CA',
        'Provider Business Practice Location Address Postal Code': '90210',
        'Provider Business Practice Location Address Telephone Number': '5551234567',
        'Healthcare Provider Taxonomy Code_1': '207X00000X'
    }


@pytest.fixture
def sample_cms_provider():
    """Sample CMS provider data."""
    return {
        'npi': '1234567893',
        'pac_id': 'PAC123456789',
        'organization_name': 'Advanced Medical Center',
        'address_line_1': '123 Main Street',
        'city': 'Beverly Hills',
        'state': 'CA',
        'zip_code': '90210',
        'phone_number': '5551234567',
        'specialty_code': '14',
        'medicare_participation': 'Y',
        'number_of_services': 2500
    }


@pytest.fixture
def mock_celery_task():
    """Mock Celery task result."""
    task = Mock()
    task.id = "test-task-123"
    task.status = "SUCCESS"
    task.ready.return_value = True
    task.successful.return_value = True
    task.result = {
        "records_processed": 1000,
        "records_successful": 950,
        "records_failed": 50,
        "execution_time": 120.5
    }
    return task


@pytest.fixture
def mock_etl_job_status():
    """Mock ETL job status enum."""
    class MockETLJobStatus:
        PENDING = "pending"
        RUNNING = "running"
        COMPLETED = "completed"
        FAILED = "failed"
        CANCELLED = "cancelled"
    
    return MockETLJobStatus


# Test utility functions
def create_mock_base_etl_task():
    """Create a mock base ETL task for testing."""
    class MockBaseETLTask:
        def __init__(self):
            self._session = None
            self._task_log = None
            self._start_time = None
            self._processed_count = 0
            self._success_count = 0
            self._error_count = 0
            self._errors = []
            self.update_state = Mock()  # Add mock update_state method
        
        def record_success(self, count=1):
            self._success_count += count
            self._processed_count += count
        
        def record_error(self, error_msg, count=1):
            self._error_count += count
            self._processed_count += count
            self._errors.append(error_msg)
        
        def calculate_checksum(self, data):
            import hashlib
            if isinstance(data, dict):
                data = str(sorted(data.items()))
            elif not isinstance(data, str):
                data = str(data)
            return hashlib.md5(data.encode()).hexdigest()
        
        def update_progress(self, current, total, message=""):
            # Call the mock update_state method
            self.update_state(
                'PROGRESS',
                meta={
                    'current': current,
                    'total': total,
                    'progress': (current / total) * 100 if total > 0 else 0,
                    'message': message
                }
            )
    
    return MockBaseETLTask()


# Pytest configuration
def pytest_configure(config):
    """Configure pytest with custom markers."""
    config.addinivalue_line("markers", "slow: marks tests as slow")
    config.addinivalue_line("markers", "external_api: marks tests as requiring external APIs")
    config.addinivalue_line("markers", "database: marks tests as requiring database")
    config.addinivalue_line("markers", "etl: marks tests as ETL-related")
    config.addinivalue_line("markers", "integration: marks tests as integration tests")
    config.addinivalue_line("markers", "unit: marks tests as unit tests")