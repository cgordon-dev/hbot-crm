"""
PyTest Configuration and Fixtures

Global test configuration with database fixtures, async support,
and common test utilities for the ClinicLead CRM test suite.
"""

import asyncio
import os
from typing import AsyncGenerator, Generator
from unittest.mock import AsyncMock, MagicMock

import pytest
# import pytest_asyncio  # Optional, only if pytest-asyncio is installed
from fastapi.testclient import TestClient
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.core.config import get_settings
from app.db.base import Base
from app.db.session import get_async_session
from app.main import app
from app.models.clinic import Clinic
from app.models.etl import ETLTaskLog, ETLJobStatus


# Test database URL (in-memory SQLite for fast tests)
TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"


@pytest.fixture(scope="session")
def event_loop() -> Generator[asyncio.AbstractEventLoop, None, None]:
    """Create an instance of the default event loop for the test session."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest.fixture(scope="session")
async def test_engine():
    """Create test database engine."""
    engine = create_async_engine(
        TEST_DATABASE_URL,
        echo=False,
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )
    
    # Create all tables
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    
    yield engine
    
    # Cleanup
    await engine.dispose()


@pytest.fixture
async def test_session(test_engine) -> AsyncGenerator[AsyncSession, None]:
    """Create test database session."""
    async_session = sessionmaker(
        test_engine, class_=AsyncSession, expire_on_commit=False
    )
    
    async with async_session() as session:
        yield session
        await session.rollback()


@pytest.fixture
def test_client() -> Generator[TestClient, None, None]:
    """Create test client for FastAPI app."""
    with TestClient(app) as client:
        yield client


@pytest.fixture
async def async_test_client(test_session: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    """Create async test client with database session override."""
    
    async def override_get_session():
        yield test_session
    
    app.dependency_overrides[get_async_session] = override_get_session
    
    async with AsyncClient(app=app, base_url="http://test") as client:
        yield client
    
    # Clean up dependency override
    app.dependency_overrides.clear()


@pytest.fixture
def mock_settings():
    """Mock application settings for testing."""
    settings = get_settings()
    settings.DEBUG = True
    settings.ENVIRONMENT = "testing"
    settings.DATABASE_URL = TEST_DATABASE_URL
    settings.ENABLE_CACHING = False
    settings.ENABLE_TRACING = False
    return settings


@pytest.fixture
def mock_redis():
    """Mock Redis client for testing."""
    mock_redis = AsyncMock()
    mock_redis.get.return_value = None
    mock_redis.set.return_value = True
    mock_redis.delete.return_value = True
    mock_redis.exists.return_value = False
    return mock_redis


@pytest.fixture
def mock_celery():
    """Mock Celery app for testing."""
    mock_celery = MagicMock()
    mock_celery.send_task.return_value = MagicMock(id="test-task-id")
    return mock_celery


@pytest.fixture
def sample_clinic_data():
    """Sample clinic data for testing."""
    return {
        "npi": "1234567893",
        "name": "Advanced Medical Center",
        "entity_type": "Organization",
        "address_line1": "123 Main Street",
        "address_line2": "Suite 100",
        "city": "Beverly Hills",
        "state": "CA",
        "zip_code": "90210",
        "phone": "5551234567",
        "fax": "5551234568",
        "website": "https://advancedmedical.com",
        "email": "info@advancedmedical.com",
        "primary_taxonomy": "207X00000X",  # Orthopedic Surgery
        "is_active": True,
        "data_source": "nppes"
    }


@pytest.fixture
def sample_etl_task_log():
    """Sample ETL task log data."""
    return {
        "task_id": "test-task-123",
        "job_type": "nppes_processing",
        "source": "nppes",
        "status": ETLJobStatus.COMPLETED,
        "records_processed": 1000,
        "records_successful": 950,
        "records_failed": 50,
        "execution_time": 120.5,
        "metadata": {
            "file_path": "/test/nppes.csv",
            "chunk_size": 5000,
            "worker": "worker1@hostname"
        }
    }


@pytest.fixture
def mock_nppes_csv_data():
    """Mock NPPES CSV data for testing."""
    return [
        {
            'NPI': '1234567893',
            'Entity Type Code': '1',
            'Provider Organization Name (Legal Business Name)': 'Advanced Medical Center',
            'Provider First Line Business Practice Location Address': '123 Main Street',
            'Provider Business Practice Location Address City Name': 'Beverly Hills',
            'Provider Business Practice Location Address State Name': 'CA',
            'Provider Business Practice Location Address Postal Code': '90210',
            'Provider Business Practice Location Address Telephone Number': '5551234567',
            'Healthcare Provider Taxonomy Code_1': '207X00000X'
        },
        {
            'NPI': '9876543210',
            'Entity Type Code': '1',
            'Provider Organization Name (Legal Business Name)': 'Family Health Clinic',
            'Provider First Line Business Practice Location Address': '456 Oak Avenue',
            'Provider Business Practice Location Address City Name': 'Los Angeles',
            'Provider Business Practice Location Address State Name': 'CA',
            'Provider Business Practice Location Address Postal Code': '90001',
            'Provider Business Practice Location Address Telephone Number': '5559876543',
            'Healthcare Provider Taxonomy Code_1': '207Q00000X'
        }
    ]


@pytest.fixture
def mock_cms_provider_data():
    """Mock CMS provider data."""
    return [
        {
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
    ]


@pytest.fixture
def mock_google_maps_response():
    """Mock Google Maps geocoding response."""
    return [{
        'geometry': {
            'location': {
                'lat': 34.0736,
                'lng': -118.4004
            }
        },
        'formatted_address': '123 Main St, Beverly Hills, CA 90210, USA',
        'place_id': 'ChIJTest123',
        'address_components': [
            {'long_name': '123', 'short_name': '123', 'types': ['street_number']},
            {'long_name': 'Main Street', 'short_name': 'Main St', 'types': ['route']},
            {'long_name': 'Beverly Hills', 'short_name': 'Beverly Hills', 'types': ['locality']},
            {'long_name': 'California', 'short_name': 'CA', 'types': ['administrative_area_level_1']},
            {'long_name': '90210', 'short_name': '90210', 'types': ['postal_code']}
        ]
    }]


@pytest.fixture
def mock_celery_task_result():
    """Mock Celery task result."""
    task = MagicMock()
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
def sample_lead_data():
    """Sample lead data for testing."""
    return {
        "npi": "1234567890",
        "first_name": "John",
        "last_name": "Doe",
        "credential": "MD",
        "business_name": "Test Medical Practice",
        "address_line_1": "123 Main St",
        "city": "Anytown",
        "state": "CA",
        "postal_code": "12345",
        "phone": "555-123-4567",
        "specialization": "Internal Medicine",
        "is_hbot_provider": False,
        "lead_score": 0.0,
    }


@pytest.fixture
def sample_provider_data():
    """Sample provider data for testing."""
    return {
        "npi": "9876543210",
        "first_name": "Jane",
        "last_name": "Smith",
        "credential": "MD",
        "business_name": "HBOT Wellness Center",
        "address_line_1": "456 Health Ave",
        "city": "Healthtown",
        "state": "NY",
        "postal_code": "54321",
        "phone": "555-987-6543",
        "specialization": "Hyperbaric Medicine",
        "is_hbot_provider": True,
        "last_updated": "2024-01-01T00:00:00Z",
    }


@pytest.fixture
def mock_external_api():
    """Mock external API responses."""
    class MockExternalAPI:
        def __init__(self):
            self.nppes_response = {
                "result_count": 1,
                "results": [
                    {
                        "number": "1234567890",
                        "basic": {
                            "first_name": "John",
                            "last_name": "Doe",
                            "credential": "MD",
                        },
                        "addresses": [
                            {
                                "address_1": "123 Main St",
                                "city": "Anytown",
                                "state": "CA",
                                "postal_code": "12345",
                                "telephone_number": "555-123-4567",
                            }
                        ],
                        "taxonomies": [
                            {
                                "code": "207R00000X",
                                "desc": "Internal Medicine",
                                "primary": True,
                            }
                        ],
                    }
                ],
            }
            
            self.places_response = {
                "results": [
                    {
                        "place_id": "test_place_id",
                        "name": "Test Medical Practice",
                        "formatted_address": "123 Main St, Anytown, CA 12345",
                        "rating": 4.5,
                        "user_ratings_total": 150,
                        "geometry": {
                            "location": {"lat": 37.7749, "lng": -122.4194}
                        },
                    }
                ],
                "status": "OK",
            }
            
            self.yelp_response = {
                "businesses": [
                    {
                        "id": "test_business_id",
                        "name": "Test Medical Practice",
                        "rating": 4.0,
                        "review_count": 25,
                        "location": {
                            "address1": "123 Main St",
                            "city": "Anytown",
                            "state": "CA",
                            "zip_code": "12345",
                        },
                        "coordinates": {"latitude": 37.7749, "longitude": -122.4194},
                    }
                ],
                "total": 1,
            }
    
    return MockExternalAPI()


@pytest.fixture
async def mock_session_manager(test_session):
    """Mock session manager for testing."""
    from app.db.session import AsyncSessionManager
    return AsyncSessionManager(test_session)


# Async test utilities
class AsyncTestCase:
    """Base class for async test cases."""
    
    async def setup_method(self):
        """Setup method for each test."""
        pass
    
    async def teardown_method(self):
        """Teardown method for each test."""
        pass


# Database test utilities
async def create_test_lead(session: AsyncSession, **kwargs):
    """Create a test lead in the database."""
    from app.models.lead import Lead
    
    lead_data = {
        "npi": "1234567890",
        "first_name": "Test",
        "last_name": "User",
        "business_name": "Test Practice",
        "city": "Test City",
        "state": "CA",
        **kwargs,
    }
    
    lead = Lead(**lead_data)
    session.add(lead)
    await session.commit()
    await session.refresh(lead)
    return lead


async def create_test_provider(session: AsyncSession, **kwargs):
    """Create a test provider in the database."""
    from app.models.lead import Provider
    
    provider_data = {
        "npi": "9876543210",
        "first_name": "Test",
        "last_name": "Provider",
        "business_name": "Test HBOT Center",
        "city": "Test City",
        "state": "NY",
        "is_hbot_provider": True,
        **kwargs,
    }
    
    provider = Provider(**provider_data)
    session.add(provider)
    await session.commit()
    await session.refresh(provider)
    return provider


async def create_test_clinic(session: AsyncSession, **kwargs):
    """Create a test clinic in the database."""
    clinic_data = {
        "npi": "1234567893",
        "name": "Test Medical Center",
        "entity_type": "Organization",
        "address_line1": "123 Test Street",
        "city": "Test City",
        "state": "CA",
        "zip_code": "90210",
        "phone": "5551234567",
        "primary_taxonomy": "207X00000X",
        "is_active": True,
        "data_source": "test",
        **kwargs,
    }
    
    clinic = Clinic(**clinic_data)
    session.add(clinic)
    await session.commit()
    await session.refresh(clinic)
    return clinic


async def create_test_etl_log(session: AsyncSession, **kwargs):
    """Create a test ETL task log in the database."""
    log_data = {
        "task_id": "test-task-123",
        "job_type": "test_job",
        "source": "test_source",
        "status": ETLJobStatus.COMPLETED,
        "records_processed": 100,
        "records_successful": 95,
        "records_failed": 5,
        "execution_time": 30.0,
        **kwargs,
    }
    
    log = ETLTaskLog(**log_data)
    session.add(log)
    await session.commit()
    await session.refresh(log)
    return log


# Test markers
def slow_test(func):
    """Mark test as slow (for integration tests)."""
    return pytest.mark.slow(func)


def external_api_test(func):
    """Mark test as requiring external APIs."""
    return pytest.mark.external_api(func)


def database_test(func):
    """Mark test as requiring database."""
    return pytest.mark.database(func)


# Test configuration
def pytest_configure(config):
    """Configure pytest with custom markers."""
    config.addinivalue_line("markers", "slow: marks tests as slow")
    config.addinivalue_line("markers", "external_api: marks tests as requiring external APIs")
    config.addinivalue_line("markers", "database: marks tests as requiring database")
    config.addinivalue_line("markers", "etl: marks tests as ETL-related")
    config.addinivalue_line("markers", "integration: marks tests as integration tests")


def pytest_collection_modifyitems(config, items):
    """Modify test collection to add markers."""
    for item in items:
        # Add database marker for tests that use test_session fixture
        if "test_session" in item.fixturenames:
            item.add_marker(pytest.mark.database)
        
        # Add external_api marker for tests in external/ directory
        if "external" in str(item.fspath):
            item.add_marker(pytest.mark.external_api)
        
        # Add ETL marker for ETL-related tests
        if "etl" in str(item.fspath) or "ETL" in item.name:
            item.add_marker(pytest.mark.etl)


# ETL test utilities
def create_mock_celery_task(task_id="test-task-123", status="SUCCESS", result=None):
    """Create a mock Celery task for testing."""
    task = MagicMock()
    task.id = task_id
    task.status = status
    task.ready.return_value = status in ["SUCCESS", "FAILURE", "REVOKED"]
    task.successful.return_value = status == "SUCCESS"
    task.result = result or {
        "records_processed": 100,
        "records_successful": 95,
        "records_failed": 5
    }
    if status == "FAILURE":
        task.info = "Task failed with error"
    return task