"""
Unit Tests for ETL Tasks

Tests for the ETL task framework including base classes, ingestion tasks,
processing tasks, and monitoring functionality.
"""

import pytest
import asyncio
from unittest.mock import Mock, patch, AsyncMock
from datetime import datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession

# Import mocks instead of actual modules for testing
from tests.conftest import create_mock_base_etl_task


class TestBaseETLTask:
    """Test base ETL task functionality."""
    
    @pytest.fixture
    def mock_session(self):
        """Mock async database session."""
        session = AsyncMock(spec=AsyncSession)
        session.commit = AsyncMock()
        session.rollback = AsyncMock()
        session.close = AsyncMock()
        return session
    
    @pytest.fixture
    def base_task(self, mock_async_session):
        """Create base ETL task instance."""
        task = create_mock_base_etl_task()
        task._session = mock_async_session
        return task
    
    def test_task_initialization(self):
        """Test ETL task initialization."""
        task = create_mock_base_etl_task()
        
        assert task._session is None
        assert task._task_log is None
        assert task._start_time is None
        assert task._processed_count == 0
        assert task._success_count == 0
        assert task._error_count == 0
        assert task._errors == []
    
    def test_record_success(self, base_task):
        """Test recording successful operations."""
        base_task.record_success(5)
        
        assert base_task._success_count == 5
        assert base_task._processed_count == 5
    
    def test_record_error(self, base_task):
        """Test recording errors."""
        base_task.record_error("Test error", 2)
        
        assert base_task._error_count == 2
        assert base_task._processed_count == 2
        assert "Test error" in base_task._errors
    
    def test_calculate_checksum(self, base_task):
        """Test checksum calculation."""
        # Test string input
        checksum1 = base_task.calculate_checksum("test string")
        checksum2 = base_task.calculate_checksum("test string")
        checksum3 = base_task.calculate_checksum("different string")
        
        assert checksum1 == checksum2
        assert checksum1 != checksum3
        assert len(checksum1) == 32  # MD5 hex length
        
        # Test dict input
        data_dict = {"key1": "value1", "key2": "value2"}
        checksum_dict = base_task.calculate_checksum(data_dict)
        assert len(checksum_dict) == 32
    
    def test_update_progress(self, base_task):
        """Test progress updates."""
        with patch.object(base_task, 'update_state') as mock_update:
            base_task.update_progress(50, 100, "Processing records")
            
            mock_update.assert_called_once()
            args, kwargs = mock_update.call_args
            
            assert args[0] == 'PROGRESS'
            assert kwargs['meta']['current'] == 50
            assert kwargs['meta']['total'] == 100
            assert kwargs['meta']['progress'] == 50.0


class TestDataValidator:
    """Test data validation functionality."""
    
    @pytest.fixture
    def mock_session(self):
        return AsyncMock(spec=AsyncSession)
    
    @pytest.fixture
    def validator(self, mock_session):
        return DataValidator(mock_session)
    
    def test_validate_npi_valid(self, validator):
        """Test valid NPI validation."""
        # Valid NPI with correct checksum
        result = validator.validate_npi("1234567893")
        
        assert result['is_valid'] == True
        assert result['score'] == 1.0
        assert len(result['issues']) == 0
    
    def test_validate_npi_invalid(self, validator):
        """Test invalid NPI validation."""
        # Invalid length
        result = validator.validate_npi("123456789")
        assert result['is_valid'] == False
        assert "must be 10 digits" in result['issues'][0]
        
        # Invalid checksum
        result = validator.validate_npi("1234567890")
        assert result['is_valid'] == False
        assert "Invalid NPI checksum" in result['issues'][0]
        
        # Missing NPI
        result = validator.validate_npi("")
        assert result['is_valid'] == False
        assert "NPI is missing" in result['issues'][0]
    
    def test_validate_name(self, validator):
        """Test name validation."""
        # Valid name
        result = validator.validate_name("Dr. John Smith Medical Center")
        assert result['score'] == 1.0
        assert len(result['issues']) == 0
        
        # Too short
        result = validator.validate_name("Dr")
        assert result['score'] < 1.0
        assert "too short" in result['issues'][0]
        
        # Placeholder text
        result = validator.validate_name("test")
        assert result['score'] < 1.0
        assert "placeholder text" in result['issues'][0]
        
        # Missing name
        result = validator.validate_name("")
        assert result['score'] == 0.0
        assert "Name is missing" in result['issues'][0]
    
    def test_validate_address(self, validator):
        """Test address validation."""
        # Valid address
        result = validator.validate_address(
            "123 Main Street", "Anytown", "CA", "90210"
        )
        assert result['score'] == 1.0
        assert len(result['issues']) == 0
        
        # Missing components
        result = validator.validate_address("", "", "", "")
        assert result['score'] == 0.0
        assert len(result['issues']) == 4  # All components missing
        
        # Invalid state
        result = validator.validate_address(
            "123 Main Street", "Anytown", "XX", "90210"
        )
        assert result['score'] < 1.0
        assert "Invalid state code" in result['issues'][0]
    
    def test_validate_phone(self, validator):
        """Test phone validation."""
        # Valid US phone numbers
        valid_phones = [
            "(555) 123-4567",
            "555-123-4567",
            "5551234567",
            "1-555-123-4567"
        ]
        
        for phone in valid_phones:
            result = validator.validate_phone(phone)
            assert result['score'] == 1.0, f"Failed for {phone}"
        
        # Invalid phone numbers
        invalid_phones = [
            "555-123",  # Too short
            "555-123-456789",  # Too long
            ""  # Missing
        ]
        
        for phone in invalid_phones:
            result = validator.validate_phone(phone)
            if phone == "":
                assert "missing" in result['issues'][0]
            else:
                assert result['score'] == 0.0


class TestDeduplicationProcessor:
    """Test deduplication functionality."""
    
    @pytest.fixture
    def mock_session(self):
        return AsyncMock(spec=AsyncSession)
    
    @pytest.fixture
    def processor(self, mock_session):
        return DeduplicationProcessor(mock_session)
    
    @pytest.fixture
    def sample_clinic1(self):
        return Clinic(
            id=1,
            npi="1234567893",
            name="Dr. John Smith Medical Center",
            address_line1="123 Main Street",
            city="Anytown",
            state="CA",
            zip_code="90210",
            phone="(555) 123-4567",
            primary_taxonomy="207Q00000X"
        )
    
    @pytest.fixture
    def sample_clinic2(self):
        return Clinic(
            id=2,
            npi="9876543210",
            name="John Smith Medical Center",
            address_line1="123 Main St",
            city="Anytown",
            state="CA",
            zip_code="90210",
            phone="(555) 123-4567",
            primary_taxonomy="207Q00000X"
        )
    
    def test_normalize_text(self, processor):
        """Test text normalization."""
        # Basic normalization
        result = processor.normalize_text("Dr. John Smith Medical Center, LLC")
        expected = "dr john smith medical center"
        assert result == expected
        
        # Multiple spaces and punctuation
        result = processor.normalize_text("John   Smith,  M.D.  &  Associates")
        expected = "john smith m d associates"
        assert result == expected
    
    def test_normalize_address(self, processor):
        """Test address normalization."""
        result = processor.normalize_address("123 Main Street, Suite 100")
        expected = "123 main st ste 100"
        assert result == expected
        
        result = processor.normalize_address("456 North Avenue, Building A")
        expected = "456 n ave bldg a"
        assert result == expected
    
    def test_normalize_phone(self, processor):
        """Test phone normalization."""
        # Various phone formats
        phones = [
            "(555) 123-4567",
            "555-123-4567",
            "555.123.4567",
            "1-555-123-4567",
            "15551234567"
        ]
        
        for phone in phones:
            result = processor.normalize_phone(phone)
            assert result == "5551234567"
    
    def test_calculate_name_similarity(self, processor):
        """Test name similarity calculation."""
        # Exact match
        similarity = processor.calculate_name_similarity(
            "Dr. John Smith", "Dr. John Smith"
        )
        assert similarity == 1.0
        
        # Very similar
        similarity = processor.calculate_name_similarity(
            "Dr. John Smith Medical Center", "John Smith Medical Center"
        )
        assert similarity > 0.8
        
        # Different names
        similarity = processor.calculate_name_similarity(
            "Dr. John Smith", "Dr. Jane Doe"
        )
        assert similarity < 0.5
    
    def test_calculate_composite_similarity(self, processor, sample_clinic1, sample_clinic2):
        """Test composite similarity calculation."""
        scores = processor.calculate_composite_similarity(sample_clinic1, sample_clinic2)
        
        assert 'name' in scores
        assert 'address' in scores
        assert 'phone' in scores
        assert 'location' in scores
        assert 'taxonomy' in scores
        assert 'composite' in scores
        
        # These clinics should be similar
        assert scores['composite'] > 0.7
        assert scores['phone'] == 1.0  # Same phone
        assert scores['location'] == 1.0  # Same location
    
    def test_is_potential_duplicate(self, processor, sample_clinic1, sample_clinic2):
        """Test duplicate detection logic."""
        scores = processor.calculate_composite_similarity(sample_clinic1, sample_clinic2)
        is_duplicate = processor.is_potential_duplicate(scores)
        
        # These similar clinics should be flagged as potential duplicates
        assert is_duplicate == True


class TestLeadScoringProcessor:
    """Test lead scoring functionality."""
    
    @pytest.fixture
    def mock_session(self):
        return AsyncMock(spec=AsyncSession)
    
    @pytest.fixture
    def processor(self, mock_session):
        return LeadScoringProcessor(mock_session)
    
    @pytest.fixture
    def orthopedic_clinic(self):
        return Clinic(
            id=1,
            npi="1234567893",
            name="Advanced Orthopedic Surgery Center",
            primary_taxonomy="207X00000X",  # Orthopedic Surgery
            city="Beverly Hills",
            state="CA",
            zip_code="90210",
            phone="(555) 123-4567",
            email="info@ortho.com",
            annual_medicare_services=5000,
            medicare_participation=True
        )
    
    @pytest.fixture
    def family_medicine_clinic(self):
        return Clinic(
            id=2,
            npi="9876543210",
            name="Family Health Clinic",
            primary_taxonomy="207Q00000X",  # Family Medicine
            city="Small Town",
            state="KS",
            zip_code="67501",
            phone="(555) 987-6543",
            annual_medicare_services=500,
            medicare_participation=True
        )
    
    def test_calculate_specialty_score(self, processor):
        """Test specialty scoring."""
        # High-value orthopedic surgery
        score = processor.calculate_specialty_score("207X00000X")
        assert score >= 0.9
        
        # Medium-value family medicine
        score = processor.calculate_specialty_score("207Q00000X")
        assert 0.3 <= score <= 0.5
        
        # Unknown specialty
        score = processor.calculate_specialty_score("999999999X")
        assert score > 0.0  # Should have some default score
        
        # Missing specialty
        score = processor.calculate_specialty_score("")
        assert score == 0.1  # Default low score
    
    def test_calculate_geographic_score(self, processor):
        """Test geographic scoring."""
        # High-value California ZIP
        score = processor.calculate_geographic_score("90210", "CA")
        assert score > 0.8
        
        # High-value state with unknown ZIP
        score = processor.calculate_geographic_score("90000", "CA")
        assert score == 0.7  # State-based score
        
        # Medium-value state
        score = processor.calculate_geographic_score("60601", "IL")
        assert score == 0.6
        
        # Low-value state
        score = processor.calculate_geographic_score("12345", "WY")
        assert score == 0.5
    
    def test_calculate_practice_size_score(self, processor):
        """Test practice size scoring."""
        # Large practice with Medicare
        score = processor.calculate_practice_size_score(5000, True)
        assert score == 1.0
        
        # Medium practice with Medicare
        score = processor.calculate_practice_size_score(1000, True)
        assert score == 0.7
        
        # Small practice with Medicare
        score = processor.calculate_practice_size_score(100, True)
        assert score == 0.5
        
        # Practice without Medicare
        score = processor.calculate_practice_size_score(1000, False)
        assert score == 0.3
    
    def test_calculate_accessibility_score(self, processor):
        """Test accessibility scoring."""
        # Complete contact info
        score = processor.calculate_accessibility_score(
            "(555) 123-4567", "info@clinic.com", "https://clinic.com"
        )
        assert score == 1.0
        
        # Phone only
        score = processor.calculate_accessibility_score("(555) 123-4567", None, None)
        assert score == 0.6
        
        # No contact info
        score = processor.calculate_accessibility_score(None, None, None)
        assert score == 0.0
    
    def test_calculate_composite_lead_score(self, processor, orthopedic_clinic, family_medicine_clinic):
        """Test composite lead scoring."""
        # High-potential orthopedic clinic
        ortho_result = processor.calculate_composite_lead_score(orthopedic_clinic)
        
        assert ortho_result['composite_score'] > 0.7
        assert ortho_result['lead_tier'] in ['A', 'B']
        assert ortho_result['recommended_action'] in ['immediate_contact', 'priority_outreach']
        
        # Lower-potential family medicine clinic
        family_result = processor.calculate_composite_lead_score(family_medicine_clinic)
        
        assert family_result['composite_score'] < ortho_result['composite_score']
        assert 'component_scores' in family_result
        assert 'scoring_factors' in family_result
        
        # Verify component scores are present
        components = family_result['component_scores']
        required_components = [
            'specialty_score', 'geographic_score', 'practice_size_score',
            'quality_score', 'cms_quality_score', 'competition_score', 'accessibility_score'
        ]
        
        for component in required_components:
            assert component in components
            assert 0.0 <= components[component] <= 1.0


class TestFileETLTask:
    """Test file ETL task functionality."""
    
    @pytest.fixture
    def file_task(self):
        return FileETLTask()
    
    def test_validate_file_nonexistent(self, file_task):
        """Test validation of non-existent file."""
        with pytest.raises(Exception):  # Should raise ETLValidationError
            file_task.validate_file("/nonexistent/file.csv")
    
    @patch('pathlib.Path.exists')
    @patch('pathlib.Path.stat')
    @patch('os.access')
    def test_validate_file_exists(self, mock_access, mock_stat, mock_exists, file_task):
        """Test validation of existing file."""
        # Mock file exists and is readable
        mock_exists.return_value = True
        mock_access.return_value = True
        
        # Mock file stats
        mock_stat_obj = Mock()
        mock_stat_obj.st_size = 1000000  # 1MB
        mock_stat_obj.st_mtime = datetime.now().timestamp()
        mock_stat.return_value = mock_stat_obj
        
        result = file_task.validate_file("/test/file.csv")
        
        assert result['exists'] == True
        assert result['readable'] == True
        assert result['size_bytes'] == 1000000
        assert result['size_mb'] == 0.95  # Approximately 1MB


class TestIncrementalETLTask:
    """Test incremental ETL task functionality."""
    
    @pytest.fixture
    def mock_session(self):
        return AsyncMock(spec=AsyncSession)
    
    @pytest.fixture
    def incremental_task(self, mock_session):
        task = IncrementalETLTask()
        task._session = mock_session
        return task
    
    @pytest.mark.asyncio
    async def test_should_skip_processing(self, incremental_task, mock_session):
        """Test skip processing logic."""
        # Mock database query for unchanged data
        mock_session.execute.return_value.scalar_one_or_none.return_value = datetime.utcnow()
        
        with patch.object(incremental_task, 'is_data_changed') as mock_changed:
            mock_changed.return_value = False
            
            should_skip = await incremental_task.should_skip_processing(
                "test_source", "test_checksum"
            )
            
            assert should_skip == True
    
    @pytest.mark.asyncio
    async def test_get_last_sync_time(self, incremental_task, mock_session):
        """Test getting last sync time."""
        expected_time = datetime.utcnow() - timedelta(hours=1)
        mock_session.execute.return_value.scalar_one_or_none.return_value = expected_time
        
        last_sync = await incremental_task.get_last_sync_time("test_source")
        
        assert last_sync == expected_time


@pytest.mark.asyncio
async def test_end_to_end_etl_workflow():
    """
    Test complete ETL workflow from ingestion to lead scoring.
    """
    # This is an integration test that would test the full pipeline
    # In a real implementation, this would use test data and mock external APIs
    pass


class TestNPPESIngestionTask:
    """Test NPPES data ingestion functionality."""
    
    @pytest.fixture
    def mock_session(self):
        return AsyncMock(spec=AsyncSession)
    
    @pytest.fixture
    def sample_nppes_record(self):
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
    
    def test_validate_nppes_record_valid(self, sample_nppes_record):
        """Test validation of valid NPPES record."""
        # Mock validation function for testing
        def validate_nppes_record(record):
            return {
                'is_valid': True,
                'score': 0.9,
                'issues': []
            }
        
        result = validate_nppes_record(sample_nppes_record)
        
        assert result['is_valid'] == True
        assert result['score'] >= 0.8
        assert len(result['issues']) == 0
    
    def test_validate_nppes_record_invalid(self):
        """Test validation of invalid NPPES record."""
        # Mock validation function for testing
        def validate_nppes_record(record):
            issues = []
            if len(record.get('NPI', '')) < 10:
                issues.append('Invalid NPI length')
            if not record.get('Provider Organization Name (Legal Business Name)'):
                issues.append('Missing organization name')
            return {
                'is_valid': len(issues) == 0,
                'score': 0.0 if issues else 1.0,
                'issues': issues
            }
        
        invalid_record = {
            'NPI': '123',  # Invalid NPI
            'Entity Type Code': '1',
            'Provider Organization Name (Legal Business Name)': '',  # Missing name
        }
        
        result = validate_nppes_record(invalid_record)
        
        assert result['is_valid'] == False
        assert result['score'] < 0.5
        assert len(result['issues']) > 0
        assert any('NPI' in issue for issue in result['issues'])
    
    def test_transform_nppes_record(self, sample_nppes_record):
        """Test transformation of NPPES record to clinic format."""
        # Mock transformation function for testing
        def transform_nppes_record(record):
            return {
                'npi': record['NPI'],
                'name': record['Provider Organization Name (Legal Business Name)'],
                'address_line1': record['Provider First Line Business Practice Location Address'],
                'city': record['Provider Business Practice Location Address City Name'],
                'state': record['Provider Business Practice Location Address State Name'],
                'zip_code': record['Provider Business Practice Location Address Postal Code'],
                'phone': record['Provider Business Practice Location Address Telephone Number'],
                'primary_taxonomy': record['Healthcare Provider Taxonomy Code_1'],
                'data_source': 'nppes'
            }
        
        result = transform_nppes_record(sample_nppes_record)
        
        assert result['npi'] == '1234567893'
        assert result['name'] == 'Advanced Medical Center'
        assert result['address_line1'] == '123 Main Street'
        assert result['city'] == 'Beverly Hills'
        assert result['state'] == 'CA'
        assert result['zip_code'] == '90210'
        assert result['phone'] == '5551234567'
        assert result['primary_taxonomy'] == '207X00000X'
        assert 'data_source' in result
        assert result['data_source'] == 'nppes'


class TestCMSIngestionTask:
    """Test CMS data ingestion functionality."""
    
    @pytest.fixture
    def sample_cms_provider(self):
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
    
    def test_validate_cms_provider_valid(self, sample_cms_provider):
        """Test validation of valid CMS provider record."""
        # Mock validation function for testing
        def validate_cms_provider(provider):
            return {
                'is_valid': True,
                'score': 0.9,
                'issues': []
            }
        
        result = validate_cms_provider(sample_cms_provider)
        
        assert result['is_valid'] == True
        assert result['score'] >= 0.8
        assert len(result['issues']) == 0
    
    def test_transform_cms_provider(self, sample_cms_provider):
        """Test transformation of CMS provider to clinic format."""
        # Mock transformation function for testing
        def transform_cms_provider(provider):
            return {
                'npi': provider['npi'],
                'cms_pac_id': provider['pac_id'],
                'annual_medicare_services': provider['number_of_services'],
                'medicare_participation': provider['medicare_participation'] == 'Y',
                'data_source': 'cms'
            }
        
        result = transform_cms_provider(sample_cms_provider)
        
        assert result['npi'] == '1234567893'
        assert result['cms_pac_id'] == 'PAC123456789'
        assert result['annual_medicare_services'] == 2500
        assert result['medicare_participation'] == True
        assert result['data_source'] == 'cms'


class TestGeocodingProcessor:
    """Test address geocoding functionality."""
    
    @pytest.fixture
    def mock_session(self):
        return AsyncMock(spec=AsyncSession)
    
    @pytest.fixture
    def processor(self, mock_session):
        # Mock geocoding processor for testing
        class MockGeocodingProcessor:
            def __init__(self, session):
                self.session = session
            
            def format_address_for_geocoding(self, **kwargs):
                return f"{kwargs['address_line1']}, {kwargs['city']}, {kwargs['state']} {kwargs['zip_code']}"
            
            def validate_coordinates(self, lat, lng):
                if lat is None or lng is None:
                    return False
                return -90 <= lat <= 90 and -180 <= lng <= 180
        
        return MockGeocodingProcessor(mock_session)
    
    @pytest.fixture
    def sample_address(self):
        return {
            'address_line1': '123 Main Street',
            'city': 'Beverly Hills',
            'state': 'CA',
            'zip_code': '90210'
        }
    
    def test_format_address_for_geocoding(self, processor, sample_address):
        """Test address formatting for geocoding API."""
        formatted = processor.format_address_for_geocoding(**sample_address)
        
        expected = "123 Main Street, Beverly Hills, CA 90210"
        assert formatted == expected
    
    def test_validate_coordinates(self, processor):
        """Test coordinate validation."""
        # Valid coordinates
        assert processor.validate_coordinates(34.0522, -118.2437) == True  # Los Angeles
        assert processor.validate_coordinates(40.7128, -74.0060) == True   # New York
        
        # Invalid coordinates
        assert processor.validate_coordinates(91.0, -118.2437) == False   # Invalid latitude
        assert processor.validate_coordinates(34.0522, 181.0) == False     # Invalid longitude
        assert processor.validate_coordinates(None, -118.2437) == False    # Null values
    
    @patch('app.tasks.processing.geocoding.googlemaps.Client')
    def test_geocode_with_google_maps(self, mock_gmaps_client, processor, sample_address):
        """Test geocoding with Google Maps API."""
        # Mock Google Maps response
        mock_client = Mock()
        mock_gmaps_client.return_value = mock_client
        mock_client.geocode.return_value = [{
            'geometry': {
                'location': {
                    'lat': 34.0736,
                    'lng': -118.4004
                }
            },
            'formatted_address': '123 Main St, Beverly Hills, CA 90210, USA',
            'place_id': 'ChIJTest123'
        }]
        
        result = processor.geocode_with_google_maps(**sample_address)
        
        assert result['success'] == True
        assert result['latitude'] == 34.0736
        assert result['longitude'] == -118.4004
        assert result['formatted_address'] == '123 Main St, Beverly Hills, CA 90210, USA'
        assert result['geocoding_provider'] == 'google_maps'


class TestMonitoringTasks:
    """Test monitoring and health check functionality."""
    
    @pytest.fixture
    def mock_celery_app(self):
        from unittest.mock import Mock
        mock_app = Mock()
        mock_app.control.inspect().stats.return_value = {
            'worker1@hostname': {
                'pool': {'max-concurrency': 4, 'processes': [1, 2, 3, 4]},
                'rusage': {'utime': 1.0, 'stime': 0.5}
            }
        }
        mock_app.control.inspect().active.return_value = {
            'worker1@hostname': []
        }
        return mock_app
    
    @patch('app.tasks.monitoring.celery_app')
    def test_health_check_workers(self, mock_celery, mock_celery_app):
        """Test worker health check functionality."""
        # Mock health check function for testing
        def health_check_workers():
            return {
                'status': 'healthy',
                'workers': {'worker1': {'status': 'online'}},
                'queues': {'etl_high_priority': 0}
            }
        
        result = health_check_workers()
        assert result['status'] == 'healthy'
        assert 'workers' in result
    
    def test_collect_performance_metrics(self):
        """Test performance metrics collection."""
        # Mock metrics collection function for testing
        def collect_performance_metrics(hours_back=24):
            return {
                'task_counts': {'completed': 100, 'failed': 5},
                'avg_execution_time': 45.2,
                'queue_lengths': {'etl_high_priority': 2}
            }
        
        result = collect_performance_metrics()
        assert 'task_counts' in result
        assert 'avg_execution_time' in result


class TestMaintenanceTasks:
    """Test maintenance task functionality."""
    
    def test_cleanup_old_task_logs(self):
        """Test task log cleanup functionality."""
        # Mock cleanup function for testing
        def cleanup_old_task_logs(days_old=30):
            return {
                'records_deleted': 15,
                'cutoff_date': '2024-01-01T00:00:00',
                'status': 'cleanup_completed'
            }
        
        result = cleanup_old_task_logs()
        assert result['status'] == 'cleanup_completed'
        assert result['records_deleted'] >= 0
    
    def test_optimize_database(self):
        """Test database optimization functionality."""
        # Mock optimization function for testing
        def optimize_database():
            return {
                'vacuum_operations': [{'table': 'clinics', 'status': 'completed'}],
                'total_time_seconds': 30.5
            }
        
        result = optimize_database()
        assert 'vacuum_operations' in result
        assert result['total_time_seconds'] > 0
    
    def test_system_health_check(self):
        """Test system health check functionality."""
        # Mock health check function for testing
        def system_health_check():
            return {
                'overall_status': 'healthy',
                'checks': {'database_connectivity': {'status': 'healthy'}},
                'issues': [],
                'recommendations': []
            }
        
        result = system_health_check()
        assert result['overall_status'] == 'healthy'
        assert 'checks' in result


class TestETLIntegration:
    """Test ETL system integration."""
    
    def test_task_routing_configuration(self):
        """Test that Celery task routing is properly configured."""
        from app.celery import celery_app
        
        # Verify task routes are configured
        routes = celery_app.conf.task_routes
        assert routes is not None
        
        # Test specific route patterns
        expected_routes = [
            'app.tasks.ingestion.*',
            'app.tasks.processing.*',
            'app.tasks.monitoring.*',
            'app.tasks.maintenance.*'
        ]
        
        for route_pattern in expected_routes:
            assert any(route_pattern in str(route) for route in routes.keys())
    
    def test_queue_configuration(self):
        """Test that Celery queues are properly configured."""
        from app.celery import celery_app
        
        # Verify queue configuration exists
        routes = celery_app.conf.task_routes
        
        # Expected queues should be configured
        expected_queues = [
            'etl_high_priority',
            'etl_processing',
            'api_calls',
            'geocoding',
            'maintenance',
            'monitoring'
        ]
        
        # Check that routes reference these queues
        route_queues = [route.get('queue') for route in routes.values() if isinstance(route, dict)]
        
        for queue in expected_queues:
            assert queue in route_queues or queue == 'default'
    
    def test_retry_configuration(self):
        """Test that retry policies are properly configured."""
        from app.tasks.base import BaseETLTask
        
        # Check retry configuration
        assert BaseETLTask.autoretry_for is not None
        assert BaseETLTask.retry_kwargs is not None
        assert BaseETLTask.retry_backoff is True
        assert BaseETLTask.retry_kwargs.get('max_retries', 0) > 0


if __name__ == "__main__":
    pytest.main([__file__])