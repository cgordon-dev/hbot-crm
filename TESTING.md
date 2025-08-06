# ETL Testing Framework Documentation

## Overview

This document describes the comprehensive testing framework for the ClinicLead CRM ETL system. The testing framework provides unit tests, integration tests, and mocking capabilities for all ETL components.

## Test Structure

### Directory Organization
```
tests/
├── __init__.py                 # Test package initialization
├── conftest.py                # Shared fixtures and configuration
├── conftest_full.py           # Full-dependency configuration (FastAPI, SQLAlchemy)
├── test_etl_tasks.py          # Core ETL task testing
├── test_etl_api.py            # API endpoint testing
└── test_main.py               # Application-level testing
```

### Configuration Files
- `pytest.ini` - Pytest configuration with markers and settings
- `run_tests.py` - Comprehensive test runner with multiple execution modes

## Test Categories

### Unit Tests (`@pytest.mark.unit`)
Test individual components in isolation:
- Base ETL task functionality
- Data validation logic
- Transformation functions
- Lead scoring algorithms
- Deduplication logic

### Integration Tests (`@pytest.mark.integration`)
Test component interactions:
- ETL pipeline workflows
- Database operations
- API endpoint integration
- Task orchestration

### ETL Tests (`@pytest.mark.etl`)
Test ETL-specific functionality:
- Data ingestion from various sources
- Processing pipeline operations
- Monitoring and maintenance tasks
- Error handling and recovery

### Database Tests (`@pytest.mark.database`)
Test database-related functionality:
- Model operations
- Query performance
- Transaction handling
- Data integrity

### External API Tests (`@pytest.mark.external_api`)
Test external service integrations:
- NPPES API interactions
- CMS data fetching
- Google Maps geocoding
- Yelp business information

### Slow Tests (`@pytest.mark.slow`)
Performance and long-running tests:
- Large dataset processing
- Performance benchmarks
- Load testing

## Test Fixtures

### Core Fixtures

#### `mock_async_session`
Mock SQLAlchemy async database session with all required methods.

#### `sample_clinic_data`
Standard clinic data dictionary for testing transformations and validations.

#### `sample_nppes_record`
Mock NPPES CSV record with all required fields for ingestion testing.

#### `sample_cms_provider`
Mock CMS provider data for testing CMS integration.

#### `mock_celery_task`
Mock Celery task result with status and execution details.

#### `mock_etl_job_status`
Mock ETL job status enumeration for testing workflow states.

### Utility Functions

#### `create_mock_base_etl_task()`
Creates a mock base ETL task with all core functionality:
- Progress tracking
- Error recording
- Checksum calculation
- Session management

## Running Tests

### Basic Test Execution
```bash
# Run all tests
python -m pytest

# Run specific test file
python -m pytest tests/test_etl_tasks.py

# Run with verbose output
python -m pytest -v

# Run specific test class
python -m pytest tests/test_etl_tasks.py::TestBaseETLTask

# Run specific test method
python -m pytest tests/test_etl_tasks.py::TestBaseETLTask::test_task_initialization
```

### Using Test Markers
```bash
# Run only unit tests
python -m pytest -m unit

# Run only ETL tests
python -m pytest -m etl

# Skip slow tests
python -m pytest -m "not slow"

# Run database tests only
python -m pytest -m database

# Run integration tests
python -m pytest -m integration
```

### Using the Test Runner
```bash
# Run all tests with coverage
python run_tests.py --coverage

# Run with parallel execution
python run_tests.py --parallel 4

# Run only ETL tests
python run_tests.py -m etl

# Run linting checks
python run_tests.py --lint

# Run security checks
python run_tests.py --security

# Generate comprehensive report
python run_tests.py --report

# Run everything (tests, linting, security)
python run_tests.py --all
```

## Test Data and Mocking

### Mock Data Sources

#### NPPES Data
The test framework includes mock NPPES CSV data with:
- Valid NPI numbers with proper checksums
- Complete address information
- Healthcare taxonomy codes
- Organization and individual provider types

#### CMS Provider Data
Mock CMS provider data includes:
- PAC IDs and NPI cross-references
- Medicare participation status
- Service volume metrics
- Quality ratings

#### Geographic Data
Mock geocoding responses from:
- Google Maps API with coordinates and formatted addresses
- Yelp API with business ratings and reviews
- OpenStreetMap/Nominatim responses

### Mocking Strategy

The testing framework uses a layered mocking approach:

1. **Function-Level Mocks**: Individual functions are mocked within test methods
2. **Class-Level Mocks**: Entire classes are mocked using fixtures
3. **Service-Level Mocks**: External services are mocked globally
4. **Database Mocks**: SQLAlchemy sessions and models are mocked

### Test Database

For integration tests requiring actual database operations:
- SQLite in-memory database for fast execution
- Full schema creation and teardown
- Transaction isolation between tests
- Fixture-based test data management

## Test Coverage

### Current Coverage Areas

✅ **Base ETL Framework**
- Task initialization and lifecycle
- Progress tracking and status updates
- Error handling and recovery
- Checksum calculation and validation

✅ **Data Validation**
- NPI number validation with checksum verification
- Name and address validation logic
- Phone number format validation
- Data quality scoring algorithms

✅ **Deduplication Logic**
- Text normalization and similarity matching
- Composite scoring with weighted factors
- Duplicate detection thresholds
- Record merging strategies

✅ **Lead Scoring**
- Specialty-based scoring algorithms
- Geographic market scoring
- Practice size and Medicare participation
- Composite lead potential calculation

✅ **Ingestion Tasks**
- NPPES data processing and transformation
- CMS provider data integration
- Manual upload validation
- File format handling

✅ **Processing Pipeline**
- Address geocoding with multiple providers
- Data enrichment workflows
- Quality assurance checks
- Performance monitoring

✅ **API Integration**
- ETL job triggering endpoints
- Task status monitoring
- System health checks
- Queue management

### Coverage Goals
- **Unit Tests**: >90% code coverage
- **Integration Tests**: All critical workflows
- **API Tests**: All endpoints with error conditions
- **Performance Tests**: Key performance metrics

## Best Practices

### Test Organization
1. **One test class per component** - Keep tests focused and organized
2. **Descriptive test names** - Tests should read like specifications
3. **Arrange-Act-Assert pattern** - Clear test structure
4. **Independent tests** - Tests should not depend on each other

### Mock Usage
1. **Mock external dependencies** - Don't test third-party services
2. **Use realistic test data** - Test data should reflect real-world scenarios
3. **Mock at the right level** - Mock at integration boundaries
4. **Verify mock interactions** - Ensure mocks are called correctly

### Test Data Management
1. **Use fixtures for common data** - Avoid duplication
2. **Keep test data minimal** - Only include necessary fields
3. **Use factory functions** - Generate test data programmatically
4. **Clean up after tests** - Ensure tests don't leave artifacts

### Performance Considerations
1. **Use in-memory databases** - Faster than disk-based databases
2. **Parallel test execution** - Use pytest-xdist for speed
3. **Mock expensive operations** - Don't hit real APIs in tests
4. **Skip slow tests in CI** - Use markers to control execution

## Continuous Integration

### GitHub Actions Integration
```yaml
# .github/workflows/test.yml
name: Tests
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2
      - name: Set up Python
        uses: actions/setup-python@v2
        with:
          python-version: 3.11
      - name: Install dependencies
        run: |
          pip install -r requirements-test.txt
      - name: Run tests
        run: |
          python run_tests.py --coverage --junit-xml=reports/junit.xml
      - name: Upload coverage
        uses: codecov/codecov-action@v1
```

### Pre-commit Hooks
```yaml
# .pre-commit-config.yaml
repos:
  - repo: local
    hooks:
      - id: pytest
        name: Run tests
        entry: python run_tests.py -m "not slow"
        language: system
        pass_filenames: false
```

## Troubleshooting

### Common Issues

#### Import Errors
- Ensure `PYTHONPATH` includes the project root
- Check that all dependencies are installed
- Verify virtual environment activation

#### Test Database Issues
- Check SQLite permissions
- Ensure test database cleanup
- Verify schema creation

#### Mock Configuration
- Check mock method signatures
- Verify fixture dependencies
- Ensure proper mock teardown

#### Performance Issues
- Use parallel execution for large test suites
- Mock expensive operations
- Consider test data size

### Debugging Tests
```bash
# Run with debugging output
python -m pytest -s -vv tests/test_etl_tasks.py

# Drop into debugger on failure
python -m pytest --pdb tests/test_etl_tasks.py

# Show local variables on failure
python -m pytest --tb=long tests/test_etl_tasks.py

# Run only failed tests from last run
python -m pytest --lf tests/test_etl_tasks.py
```

## Future Enhancements

### Planned Additions
1. **Property-based testing** - Use Hypothesis for edge case generation
2. **Contract testing** - API contract verification
3. **Load testing** - Performance under high load
4. **Chaos testing** - Failure scenario testing
5. **Visual regression testing** - UI component testing

### Test Infrastructure
1. **Test data generators** - Automated realistic data creation
2. **Test environment management** - Docker-based test environments
3. **Test result analytics** - Trending and analysis
4. **Parallel test execution** - Distributed testing

This testing framework provides comprehensive coverage of the ETL system while maintaining fast execution times and reliable results.