#!/bin/bash
# Comprehensive test runner script for ClinicLead CRM
# Supports different test types and configurations

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Default values
TEST_TYPE="all"
COVERAGE=false
VERBOSE=false
PARALLEL=false
WATCH=false
DOCKER=false

# Function to print colored output
print_status() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

print_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

print_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

print_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Function to show usage
show_usage() {
    cat << EOF
Usage: $0 [OPTIONS]

Options:
    -t, --type TYPE         Test type: unit, integration, e2e, all (default: all)
    -c, --coverage          Generate coverage report
    -v, --verbose           Verbose output
    -p, --parallel          Run tests in parallel
    -w, --watch             Watch mode for continuous testing
    -d, --docker            Run tests in Docker container
    -h, --help              Show this help message

Examples:
    $0                      # Run all tests
    $0 -t unit -c          # Run unit tests with coverage
    $0 -t integration -v   # Run integration tests with verbose output
    $0 -p -c               # Run all tests in parallel with coverage
    $0 -w                  # Run tests in watch mode
EOF
}

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -t|--type)
            TEST_TYPE="$2"
            shift 2
            ;;
        -c|--coverage)
            COVERAGE=true
            shift
            ;;
        -v|--verbose)
            VERBOSE=true
            shift
            ;;
        -p|--parallel)
            PARALLEL=true
            shift
            ;;
        -w|--watch)
            WATCH=true
            shift
            ;;
        -d|--docker)
            DOCKER=true
            shift
            ;;
        -h|--help)
            show_usage
            exit 0
            ;;
        *)
            print_error "Unknown option: $1"
            show_usage
            exit 1
            ;;
    esac
done

# Validate test type
if [[ ! "$TEST_TYPE" =~ ^(unit|integration|e2e|all)$ ]]; then
    print_error "Invalid test type: $TEST_TYPE"
    print_error "Valid types: unit, integration, e2e, all"
    exit 1
fi

# Build pytest command
PYTEST_CMD="python -m pytest"

# Add test directories based on type
case $TEST_TYPE in
    "unit")
        PYTEST_CMD="$PYTEST_CMD tests/unit/"
        ;;
    "integration")
        PYTEST_CMD="$PYTEST_CMD tests/integration/"
        ;;
    "e2e")
        PYTEST_CMD="$PYTEST_CMD tests/e2e/"
        ;;
    "all")
        PYTEST_CMD="$PYTEST_CMD tests/"
        ;;
esac

# Add pytest options
if [[ $VERBOSE == true ]]; then
    PYTEST_CMD="$PYTEST_CMD -v"
fi

if [[ $PARALLEL == true ]]; then
    PYTEST_CMD="$PYTEST_CMD -n auto"
fi

if [[ $COVERAGE == true ]]; then
    PYTEST_CMD="$PYTEST_CMD --cov=app --cov-report=html --cov-report=term --cov-report=xml"
fi

if [[ $WATCH == true ]]; then
    PYTEST_CMD="$PYTEST_CMD --looponfail"
fi

# Function to run tests
run_tests() {
    print_status "Running $TEST_TYPE tests..."
    print_status "Command: $PYTEST_CMD"
    
    if [[ $DOCKER == true ]]; then
        print_status "Running tests in Docker container..."
        docker compose exec api $PYTEST_CMD
    else
        if command -v poetry &> /dev/null; then
            print_status "Running tests with Poetry..."
            poetry run $PYTEST_CMD
        else
            print_status "Running tests with system Python..."
            $PYTEST_CMD
        fi
    fi
}

# Function to setup test environment
setup_test_env() {
    print_status "Setting up test environment..."
    
    # Create test directories if they don't exist
    mkdir -p tests/{unit,integration,e2e}
    mkdir -p htmlcov
    
    # Set test environment variables
    export ENVIRONMENT=testing
    export DATABASE_URL=sqlite+aiosqlite:///:memory:
    export ENABLE_CACHING=false
    export ENABLE_TRACING=false
    
    print_success "Test environment setup complete"
}

# Function to cleanup after tests
cleanup() {
    print_status "Cleaning up test artifacts..."
    
    # Remove test databases
    rm -f test_*.db
    
    # Clean up cache directories
    find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
    find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
    
    print_success "Cleanup complete"
}

# Function to generate test report
generate_report() {
    if [[ $COVERAGE == true ]]; then
        print_status "Generating test coverage report..."
        
        if [[ -f htmlcov/index.html ]]; then
            print_success "Coverage report generated: htmlcov/index.html"
            
            # Try to open coverage report in browser (on macOS/Linux)
            if command -v open &> /dev/null; then
                open htmlcov/index.html
            elif command -v xdg-open &> /dev/null; then
                xdg-open htmlcov/index.html
            fi
        fi
        
        if [[ -f coverage.xml ]]; then
            print_success "Coverage XML report generated: coverage.xml"
        fi
    fi
}

# Function to run pre-test checks
pre_test_checks() {
    print_status "Running pre-test checks..."
    
    # Check if required dependencies are installed
    if [[ $DOCKER == false ]]; then
        if ! command -v python &> /dev/null; then
            print_error "Python is not installed or not in PATH"
            exit 1
        fi
        
        if [[ $PARALLEL == true ]] && ! python -c "import pytest_xdist" &> /dev/null; then
            print_warning "pytest-xdist not installed, parallel testing disabled"
            PARALLEL=false
        fi
        
        if [[ $COVERAGE == true ]] && ! python -c "import pytest_cov" &> /dev/null; then
            print_warning "pytest-cov not installed, coverage disabled"
            COVERAGE=false
        fi
    fi
    
    print_success "Pre-test checks passed"
}

# Main execution
main() {
    print_status "Starting ClinicLead CRM test suite"
    print_status "Test type: $TEST_TYPE"
    print_status "Coverage: $COVERAGE"
    print_status "Verbose: $VERBOSE"
    print_status "Parallel: $PARALLEL"
    print_status "Watch: $WATCH"
    print_status "Docker: $DOCKER"
    
    # Setup trap for cleanup
    trap cleanup EXIT
    
    # Run pre-test checks
    pre_test_checks
    
    # Setup test environment
    setup_test_env
    
    # Run tests
    if run_tests; then
        print_success "All tests passed!"
        generate_report
        exit 0
    else
        print_error "Some tests failed!"
        generate_report
        exit 1
    fi
}

# Run main function
main