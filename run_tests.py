#!/usr/bin/env python3
"""
Test Runner for ClinicLead CRM ETL System

Comprehensive test runner with different test categories and reporting options.
Supports running specific test suites, generating coverage reports, and parallel execution.
"""

import os
import sys
import argparse
import subprocess
from pathlib import Path


def run_command(cmd, capture_output=False, check=True):
    """Run shell command with proper error handling."""
    print(f"Running: {' '.join(cmd)}")
    
    try:
        if capture_output:
            result = subprocess.run(cmd, capture_output=True, text=True, check=check)
            return result.stdout.strip()
        else:
            subprocess.run(cmd, check=check)
    except subprocess.CalledProcessError as e:
        print(f"Command failed with exit code {e.returncode}")
        if capture_output and e.stderr:
            print(f"Error output: {e.stderr}")
        sys.exit(1)


def setup_test_environment():
    """Set up test environment variables."""
    os.environ.update({
        'ENVIRONMENT': 'testing',
        'DEBUG': 'true',
        'DATABASE_URL': 'sqlite+aiosqlite:///:memory:',
        'REDIS_URL': 'redis://localhost:6379/1',
        'CELERY_BROKER_URL': 'redis://localhost:6379/1',
        'CELERY_RESULT_BACKEND': 'redis://localhost:6379/1',
        'GOOGLE_MAPS_API_KEY': 'test-key',
        'YELP_API_KEY': 'test-key'
    })


def run_tests(args):
    """Run tests based on provided arguments."""
    setup_test_environment()
    
    # Base pytest command
    cmd = ['python', '-m', 'pytest']
    
    # Add test directory
    if args.test_dir:
        cmd.append(args.test_dir)
    else:
        cmd.append('tests/')
    
    # Add verbosity
    if args.verbose:
        cmd.extend(['-v', '-s'])
    
    # Add coverage
    if args.coverage:
        cmd.extend([
            '--cov=app',
            '--cov-report=html:htmlcov',
            '--cov-report=term-missing',
            '--cov-branch',
            '--cov-fail-under=80'
        ])
    
    # Add markers for specific test types
    if args.markers:
        for marker in args.markers:
            cmd.extend(['-m', marker])
    
    # Add parallel execution
    if args.parallel:
        try:
            import pytest_xdist
            cmd.extend(['-n', str(args.parallel)])
        except ImportError:
            print("Warning: pytest-xdist not installed, running tests sequentially")
    
    # Add other pytest options
    if args.junit_xml:
        cmd.extend(['--junit-xml', args.junit_xml])
    
    if args.capture == 'no':
        cmd.append('-s')
    
    if args.tb:
        cmd.extend(['--tb', args.tb])
    
    # Run the tests
    run_command(cmd)


def run_linting():
    """Run code linting and formatting checks."""
    print("\n=== Running linting checks ===")
    
    # Check if tools are available
    tools = [
        (['python', '-m', 'black', '--check', '--diff', 'app/', 'tests/'], 'black'),
        (['python', '-m', 'isort', '--check-only', '--diff', 'app/', 'tests/'], 'isort'),
        (['python', '-m', 'flake8', 'app/', 'tests/'], 'flake8'),
        (['python', '-m', 'mypy', 'app/'], 'mypy')
    ]
    
    for cmd, tool in tools:
        try:
            print(f"\nRunning {tool}...")
            run_command(cmd, check=False)
        except Exception as e:
            print(f"Warning: {tool} not available or failed: {e}")


def run_security_checks():
    """Run security checks."""
    print("\n=== Running security checks ===")
    
    security_tools = [
        (['python', '-m', 'bandit', '-r', 'app/', '-f', 'json'], 'bandit'),
        (['python', '-m', 'safety', 'check', '--json'], 'safety')
    ]
    
    for cmd, tool in security_tools:
        try:
            print(f"\nRunning {tool}...")
            run_command(cmd, check=False)
        except Exception as e:
            print(f"Warning: {tool} not available or failed: {e}")


def generate_test_report():
    """Generate comprehensive test report."""
    print("\n=== Generating test report ===")
    
    # Run tests with coverage and junit output
    cmd = [
        'python', '-m', 'pytest',
        'tests/',
        '--cov=app',
        '--cov-report=html:reports/coverage',
        '--cov-report=xml:reports/coverage.xml',
        '--junit-xml=reports/junit.xml',
        '--html=reports/test_report.html',
        '--self-contained-html'
    ]
    
    # Create reports directory
    Path('reports').mkdir(exist_ok=True)
    
    try:
        run_command(cmd)
        print("\nTest reports generated in reports/ directory:")
        print("- Coverage: reports/coverage/index.html")
        print("- Test Results: reports/test_report.html")
        print("- JUnit XML: reports/junit.xml")
    except Exception as e:
        print(f"Failed to generate complete report: {e}")


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description='Test runner for ClinicLead CRM ETL System',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python run_tests.py                                    # Run all tests
  python run_tests.py --coverage                         # Run with coverage
  python run_tests.py -m etl                            # Run only ETL tests
  python run_tests.py -m "not slow"                     # Skip slow tests
  python run_tests.py --parallel 4                      # Run with 4 workers
  python run_tests.py --lint                            # Run linting only
  python run_tests.py --security                        # Run security checks
  python run_tests.py --report                          # Generate full report
  python run_tests.py tests/test_etl_tasks.py           # Run specific file
        """
    )
    
    # Test execution options
    parser.add_argument('test_dir', nargs='?', help='Specific test directory or file')
    parser.add_argument('-v', '--verbose', action='store_true', help='Verbose output')
    parser.add_argument('-c', '--coverage', action='store_true', help='Generate coverage report')
    parser.add_argument('-m', '--markers', action='append', help='Run tests with specific markers')
    parser.add_argument('-p', '--parallel', type=int, help='Run tests in parallel (number of workers)')
    parser.add_argument('--capture', choices=['yes', 'no'], default='yes', help='Capture stdout/stderr')
    parser.add_argument('--tb', choices=['short', 'long', 'line', 'native'], help='Traceback style')
    parser.add_argument('--junit-xml', help='Generate JUnit XML report')
    
    # Additional checks
    parser.add_argument('--lint', action='store_true', help='Run linting checks only')
    parser.add_argument('--security', action='store_true', help='Run security checks only')
    parser.add_argument('--report', action='store_true', help='Generate comprehensive test report')
    parser.add_argument('--all', action='store_true', help='Run tests, linting, and security checks')
    
    args = parser.parse_args()
    
    try:
        if args.lint:
            run_linting()
        elif args.security:
            run_security_checks()
        elif args.report:
            generate_test_report()
        elif args.all:
            run_tests(args)
            run_linting()
            run_security_checks()
        else:
            run_tests(args)
    except KeyboardInterrupt:
        print("\nTest execution interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\nTest execution failed: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()