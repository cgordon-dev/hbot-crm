#!/usr/bin/env python3
"""Performance Benchmarking Script for ClinicLead CRM

This script runs performance benchmarks to validate the optimization targets.
"""

import asyncio
import argparse
import json
import sys
from pathlib import Path

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from app.testing.performance_tests import (
    LoadTestRunner, StressTestRunner, PerformanceBenchmark
)
from app.core.logging import get_logger

logger = get_logger(__name__)


async def run_api_benchmarks(base_url: str, output_file: str = None) -> dict:
    """Run comprehensive API performance benchmarks."""
    
    logger.info(f"Starting performance benchmarks against {base_url}")
    
    runner = LoadTestRunner(base_url)
    benchmark = PerformanceBenchmark()
    results = {
        "base_url": base_url,
        "tests": {},
        "summary": {
            "passed": True,
            "failures": []
        }
    }
    
    try:
        # Define test scenarios
        test_scenarios = [
            {
                "name": "baseline",
                "endpoints": [
                    {
                        "path": "/api/v1/health",
                        "method": "GET"
                    }
                ],
                "concurrent_users": 10,
                "duration_seconds": 60,
                "expected_p95_ms": 50
            },
            {
                "name": "clinic_search",
                "endpoints": [
                    {
                        "path": "/api/v1/clinics/search",
                        "method": "GET",
                        "params": {"state": "FL", "min_hbot_score": 70}
                    }
                ],
                "concurrent_users": 20,
                "duration_seconds": 120,
                "expected_p95_ms": 200
            },
            {
                "name": "lead_management",
                "endpoints": [
                    {
                        "path": "/api/v1/leads",
                        "method": "GET",
                        "params": {"status": "new", "per_page": 20}
                    }
                ],
                "concurrent_users": 15,
                "duration_seconds": 120,
                "expected_p95_ms": 150
            },
            {
                "name": "mixed_workload",
                "endpoints": [
                    {
                        "path": "/api/v1/clinics/search",
                        "method": "GET",
                        "params": {"state": "FL"}
                    },
                    {
                        "path": "/api/v1/leads",
                        "method": "GET"
                    },
                    {
                        "path": "/api/v1/health",
                        "method": "GET"
                    }
                ],
                "concurrent_users": 50,
                "duration_seconds": 180,
                "expected_p95_ms": 200
            }
        ]
        
        # Run each test scenario
        for scenario in test_scenarios:
            logger.info(f"Running test: {scenario['name']}")
            
            result = await runner.run_load_test(
                scenario["name"],
                scenario["endpoints"],
                concurrent_users=scenario["concurrent_users"],
                duration_seconds=scenario["duration_seconds"],
                ramp_up_seconds=10
            )
            
            summary = result.get_summary()
            results["tests"][scenario["name"]] = summary
            
            # Check against expected performance
            p95_ms = summary["response_times"]["p95"] * 1000  # Convert to ms
            
            if p95_ms > scenario["expected_p95_ms"]:
                results["summary"]["passed"] = False
                results["summary"]["failures"].append({
                    "test": scenario["name"],
                    "metric": "p95_response_time",
                    "expected_ms": scenario["expected_p95_ms"],
                    "actual_ms": round(p95_ms, 2),
                    "exceeded_by_ms": round(p95_ms - scenario["expected_p95_ms"], 2)
                })
            
            # Add to benchmark for comparison
            benchmark.add_benchmark(scenario["name"], "api", result)
        
        # Generate benchmark report
        results["benchmark_report"] = benchmark.generate_report()
        
        # Print summary
        print("\n" + "="*60)
        print("PERFORMANCE BENCHMARK RESULTS")
        print("="*60)
        
        for test_name, test_result in results["tests"].items():
            print(f"\n{test_name.upper()}:")
            print(f"  Total Requests: {test_result['total_requests']}")
            print(f"  Success Rate: {test_result['success_rate']:.2f}%")
            print(f"  Requests/Second: {test_result['requests_per_second']:.2f}")
            print(f"  Response Times:")
            print(f"    P50: {test_result['response_times']['p50']*1000:.2f}ms")
            print(f"    P95: {test_result['response_times']['p95']*1000:.2f}ms")
            print(f"    P99: {test_result['response_times']['p99']*1000:.2f}ms")
            print(f"  Errors: {test_result['errors']}")
        
        print("\n" + "="*60)
        if results["summary"]["passed"]:
            print("✅ ALL PERFORMANCE TARGETS MET")
        else:
            print("❌ PERFORMANCE TARGETS NOT MET")
            print("\nFailures:")
            for failure in results["summary"]["failures"]:
                print(f"  - {failure['test']}: {failure['metric']} = {failure['actual_ms']}ms "
                      f"(expected <{failure['expected_ms']}ms, exceeded by {failure['exceeded_by_ms']}ms)")
        print("="*60 + "\n")
        
        # Save results if output file specified
        if output_file:
            with open(output_file, 'w') as f:
                json.dump(results, f, indent=2, default=str)
            logger.info(f"Results saved to {output_file}")
        
        return results
        
    finally:
        await runner.close()


async def run_stress_test(base_url: str, output_file: str = None) -> dict:
    """Run stress test to find breaking point."""
    
    logger.info(f"Starting stress test against {base_url}")
    
    runner = StressTestRunner(base_url)
    
    # Find breaking point for main endpoint
    breaking_point = await runner.find_breaking_point(
        endpoint={
            "path": "/api/v1/clinics/search",
            "method": "GET",
            "params": {"state": "FL", "min_hbot_score": 70}
        },
        initial_users=10,
        user_increment=10,
        max_users=200,
        test_duration=60,
        error_threshold=5.0,  # 5% error rate
        response_time_threshold=1.0  # 1 second
    )
    
    # Print results
    print("\n" + "="*60)
    print("STRESS TEST RESULTS")
    print("="*60)
    
    if breaking_point["breaking_point"]:
        print(f"\n❌ Breaking point found at {breaking_point['breaking_point']['users']} users")
        print(f"   Reasons: {', '.join(breaking_point['breaking_point']['reason'])}")
    else:
        print(f"\n✅ No breaking point found up to {breaking_point['max_sustainable_users']} users")
    
    print(f"\nMaximum sustainable users: {breaking_point['max_sustainable_users']}")
    
    # Save results if output file specified
    if output_file:
        with open(output_file, 'w') as f:
            json.dump(breaking_point, f, indent=2, default=str)
        logger.info(f"Results saved to {output_file}")
    
    return breaking_point


async def run_cache_benchmark(base_url: str) -> dict:
    """Run cache performance benchmark."""
    
    logger.info("Running cache performance benchmark")
    
    runner = LoadTestRunner(base_url)
    
    try:
        # First pass - cold cache
        logger.info("Running cold cache test")
        cold_result = await runner.run_load_test(
            "cold_cache",
            [
                {
                    "path": "/api/v1/clinics/search",
                    "method": "GET",
                    "params": {"state": "FL", "min_hbot_score": 70}
                }
            ],
            concurrent_users=20,
            duration_seconds=60
        )
        
        # Second pass - warm cache (same queries)
        logger.info("Running warm cache test")
        warm_result = await runner.run_load_test(
            "warm_cache",
            [
                {
                    "path": "/api/v1/clinics/search",
                    "method": "GET",
                    "params": {"state": "FL", "min_hbot_score": 70}
                }
            ],
            concurrent_users=20,
            duration_seconds=60
        )
        
        # Calculate improvement
        cold_p95 = cold_result.get_summary()["response_times"]["p95"]
        warm_p95 = warm_result.get_summary()["response_times"]["p95"]
        improvement = ((cold_p95 - warm_p95) / cold_p95) * 100
        
        results = {
            "cold_cache": cold_result.get_summary(),
            "warm_cache": warm_result.get_summary(),
            "improvement_percent": improvement
        }
        
        # Print results
        print("\n" + "="*60)
        print("CACHE PERFORMANCE BENCHMARK")
        print("="*60)
        print(f"\nCold Cache P95: {cold_p95*1000:.2f}ms")
        print(f"Warm Cache P95: {warm_p95*1000:.2f}ms")
        print(f"Improvement: {improvement:.1f}%")
        
        if improvement > 50:
            print("\n✅ Cache is highly effective (>50% improvement)")
        elif improvement > 20:
            print("\n✅ Cache is effective (>20% improvement)")
        else:
            print("\n⚠️  Cache improvement is low (<20%)")
        
        print("="*60 + "\n")
        
        return results
        
    finally:
        await runner.close()


async def main():
    """Main entry point."""
    
    parser = argparse.ArgumentParser(
        description="Performance benchmarking for ClinicLead CRM"
    )
    parser.add_argument(
        "base_url",
        help="Base URL of the API (e.g., http://localhost:8000)"
    )
    parser.add_argument(
        "--test",
        choices=["api", "stress", "cache", "all"],
        default="api",
        help="Type of test to run"
    )
    parser.add_argument(
        "--output",
        help="Output file for results (JSON)"
    )
    
    args = parser.parse_args()
    
    try:
        if args.test == "api" or args.test == "all":
            await run_api_benchmarks(args.base_url, args.output)
        
        if args.test == "stress" or args.test == "all":
            await run_stress_test(
                args.base_url,
                args.output.replace(".json", "_stress.json") if args.output else None
            )
        
        if args.test == "cache" or args.test == "all":
            await run_cache_benchmark(args.base_url)
        
    except Exception as e:
        logger.error(f"Benchmark failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())