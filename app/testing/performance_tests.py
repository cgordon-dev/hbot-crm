"""Performance Testing Framework for ClinicLead CRM

This module provides load testing utilities, performance regression testing,
benchmark comparison, stress testing, and continuous performance monitoring.
"""

import asyncio
import json
import time
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

import httpx
import psutil
from locust import HttpUser, between, task
from prometheus_client import CollectorRegistry, generate_latest

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)
settings = get_settings()


class PerformanceTestResult:
    """Container for performance test results."""
    
    def __init__(self, test_name: str):
        self.test_name = test_name
        self.start_time = datetime.utcnow()
        self.end_time: Optional[datetime] = None
        self.total_requests = 0
        self.successful_requests = 0
        self.failed_requests = 0
        self.response_times: List[float] = []
        self.errors: List[Dict[str, Any]] = []
        self.resource_usage: List[Dict[str, Any]] = []
        self.custom_metrics: Dict[str, List[float]] = defaultdict(list)
    
    def add_request(
        self,
        success: bool,
        response_time: float,
        error: Optional[str] = None,
    ) -> None:
        """Record request result."""
        self.total_requests += 1
        self.response_times.append(response_time)
        
        if success:
            self.successful_requests += 1
        else:
            self.failed_requests += 1
            if error:
                self.errors.append({
                    "timestamp": datetime.utcnow(),
                    "error": error,
                })
    
    def add_resource_snapshot(self) -> None:
        """Capture current resource usage."""
        process = psutil.Process()
        self.resource_usage.append({
            "timestamp": datetime.utcnow(),
            "cpu_percent": process.cpu_percent(),
            "memory_mb": process.memory_info().rss / 1024 / 1024,
            "threads": process.num_threads(),
        })
    
    def add_custom_metric(self, name: str, value: float) -> None:
        """Add custom metric value."""
        self.custom_metrics[name].append(value)
    
    def finalize(self) -> None:
        """Mark test as complete."""
        self.end_time = datetime.utcnow()
    
    def get_summary(self) -> Dict[str, Any]:
        """Get test result summary."""
        if not self.response_times:
            percentiles = {"p50": 0, "p95": 0, "p99": 0}
        else:
            sorted_times = sorted(self.response_times)
            percentiles = {
                "p50": sorted_times[len(sorted_times) // 2],
                "p95": sorted_times[int(len(sorted_times) * 0.95)],
                "p99": sorted_times[int(len(sorted_times) * 0.99)],
            }
        
        duration = (self.end_time - self.start_time).total_seconds() if self.end_time else 0
        
        return {
            "test_name": self.test_name,
            "duration_seconds": duration,
            "total_requests": self.total_requests,
            "successful_requests": self.successful_requests,
            "failed_requests": self.failed_requests,
            "success_rate": (
                self.successful_requests / self.total_requests * 100
                if self.total_requests > 0 else 0
            ),
            "requests_per_second": self.total_requests / duration if duration > 0 else 0,
            "response_times": {
                "min": min(self.response_times) if self.response_times else 0,
                "max": max(self.response_times) if self.response_times else 0,
                "avg": sum(self.response_times) / len(self.response_times) if self.response_times else 0,
                **percentiles,
            },
            "errors": len(self.errors),
            "resource_usage": {
                "avg_cpu": sum(r["cpu_percent"] for r in self.resource_usage) / len(self.resource_usage) if self.resource_usage else 0,
                "max_memory_mb": max(r["memory_mb"] for r in self.resource_usage) if self.resource_usage else 0,
            },
            "custom_metrics": {
                name: {
                    "avg": sum(values) / len(values) if values else 0,
                    "max": max(values) if values else 0,
                    "count": len(values),
                }
                for name, values in self.custom_metrics.items()
            },
        }


class LoadTestRunner:
    """Asynchronous load test runner."""
    
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.client = httpx.AsyncClient(base_url=base_url, timeout=30.0)
    
    async def run_load_test(
        self,
        test_name: str,
        endpoints: List[Dict[str, Any]],
        concurrent_users: int = 10,
        duration_seconds: int = 60,
        ramp_up_seconds: int = 10,
    ) -> PerformanceTestResult:
        """
        Run load test against multiple endpoints.
        
        Args:
            test_name: Name of the test
            endpoints: List of endpoint configurations
            concurrent_users: Number of concurrent users
            duration_seconds: Test duration
            ramp_up_seconds: Time to ramp up to full load
        
        Returns:
            Test results
        """
        result = PerformanceTestResult(test_name)
        
        # Create user tasks
        tasks = []
        users_per_batch = max(1, concurrent_users // ramp_up_seconds)
        
        for i in range(concurrent_users):
            # Stagger user start times for ramp-up
            delay = (i // users_per_batch) if ramp_up_seconds > 0 else 0
            task = asyncio.create_task(
                self._simulate_user(result, endpoints, duration_seconds, delay)
            )
            tasks.append(task)
        
        # Monitor resources during test
        monitor_task = asyncio.create_task(
            self._monitor_resources(result, duration_seconds)
        )
        
        # Wait for all tasks to complete
        await asyncio.gather(*tasks, monitor_task)
        
        result.finalize()
        return result
    
    async def _simulate_user(
        self,
        result: PerformanceTestResult,
        endpoints: List[Dict[str, Any]],
        duration_seconds: int,
        initial_delay: int,
    ) -> None:
        """Simulate a single user making requests."""
        # Initial delay for ramp-up
        if initial_delay > 0:
            await asyncio.sleep(initial_delay)
        
        end_time = time.time() + duration_seconds - initial_delay
        
        while time.time() < end_time:
            # Pick random endpoint
            import random
            endpoint = random.choice(endpoints)
            
            # Make request
            start_time = time.time()
            try:
                response = await self._make_request(endpoint)
                response_time = time.time() - start_time
                
                success = 200 <= response.status_code < 300
                result.add_request(success, response_time)
                
                if not success:
                    result.add_request(
                        False,
                        response_time,
                        f"HTTP {response.status_code}",
                    )
                
            except Exception as e:
                response_time = time.time() - start_time
                result.add_request(False, response_time, str(e))
            
            # Think time between requests
            await asyncio.sleep(random.uniform(0.5, 2.0))
    
    async def _make_request(self, endpoint: Dict[str, Any]) -> httpx.Response:
        """Make HTTP request based on endpoint config."""
        method = endpoint.get("method", "GET")
        path = endpoint["path"]
        headers = endpoint.get("headers", {})
        params = endpoint.get("params", {})
        json_data = endpoint.get("json", None)
        
        return await self.client.request(
            method,
            path,
            headers=headers,
            params=params,
            json=json_data,
        )
    
    async def _monitor_resources(
        self,
        result: PerformanceTestResult,
        duration_seconds: int,
    ) -> None:
        """Monitor resource usage during test."""
        end_time = time.time() + duration_seconds
        
        while time.time() < end_time:
            result.add_resource_snapshot()
            await asyncio.sleep(1)
    
    async def close(self) -> None:
        """Close HTTP client."""
        await self.client.aclose()


class PerformanceBenchmark:
    """Performance benchmark comparison framework."""
    
    def __init__(self):
        self.benchmarks: Dict[str, Dict[str, Any]] = {}
        self.baselines: Dict[str, Dict[str, Any]] = {}
    
    def add_benchmark(
        self,
        name: str,
        category: str,
        result: PerformanceTestResult,
    ) -> None:
        """Add benchmark result."""
        if category not in self.benchmarks:
            self.benchmarks[category] = {}
        
        self.benchmarks[category][name] = result.get_summary()
    
    def set_baseline(
        self,
        category: str,
        baseline: Dict[str, Any],
    ) -> None:
        """Set performance baseline for comparison."""
        self.baselines[category] = baseline
    
    def compare_to_baseline(
        self,
        category: str,
        tolerance_percent: float = 10.0,
    ) -> Dict[str, Any]:
        """
        Compare benchmarks to baseline.
        
        Args:
            category: Benchmark category
            tolerance_percent: Acceptable regression percentage
        
        Returns:
            Comparison results
        """
        if category not in self.benchmarks or category not in self.baselines:
            return {"error": "Missing benchmark or baseline data"}
        
        baseline = self.baselines[category]
        comparison = {
            "category": category,
            "passed": True,
            "results": {},
        }
        
        for name, result in self.benchmarks[category].items():
            benchmark_comparison = {
                "name": name,
                "metrics": {},
                "regressions": [],
            }
            
            # Compare response times
            baseline_p95 = baseline.get("response_times", {}).get("p95", 0)
            current_p95 = result["response_times"]["p95"]
            
            if baseline_p95 > 0:
                regression_percent = ((current_p95 - baseline_p95) / baseline_p95) * 100
                
                benchmark_comparison["metrics"]["response_time_p95"] = {
                    "baseline": baseline_p95,
                    "current": current_p95,
                    "change_percent": regression_percent,
                }
                
                if regression_percent > tolerance_percent:
                    benchmark_comparison["regressions"].append(
                        f"Response time P95 regressed by {regression_percent:.1f}%"
                    )
                    comparison["passed"] = False
            
            # Compare throughput
            baseline_rps = baseline.get("requests_per_second", 0)
            current_rps = result["requests_per_second"]
            
            if baseline_rps > 0:
                throughput_change = ((current_rps - baseline_rps) / baseline_rps) * 100
                
                benchmark_comparison["metrics"]["throughput"] = {
                    "baseline": baseline_rps,
                    "current": current_rps,
                    "change_percent": throughput_change,
                }
                
                if throughput_change < -tolerance_percent:
                    benchmark_comparison["regressions"].append(
                        f"Throughput decreased by {abs(throughput_change):.1f}%"
                    )
                    comparison["passed"] = False
            
            comparison["results"][name] = benchmark_comparison
        
        return comparison
    
    def generate_report(self) -> Dict[str, Any]:
        """Generate comprehensive benchmark report."""
        report = {
            "timestamp": datetime.utcnow(),
            "benchmarks": self.benchmarks,
            "comparisons": {},
        }
        
        # Compare each category to baseline
        for category in self.benchmarks:
            if category in self.baselines:
                report["comparisons"][category] = self.compare_to_baseline(category)
        
        return report


class StressTestRunner:
    """Stress testing to find system limits."""
    
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.load_runner = LoadTestRunner(base_url)
    
    async def find_breaking_point(
        self,
        endpoint: Dict[str, Any],
        initial_users: int = 10,
        user_increment: int = 10,
        max_users: int = 1000,
        test_duration: int = 60,
        error_threshold: float = 5.0,  # 5% error rate
        response_time_threshold: float = 5.0,  # 5 seconds
    ) -> Dict[str, Any]:
        """
        Find system breaking point by gradually increasing load.
        
        Args:
            endpoint: Endpoint to test
            initial_users: Starting number of users
            user_increment: Users to add each iteration
            max_users: Maximum users to test
            test_duration: Duration of each test
            error_threshold: Error rate threshold (%)
            response_time_threshold: Response time threshold (seconds)
        
        Returns:
            Breaking point analysis
        """
        results = []
        current_users = initial_users
        breaking_point = None
        
        while current_users <= max_users:
            logger.info(f"Testing with {current_users} concurrent users")
            
            # Run test
            result = await self.load_runner.run_load_test(
                f"stress_test_{current_users}_users",
                [endpoint],
                concurrent_users=current_users,
                duration_seconds=test_duration,
                ramp_up_seconds=10,
            )
            
            summary = result.get_summary()
            results.append({
                "users": current_users,
                "summary": summary,
            })
            
            # Check if breaking point reached
            error_rate = 100 - summary["success_rate"]
            p95_response_time = summary["response_times"]["p95"]
            
            if error_rate > error_threshold or p95_response_time > response_time_threshold:
                breaking_point = {
                    "users": current_users,
                    "error_rate": error_rate,
                    "p95_response_time": p95_response_time,
                    "reason": [],
                }
                
                if error_rate > error_threshold:
                    breaking_point["reason"].append(
                        f"Error rate {error_rate:.1f}% exceeded threshold"
                    )
                
                if p95_response_time > response_time_threshold:
                    breaking_point["reason"].append(
                        f"P95 response time {p95_response_time:.2f}s exceeded threshold"
                    )
                
                break
            
            current_users += user_increment
        
        return {
            "results": results,
            "breaking_point": breaking_point,
            "max_sustainable_users": (
                breaking_point["users"] - user_increment
                if breaking_point else current_users - user_increment
            ),
        }
    
    async def soak_test(
        self,
        endpoints: List[Dict[str, Any]],
        concurrent_users: int,
        duration_hours: float,
        check_interval_minutes: int = 30,
    ) -> Dict[str, Any]:
        """
        Run extended load test to check for memory leaks and degradation.
        
        Args:
            endpoints: Endpoints to test
            concurrent_users: Number of concurrent users
            duration_hours: Test duration in hours
            check_interval_minutes: Interval for capturing metrics
        
        Returns:
            Soak test results
        """
        total_duration = int(duration_hours * 3600)
        check_interval = check_interval_minutes * 60
        checkpoints = []
        
        start_time = time.time()
        end_time = start_time + total_duration
        
        # Start load test
        test_task = asyncio.create_task(
            self.load_runner.run_load_test(
                "soak_test",
                endpoints,
                concurrent_users=concurrent_users,
                duration_seconds=total_duration,
                ramp_up_seconds=60,
            )
        )
        
        # Capture metrics at intervals
        while time.time() < end_time:
            await asyncio.sleep(check_interval)
            
            # Capture system metrics
            process = psutil.Process()
            checkpoint = {
                "timestamp": datetime.utcnow(),
                "elapsed_hours": (time.time() - start_time) / 3600,
                "memory_mb": process.memory_info().rss / 1024 / 1024,
                "cpu_percent": process.cpu_percent(interval=1),
                "open_files": len(process.open_files()),
                "threads": process.num_threads(),
            }
            checkpoints.append(checkpoint)
        
        # Wait for test completion
        result = await test_task
        
        # Analyze for degradation
        degradation_analysis = self._analyze_degradation(checkpoints)
        
        return {
            "summary": result.get_summary(),
            "checkpoints": checkpoints,
            "degradation_analysis": degradation_analysis,
        }
    
    def _analyze_degradation(
        self,
        checkpoints: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Analyze checkpoints for performance degradation."""
        if len(checkpoints) < 2:
            return {"error": "Insufficient data points"}
        
        analysis = {
            "memory_leak_detected": False,
            "performance_degradation": False,
            "issues": [],
        }
        
        # Check for memory growth
        initial_memory = checkpoints[0]["memory_mb"]
        final_memory = checkpoints[-1]["memory_mb"]
        memory_growth = final_memory - initial_memory
        memory_growth_percent = (memory_growth / initial_memory) * 100
        
        if memory_growth_percent > 50:
            analysis["memory_leak_detected"] = True
            analysis["issues"].append(
                f"Memory grew by {memory_growth:.1f}MB ({memory_growth_percent:.1f}%)"
            )
        
        # Check for increasing resource usage
        cpu_trend = []
        for i in range(1, len(checkpoints)):
            cpu_change = checkpoints[i]["cpu_percent"] - checkpoints[i-1]["cpu_percent"]
            cpu_trend.append(cpu_change)
        
        avg_cpu_trend = sum(cpu_trend) / len(cpu_trend)
        if avg_cpu_trend > 1:  # 1% increase per checkpoint
            analysis["performance_degradation"] = True
            analysis["issues"].append(
                f"CPU usage trending up by {avg_cpu_trend:.1f}% per checkpoint"
            )
        
        return analysis


# Locust user for distributed load testing
class ClinicLeadUser(HttpUser):
    """Locust user for ClinicLead API testing."""
    
    wait_time = between(1, 3)
    
    def on_start(self):
        """Called when a user starts."""
        # Perform any setup (e.g., authentication)
        pass
    
    @task(3)
    def search_clinics(self):
        """Search clinics endpoint."""
        self.client.get(
            "/api/v1/clinics/search",
            params={
                "state": "FL",
                "min_hbot_score": 70,
                "per_page": 50,
            },
        )
    
    @task(2)
    def get_clinic_details(self):
        """Get clinic details."""
        clinic_id = 1  # In real test, pick random ID
        self.client.get(f"/api/v1/clinics/{clinic_id}")
    
    @task(1)
    def get_leads(self):
        """Get leads list."""
        self.client.get(
            "/api/v1/leads",
            params={"status": "new", "per_page": 20},
        )


# Performance test scenarios
async def run_api_performance_tests(base_url: str) -> Dict[str, Any]:
    """Run comprehensive API performance tests."""
    runner = LoadTestRunner(base_url)
    benchmark = PerformanceBenchmark()
    
    try:
        # Define test endpoints
        endpoints = [
            {
                "path": "/api/v1/clinics/search",
                "method": "GET",
                "params": {"state": "FL", "min_hbot_score": 70},
            },
            {
                "path": "/api/v1/clinics/1",
                "method": "GET",
            },
            {
                "path": "/api/v1/leads",
                "method": "GET",
                "params": {"status": "new"},
            },
        ]
        
        # Run baseline test
        logger.info("Running baseline performance test")
        baseline_result = await runner.run_load_test(
            "baseline",
            endpoints,
            concurrent_users=10,
            duration_seconds=60,
        )
        benchmark.set_baseline("api", baseline_result.get_summary())
        
        # Run load test with more users
        logger.info("Running load test with 50 users")
        load_result = await runner.run_load_test(
            "load_50_users",
            endpoints,
            concurrent_users=50,
            duration_seconds=120,
        )
        benchmark.add_benchmark("load_test", "api", load_result)
        
        # Run spike test
        logger.info("Running spike test")
        spike_result = await runner.run_load_test(
            "spike_test",
            endpoints,
            concurrent_users=100,
            duration_seconds=60,
            ramp_up_seconds=5,
        )
        benchmark.add_benchmark("spike_test", "api", spike_result)
        
        # Generate report
        report = benchmark.generate_report()
        
        return report
        
    finally:
        await runner.close()


# Continuous performance monitoring
class ContinuousPerformanceMonitor:
    """Monitor performance continuously in production."""
    
    def __init__(self, test_interval_hours: int = 6):
        self.test_interval = timedelta(hours=test_interval_hours)
        self.last_test_time: Optional[datetime] = None
        self.test_results: List[Dict[str, Any]] = []
        self._monitoring_task: Optional[asyncio.Task] = None
    
    async def start_monitoring(self, base_url: str) -> None:
        """Start continuous monitoring."""
        if self._monitoring_task:
            return
        
        self._monitoring_task = asyncio.create_task(
            self._monitor_loop(base_url)
        )
        logger.info("Continuous performance monitoring started")
    
    async def stop_monitoring(self) -> None:
        """Stop continuous monitoring."""
        if self._monitoring_task:
            self._monitoring_task.cancel()
            try:
                await self._monitoring_task
            except asyncio.CancelledError:
                pass
        
        logger.info("Continuous performance monitoring stopped")
    
    async def _monitor_loop(self, base_url: str) -> None:
        """Main monitoring loop."""
        while True:
            try:
                # Check if it's time for next test
                if self._should_run_test():
                    result = await self._run_performance_test(base_url)
                    self.test_results.append(result)
                    self.last_test_time = datetime.utcnow()
                    
                    # Keep only last 30 days of results
                    cutoff = datetime.utcnow() - timedelta(days=30)
                    self.test_results = [
                        r for r in self.test_results
                        if r["timestamp"] > cutoff
                    ]
                    
                    # Check for performance degradation
                    self._check_degradation()
                
                # Sleep for 1 hour
                await asyncio.sleep(3600)
                
            except Exception as e:
                logger.error(f"Performance monitoring error: {e}")
                await asyncio.sleep(3600)
    
    def _should_run_test(self) -> bool:
        """Check if it's time to run performance test."""
        if not self.last_test_time:
            return True
        
        return datetime.utcnow() - self.last_test_time > self.test_interval
    
    async def _run_performance_test(self, base_url: str) -> Dict[str, Any]:
        """Run performance test suite."""
        runner = LoadTestRunner(base_url)
        
        try:
            # Run synthetic monitoring test
            result = await runner.run_load_test(
                "synthetic_monitoring",
                [
                    {"path": "/api/v1/health", "method": "GET"},
                    {"path": "/api/v1/clinics/search", "method": "GET"},
                ],
                concurrent_users=5,
                duration_seconds=300,  # 5 minutes
            )
            
            return {
                "timestamp": datetime.utcnow(),
                "summary": result.get_summary(),
            }
            
        finally:
            await runner.close()
    
    def _check_degradation(self) -> None:
        """Check for performance degradation trends."""
        if len(self.test_results) < 5:
            return
        
        # Compare recent results to older ones
        recent = self.test_results[-5:]
        older = self.test_results[-10:-5] if len(self.test_results) >= 10 else self.test_results[:5]
        
        # Calculate averages
        recent_p95 = sum(r["summary"]["response_times"]["p95"] for r in recent) / len(recent)
        older_p95 = sum(r["summary"]["response_times"]["p95"] for r in older) / len(older)
        
        # Check for degradation
        if recent_p95 > older_p95 * 1.2:  # 20% degradation
            logger.warning(
                f"Performance degradation detected: "
                f"P95 response time increased from {older_p95:.2f}s to {recent_p95:.2f}s"
            )


# Global continuous monitor instance
continuous_monitor = ContinuousPerformanceMonitor()