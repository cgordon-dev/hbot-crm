import time
import os
import psutil
import multiprocessing
from functools import wraps
from typing import Callable, Any, Dict, List
import logging
import cProfile
import pstats
import io
import numpy as np
from memory_profiler import memory_usage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class PerformanceOptimizer:
    """
    Advanced performance optimization and benchmarking utilities
    
    Targets:
    - Precise algorithm performance measurement
    - Memory profiling
    - Parallel processing optimization
    - Bottleneck identification
    """
    
    @staticmethod
    def timeit(func: Callable) -> Callable:
        """
        Decorator to measure function execution time
        
        Args:
            func: Function to measure
        
        Returns:
            Wrapped function with timing information
        """
        @wraps(func)
        def wrapper(*args, **kwargs):
            start_time = time.perf_counter()
            result = func(*args, **kwargs)
            end_time = time.perf_counter()
            total_time = end_time - start_time
            
            logger.info(
                f"Function {func.__name__} executed in {total_time:.4f} seconds"
            )
            
            return result
        return wrapper
    
    @staticmethod
    def profile(func: Callable) -> Callable:
        """
        CPU profiling decorator for detailed performance analysis
        
        Args:
            func: Function to profile
        
        Returns:
            Wrapped function with CPU profile
        """
        @wraps(func)
        def wrapper(*args, **kwargs):
            profiler = cProfile.Profile()
            result = profiler.runcall(func, *args, **kwargs)
            
            output_stream = io.StringIO()
            stats = pstats.Stats(
                profiler, 
                stream=output_stream
            ).sort_stats('cumulative')
            stats.print_stats()
            
            logger.info(f"Profiling result for {func.__name__}:\n{output_stream.getvalue()}")
            
            return result
        return wrapper
    
    @staticmethod
    def memory_track(func: Callable) -> Callable:
        """
        Memory usage tracking decorator
        
        Args:
            func: Function to track memory usage
        
        Returns:
            Wrapped function with memory profiling
        """
        @wraps(func)
        def wrapper(*args, **kwargs):
            mem_usage = memory_usage((func, args, kwargs), interval=0.1, timeout=200)
            
            max_memory = max(mem_usage)
            min_memory = min(mem_usage)
            avg_memory = np.mean(mem_usage)
            
            logger.info(
                f"Memory usage for {func.__name__}: "
                f"Min: {min_memory:.2f} MB, "
                f"Max: {max_memory:.2f} MB, "
                f"Average: {avg_memory:.2f} MB"
            )
            
            result = func(*args, **kwargs)
            return result
        return wrapper
    
    @staticmethod
    def parallel_map(func: Callable, 
                     data: List[Any], 
                     num_processes: Optional[int] = None) -> List[Any]:
        """
        Parallel processing of data using multiprocessing
        
        Args:
            func: Function to apply to each data item
            data: List of input data
            num_processes: Number of processes to use (defaults to CPU count)
        
        Returns:
            List of results processed in parallel
        """
        num_processes = num_processes or os.cpu_count()
        
        with multiprocessing.Pool(processes=num_processes) as pool:
            results = pool.map(func, data)
        
        return results
    
    @staticmethod
    def system_snapshot() -> Dict[str, Any]:
        """
        Capture comprehensive system performance snapshot
        
        Returns:
            Dictionary with system performance metrics
        """
        process = psutil.Process(os.getpid())
        
        return {
            "cpu_usage_percent": psutil.cpu_percent(interval=1),
            "total_cpu_cores": os.cpu_count(),
            "memory_total_gb": psutil.virtual_memory().total / (1024 ** 3),
            "memory_available_gb": psutil.virtual_memory().available / (1024 ** 3),
            "memory_used_percent": psutil.virtual_memory().percent,
            "process_memory_usage_mb": process.memory_info().rss / (1024 ** 2),
            "process_cpu_percent": process.cpu_percent()
        }
    
    @staticmethod
    def performance_benchmark(func: Callable, 
                               test_data: List[Any], 
                               num_iterations: int = 10) -> Dict[str, Any]:
        """
        Comprehensive performance benchmarking
        
        Args:
            func: Function to benchmark
            test_data: List of test inputs
            num_iterations: Number of benchmark iterations
        
        Returns:
            Performance benchmarking results
        """
        execution_times = []
        memory_usages = []
        
        for _ in range(num_iterations):
            # Time measurement
            start_time = time.perf_counter()
            results = PerformanceOptimizer.parallel_map(func, test_data)
            end_time = time.perf_counter()
            
            execution_times.append(end_time - start_time)
            
            # Memory measurement
            memory_usage_result = memory_usage((func, (test_data[0],), {}), interval=0.1, timeout=200)
            memory_usages.append(max(memory_usage_result))
        
        return {
            "mean_execution_time_ms": np.mean(execution_times) * 1000,
            "std_execution_time_ms": np.std(execution_times) * 1000,
            "mean_memory_usage_mb": np.mean(memory_usages),
            "std_memory_usage_mb": np.std(memory_usages),
            "results_sample": results[:5]  # First 5 results for reference
        }

def create_performance_optimizer() -> PerformanceOptimizer:
    """Factory method for creating performance optimizer"""
    return PerformanceOptimizer()