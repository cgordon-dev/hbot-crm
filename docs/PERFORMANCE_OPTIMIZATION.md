# Performance Optimization Guide for ClinicLead CRM

## Overview

The ClinicLead CRM includes a comprehensive performance optimization system designed to achieve:
- Sub-second API response times (<200ms for 95% of requests)
- Efficient caching with >80% hit rates
- Database query optimization (<100ms for 95% of queries)
- Memory optimization (<4GB per service instance)
- Connection pooling and resource management
- Real-time performance monitoring and alerting

## Architecture

### 1. Multi-Level Caching System

**Redis Caching (`app/core/cache.py`)**
- Distributed caching with Redis/Redis Cluster support
- TTL management and smart invalidation
- Cache warming and namespace partitioning
- Performance analytics and hit rate optimization

**Application Caching (`app/core/app_cache.py`)**
- In-memory LRU cache (L1) with Redis backing (L2)
- Function-level caching decorators
- Request-response caching middleware
- Session-based caching

```python
# Example: Cache function results
from app.core.app_cache import cached_result, CacheNamespace

@cached_result(namespace=CacheNamespace.CLINICS, ttl=3600)
async def get_clinic_details(clinic_id: int):
    # Expensive database query
    return await fetch_clinic_from_db(clinic_id)
```

### 2. Database Query Optimization

**Query Optimizer (`app/core/database_optimization.py`)**
- Query analysis with EXPLAIN ANALYZE
- Index suggestions and creation
- N+1 query prevention
- Batch operations optimization

**Optimized Queries (`app/core/optimized_queries.py`)**
- Pre-built optimized query patterns
- Bulk insert/update/upsert operations
- Eager loading strategies
- Pagination with efficient counting

```python
# Example: Optimized clinic search
from app.core.optimized_queries import optimized_queries

results = await optimized_queries.search_clinics_optimized(
    session,
    state="FL",
    min_hbot_score=70,
    lat=25.7617,
    lng=-80.1918,
    radius_miles=50,
    page=1,
    per_page=50
)
```

### 3. Connection Pool Management

**Advanced Pooling (`app/core/connection_pool.py`)**
- Multiple connection pools (default, read replicas)
- Health monitoring and automatic recovery
- Connection leak detection
- Dynamic pool size optimization

```python
# Example: Using read replicas
from app.core.connection_pool import pool_manager

# Write operations
async with pool_manager.get_db_session() as session:
    # Perform write operations

# Read operations (load balanced)
async with pool_manager.get_read_session() as session:
    # Perform read operations
```

### 4. Memory Optimization

**Memory Manager (`app/core/memory_optimizer.py`)**
- Real-time memory profiling
- Object pooling for expensive objects
- Garbage collection tuning
- Memory leak detection

```python
# Example: Object pooling
from app.core.memory_optimizer import memory_optimizer

# Create object pool for expensive objects
ml_model_pool = memory_optimizer.create_object_pool(
    "ml_models",
    factory=lambda: load_ml_model(),
    max_size=10
)

# Use pooled object
model = await ml_model_pool.acquire()
try:
    result = model.predict(data)
finally:
    await ml_model_pool.release(model)
```

### 5. Performance Monitoring

**Real-time Monitoring (`app/core/performance_monitor.py`)**
- Request/response time tracking
- Database query performance metrics
- Cache hit rate monitoring
- Resource usage tracking
- Automatic alerting

```python
# Access performance metrics
GET /api/v1/performance/report
GET /api/v1/performance/cache/stats
GET /api/v1/performance/db/stats
GET /api/v1/performance/memory/stats

# Prometheus metrics
GET /metrics
```

## Configuration

### Environment Variables

```bash
# Redis Configuration
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_PASSWORD=your_password
REDIS_DB=0

# Redis Cluster (optional)
REDIS_CLUSTER_NODES=node1:6379,node2:6379,node3:6379

# Database Pool Configuration
DB_POOL_SIZE=20
DB_MAX_OVERFLOW=10
DB_POOL_TIMEOUT=30
DB_POOL_RECYCLE=3600

# Read Replicas (optional)
READ_REPLICA_URLS=postgresql://user:pass@replica1/db,postgresql://user:pass@replica2/db

# Performance Settings
CACHE_DEFAULT_TTL=3600
MEMORY_THRESHOLD_MB=4096
MONITORING_INTERVAL=300
```

### Cache Configuration

Configure cache namespaces and TTLs in `app/core/cache.py`:

```python
class CacheNamespace(str, Enum):
    CLINICS = "clinics"          # Clinic data
    LEADS = "leads"              # Lead information
    API_RESPONSES = "api_responses"  # HTTP responses
    EXTERNAL_API = "external_api"    # External API calls
    SEARCH_RESULTS = "search_results" # Search results
    ANALYTICS = "analytics"      # Analytics data
    ML_MODELS = "ml_models"      # ML model results
    SESSIONS = "sessions"        # User sessions
```

## Usage Examples

### 1. Caching API Responses

The cache middleware automatically caches GET requests:

```python
# Configure cache paths in performance_integration.py
cache_paths = {
    "/api/v1/clinics": 300,      # 5 minutes
    "/api/v1/leads": 180,        # 3 minutes
    "/api/v1/health": 60,        # 1 minute
}
```

### 2. Database Query Optimization

```python
from app.core.database_optimization import db_optimizer

# Analyze query performance
async with session:
    analysis = await db_optimizer.analyze_query(
        session,
        "SELECT * FROM clinics WHERE state = 'FL' AND hbot_score > 70"
    )
    
    # Get optimization recommendations
    print(analysis["recommendations"])
    print(analysis["index_suggestions"])
```

### 3. Bulk Operations

```python
from app.core.optimized_queries import optimized_queries

# Bulk insert clinics
clinic_data = [
    {"name": "Clinic 1", "state": "FL", "hbot_score": 85},
    {"name": "Clinic 2", "state": "FL", "hbot_score": 90},
    # ... more clinics
]

ids = await optimized_queries.bulk_insert_mappings(
    session,
    Clinic,
    clinic_data,
    batch_size=1000,
    return_ids=True
)

# Bulk update HBOT scores
score_updates = [(1, 95), (2, 88), (3, 92)]  # (clinic_id, new_score)
updated = await optimized_queries.batch_update_hbot_scores(
    session,
    score_updates
)
```

### 4. Cache Invalidation

```python
from app.core.cache import invalidator

# Register invalidation patterns
invalidator.register_invalidation(
    "clinics", "clinic:*",           # When clinic updates
    "search_results", "search:clinics:*"  # Invalidate search results
)

# Manual invalidation
await redis_cache.delete_pattern("search:clinics:*", CacheNamespace.SEARCH_RESULTS)
```

### 5. Performance Testing

```python
from app.testing.performance_tests import LoadTestRunner, StressTestRunner

# Run load test
runner = LoadTestRunner("http://localhost:8000")
result = await runner.run_load_test(
    "api_load_test",
    endpoints=[
        {"path": "/api/v1/clinics/search", "method": "GET", "params": {"state": "FL"}},
        {"path": "/api/v1/leads", "method": "GET"},
    ],
    concurrent_users=50,
    duration_seconds=300
)

# Find breaking point
stress_runner = StressTestRunner("http://localhost:8000")
breaking_point = await stress_runner.find_breaking_point(
    endpoint={"path": "/api/v1/clinics/search", "method": "GET"},
    initial_users=10,
    user_increment=10,
    max_users=500
)
```

## Performance Targets and Monitoring

### Key Performance Indicators (KPIs)

1. **API Response Times**
   - P50: <100ms
   - P95: <200ms
   - P99: <500ms

2. **Database Performance**
   - Query P95: <100ms
   - Connection pool efficiency: >90%
   - Active connections: <80% of pool size

3. **Cache Performance**
   - Hit rate: >80%
   - Operation latency: <10ms
   - Memory usage: <1GB

4. **Resource Usage**
   - Memory: <4GB per instance
   - CPU: <70% average, <90% peak
   - Open files: <1000

### Monitoring Dashboard

Access the performance dashboard:
- Performance Report: `GET /api/v1/performance/report`
- Cache Statistics: `GET /api/v1/performance/cache/stats`
- Database Statistics: `GET /api/v1/performance/db/stats`
- Memory Statistics: `GET /api/v1/performance/memory/stats`
- Prometheus Metrics: `GET /metrics`

### Alerting Thresholds

The system automatically generates alerts when:
- Response time P95 > 200ms
- Database query P95 > 100ms
- Cache hit rate < 80%
- Error rate > 1%
- Memory usage > 4GB
- CPU usage > 80%

## Best Practices

1. **Caching Strategy**
   - Cache frequently accessed, expensive operations
   - Use appropriate TTLs based on data volatility
   - Implement cache warming for critical data
   - Monitor cache hit rates and adjust strategies

2. **Database Optimization**
   - Use connection pooling for all database operations
   - Implement eager loading to prevent N+1 queries
   - Use bulk operations for large datasets
   - Create indexes based on query patterns

3. **Memory Management**
   - Use object pooling for expensive objects
   - Implement proper cleanup in finally blocks
   - Monitor memory usage and set appropriate limits
   - Use weak references for cache-like structures

4. **Performance Testing**
   - Run load tests before major releases
   - Establish performance baselines
   - Monitor for performance regression
   - Test with realistic data volumes

5. **Monitoring and Alerting**
   - Set up comprehensive monitoring
   - Define clear SLIs and SLOs
   - Implement proactive alerting
   - Regular performance reviews

## Troubleshooting

### High Response Times
1. Check cache hit rates
2. Analyze slow queries
3. Review connection pool usage
4. Check for memory pressure

### Memory Issues
1. Run memory optimization: `POST /api/v1/performance/optimize`
2. Check for memory leaks
3. Review object pool usage
4. Analyze garbage collection metrics

### Database Performance
1. Run query analysis
2. Check for missing indexes
3. Review connection pool configuration
4. Consider read replica usage

### Cache Problems
1. Check Redis connectivity
2. Review cache key generation
3. Analyze invalidation patterns
4. Monitor cache memory usage