# ClinicLead CRM Database Layer Documentation

## Overview

The ClinicLead CRM database layer provides a robust, scalable foundation for managing healthcare provider data with PostgreSQL, SQLAlchemy 2.0+ async support, and comprehensive operational tooling.

## Architecture

### Core Components

1. **SQLAlchemy 2.0+ Async Models** - Type-safe, async-first database models
2. **Alembic Migrations** - Version-controlled schema management
3. **Performance Optimization** - Comprehensive indexing and query optimization
4. **Operational Tools** - Backup, maintenance, and monitoring utilities
5. **Connection Management** - Async connection pooling with health monitoring

### Database Schema

The database follows a normalized design optimized for the PRD requirements:

```
clinics (core entity)
├── yelp_reviews (1:N relationship)
├── google_ratings (1:N relationship)
├── crm_sync_logs (1:N relationship)
└── lead_scores (1:N relationship)

data_sources (ETL configuration)
etl_task_logs (job execution tracking)
```

## Models

### Clinic Model (`app/models/clinic.py`)

Core healthcare provider entity with geospatial support and HBOT scoring.

**Key Features:**
- PostGIS integration for spatial queries
- JSONB source ID mapping
- Array support for taxonomy codes
- Comprehensive validation constraints
- Optimized indexes for common query patterns

**Performance Indexes:**
- GIN indexes for full-text search and JSONB queries
- Spatial index for geospatial operations
- Composite indexes for state/city + HBOT score queries
- Trigram indexes for fuzzy name matching

### Review Models (`app/models/review.py`)

**YelpReview Model:**
- NLP-ready text storage
- Rating validation (1-5 scale)
- Temporal analysis support

**GoogleRating Model:**
- Decimal precision for ratings (1.0-5.0)
- Review volume tracking
- Reliability metrics

### ETL Models (`app/models/etl.py`)

**ETLTaskLog Model:**
- Job execution tracking
- Performance metrics
- Error handling and retry logic
- Metadata storage for job context

**DataSource Model:**
- External source configuration
- Sync frequency management
- Health monitoring

### Sync Models (`app/models/sync.py`)

**CRMSyncLog Model:**
- SuiteCRM synchronization tracking
- Retry mechanism with exponential backoff
- Data integrity validation

**LeadScore Model:**
- Historical HBOT scoring
- Algorithm version tracking
- Factor analysis storage

## Database Operations

### Async Session Management

```python
from app.db.session import get_async_session, get_transaction_session

# FastAPI dependency injection
async def get_clinics(session: AsyncSession = Depends(get_async_session)):
    # Use session here
    pass

# Context manager with auto-commit/rollback
async with get_transaction_session() as session:
    clinic = Clinic(name="Test Clinic")
    session.add(clinic)
    # Automatically committed on exit
```

### Bulk Operations

```python
from app.db.session import AsyncSessionManager

async with get_transaction_session() as session:
    manager = AsyncSessionManager(session)
    
    # Bulk insert with batching
    clinics_data = [{"name": f"Clinic {i}"} for i in range(1000)]
    await manager.bulk_insert(Clinic, clinics_data, batch_size=500)
    
    # Upsert operation
    clinic = await manager.upsert(
        Clinic,
        {"npi": "1234567890", "name": "Updated Clinic"},
        conflict_columns=["npi"],
        update_columns=["name", "updated_at"]
    )
```

### Geospatial Queries

```python
from sqlalchemy import func, select

# Find clinics within radius
query = select(Clinic).where(
    func.ST_DWithin(
        func.ST_MakePoint(Clinic.longitude, Clinic.latitude),
        func.ST_MakePoint(-122.4194, 37.7749),  # San Francisco
        1000  # meters
    )
)
```

## Migrations

### Initial Setup

```bash
# Initialize Alembic (already done)
alembic init alembic

# Create initial migration
alembic revision --autogenerate -m "Initial schema"

# Apply migrations
alembic upgrade head
```

### Migration Management

```bash
# Check current revision
alembic current

# Upgrade to latest
alembic upgrade head

# Downgrade one revision
alembic downgrade -1

# Show migration history
alembic history --verbose
```

## Performance Optimization

### Indexing Strategy

1. **Primary Keys** - B-tree indexes (automatic)
2. **Foreign Keys** - B-tree indexes for joins
3. **Search Fields** - GIN indexes with trigram support
4. **JSONB Fields** - GIN indexes for key/value queries
5. **Geospatial Data** - GiST indexes for spatial operations
6. **Composite Indexes** - Multi-column indexes for common query patterns

### Query Optimization

```python
# Use selectinload for eager loading relationships
from sqlalchemy.orm import selectinload

query = select(Clinic).options(
    selectinload(Clinic.yelp_reviews),
    selectinload(Clinic.google_ratings)
)

# Use specific columns for large result sets
query = select(Clinic.id, Clinic.name, Clinic.hbot_score)

# Paginate large queries
paginated = await manager.paginate(query, page=1, per_page=50)
```

### Connection Pooling

The engine is configured with optimized connection pooling:

```python
# From app/core/database.py
engine = create_async_engine(
    database_url,
    pool_size=10,           # Base connections
    max_overflow=20,        # Additional connections
    pool_timeout=30,        # Wait time for connection
    pool_recycle=3600,      # Recycle connections after 1 hour
    pool_pre_ping=True,     # Validate connections
)
```

## Operations & Maintenance

### Database Administration Script

The `scripts/db_admin.py` script provides comprehensive database operations:

```bash
# Backup operations
python scripts/db_admin.py backup --compress --name daily_backup
python scripts/db_admin.py restore backup_file.sql.gz

# Maintenance operations
python scripts/db_admin.py maintenance --all
python scripts/db_admin.py maintenance --analyze --vacuum

# Health monitoring
python scripts/db_admin.py health
python scripts/db_admin.py monitor

# Migration management
python scripts/db_admin.py migrate --upgrade
```

### Backup Strategy

1. **Daily Backups** - Automated with compression
2. **Retention Policy** - Keep 30 days of backups
3. **Schema Backups** - Separate schema-only backups
4. **Point-in-Time Recovery** - WAL-E integration ready

### Monitoring

The system provides comprehensive monitoring:

1. **Connection Statistics** - Active connections, cache hit ratio
2. **Table Statistics** - Size, growth, usage patterns
3. **Index Usage** - Scan counts, unused index detection
4. **Query Performance** - Slow query identification
5. **Health Checks** - Automated health assessment

## Security

### Access Control

1. **Connection Security** - SSL/TLS encryption
2. **User Privileges** - Least privilege principle
3. **Row-Level Security** - Ready for multi-tenant setup
4. **Audit Logging** - Created/updated timestamp tracking

### Data Protection

1. **Input Validation** - SQLAlchemy model validation
2. **SQL Injection Prevention** - Parameterized queries
3. **Sensitive Data** - No credentials in source code
4. **Backup Encryption** - Production backup encryption

## Environment Configuration

### Required Environment Variables

```env
# Database connection
DATABASE_URL=postgresql+asyncpg://user:pass@host:port/dbname
POSTGRES_USER=cliniclead
POSTGRES_PASSWORD=secure_password
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=cliniclead

# Optional configuration
ENVIRONMENT=production
LOG_LEVEL=INFO
```

### Docker Integration

The database connects seamlessly with the Docker Compose setup:

```yaml
# From docker-compose.yml
postgres:
  image: postgres:16-alpine
  environment:
    POSTGRES_DB: ${POSTGRES_DB:-cliniclead}
    POSTGRES_USER: ${POSTGRES_USER:-cliniclead}
    POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:-cliniclead123}
  volumes:
    - postgres_data:/var/lib/postgresql/data
    - ./database/init:/docker-entrypoint-initdb.d:ro
```

## Performance Benchmarks

### Expected Performance

- **Bulk Insert**: 10,000+ records/second (with batching)
- **Query Response**: <100ms for indexed queries
- **Connection Pool**: <10ms connection acquisition
- **Cache Hit Ratio**: >95% for typical workloads

### Scaling Considerations

1. **Read Replicas** - Ready for read-only replica setup
2. **Connection Pooling** - PgBouncer integration ready
3. **Partitioning** - Large table partitioning strategy
4. **Archival** - Old data archival procedures

## Development Workflow

### Model Changes

1. Update model definitions in `app/models/`
2. Generate migration: `alembic revision --autogenerate -m "Description"`
3. Review and test migration
4. Apply migration: `alembic upgrade head`

### Testing

```python
# Use pytest with async support
import pytest
from app.db.session import get_transaction_session
from app.models import Clinic

@pytest.mark.asyncio
async def test_clinic_creation():
    async with get_transaction_session() as session:
        clinic = Clinic(name="Test Clinic", npi="1234567890")
        session.add(clinic)
        await session.commit()
        
        assert clinic.id is not None
        assert clinic.created_at is not None
```

## Troubleshooting

### Common Issues

1. **Connection Pool Exhaustion**
   - Check `max_overflow` settings
   - Monitor connection usage
   - Implement connection cleanup

2. **Slow Queries**
   - Use `EXPLAIN ANALYZE` for query plans
   - Check index usage
   - Consider query optimization

3. **Migration Conflicts**
   - Use `alembic merge` for branch conflicts
   - Review migration dependencies
   - Test migrations on staging data

### Diagnostic Commands

```bash
# Check database health
python scripts/db_admin.py health

# Monitor performance
python scripts/db_admin.py monitor

# Run maintenance
python scripts/db_admin.py maintenance --analyze
```

## Future Enhancements

### Phase 2 Features

1. **Full-Text Search** - Enhanced search capabilities
2. **Data Lineage** - Track data source attribution
3. **ML Pipeline Integration** - Feature store integration
4. **Real-time Sync** - CDC with Kafka/Debezium

### Phase 3 Features

1. **Multi-tenancy** - Row-level security implementation
2. **Data Lake Integration** - Export to analytics platform
3. **Advanced Monitoring** - Custom metrics and alerting
4. **Automated Tuning** - Self-optimizing queries

This database layer provides a solid foundation for the ClinicLead CRM system with enterprise-grade features for reliability, performance, and operational excellence.