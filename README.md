# ClinicLead CRM - HBOT Lead Generation System

A comprehensive Docker Compose stack for automating hyperbaric oxygen therapy (HBOT) clinic lead discovery, enrichment, and CRM integration.

## 🚀 Quick Start

```bash
# Clone and setup
git clone <repository-url>
cd hbot-crm

# Configure environment
cp .env.example .env
# Edit .env with your specific configuration

# Start all services
docker compose up -d

# Check service health
docker compose ps
```

## 📋 System Overview

ClinicLead automates the discovery and qualification of potential HBOT clinic customers by:

1. **Data Ingestion**: Pulls from 8+ authoritative sources (NPPES, CMS, OSM, Yelp, Google)
2. **Processing**: Deduplicates, geocodes, and enriches clinic records
3. **Scoring**: Applies HBOT potential algorithms to rank prospects
4. **CRM Integration**: Syncs qualified leads to local SuiteCRM instance
5. **Dashboard**: Real-time analytics and lead management interface

## 🏗️ Architecture

### Core Services

| Service | Image | Port | Purpose |
|---------|-------|------|---------|
| **api** | cliniclead-fastapi | 8000 | FastAPI application + dashboard |
| **worker** | cliniclead-fastapi | - | Celery workers for ETL tasks |
| **postgres** | postgres:16-alpine | 5432 | Primary database |
| **redis** | redis:7-alpine | 6379 | Celery broker + caching |
| **suitecrm** | bitnami/suitecrm | 8080 | Local CRM system |

### Monitoring Stack

| Service | Image | Port | Purpose |
|---------|-------|------|---------|
| **prometheus** | prom/prometheus | 9090 | Metrics collection |
| **grafana** | grafana/grafana | 3000 | Dashboards & visualization |
| **otel-collector** | otel/opentelemetry-collector | 4317 | Distributed tracing |
| **traefik** | traefik:v3.0 | 80/443 | Reverse proxy + TLS |

### Development Tools (dev environment only)

| Service | Port | Purpose |
|---------|------|---------|
| **pgadmin** | 5050 | Database administration |
| **redis-commander** | 8081 | Redis management |
| **mailhog** | 8025 | Email testing |

## ⚙️ Configuration

### Environment Setup

1. Copy the environment template:
   ```bash
   cp .env.example .env
   ```

2. Configure required variables:
   ```bash
   # Database
   POSTGRES_PASSWORD=your-secure-password
   REDIS_PASSWORD=your-redis-password
   
   # Application
   SECRET_KEY=your-32-char-secret-key
   
   # External APIs
   YELP_API_KEY=your-yelp-key
   GOOGLE_PLACES_API_KEY=your-google-key
   
   # Domains (for production)
   API_DOMAIN=api.yourdomain.com
   GRAFANA_DOMAIN=grafana.yourdomain.com
   ```

### Service Access

#### Development Environment
- **API/Dashboard**: http://localhost:8000
- **SuiteCRM**: http://localhost:8080
- **Grafana**: http://localhost:3000 (admin/admin123)
- **Prometheus**: http://localhost:9090
- **pgAdmin**: http://localhost:5050 (admin@example.com/admin123)
- **Redis Commander**: http://localhost:8081
- **Traefik Dashboard**: http://localhost:8080

#### Production Environment
Access via configured domains with automatic TLS certificates.

## 🔧 Development Workflow

### Local Development

```bash
# Start in development mode (auto-loads override file)
docker compose up -d

# View logs
docker compose logs -f api worker

# Database operations
docker compose exec postgres psql -U cliniclead -d cliniclead

# Redis operations
docker compose exec redis redis-cli

# Restart specific service
docker compose restart api
```

### Building Custom Images

```bash
# Build FastAPI application
docker build -t cliniclead-fastapi:latest .

# Build development version with hot reload
docker build --target development -t cliniclead-fastapi:dev .
```

## 📊 Monitoring & Observability

### Grafana Dashboards

1. **ClinicLead Overview**: Application metrics and KPIs
2. **System Metrics**: Infrastructure health and performance
3. **ETL Pipeline**: Data ingestion monitoring

### Key Metrics

- **Lead Creation Latency**: < 24 hours target
- **HBOT Lead Precision**: ≥ 80% accuracy goal
- **Pipeline Uptime**: ≥ 99% availability target
- **Processing Performance**: Full NPPES (~8GB) in < 2 hours

### Health Checks

```bash
# Check all service health
curl http://localhost:8000/healthz

# View service status
docker compose ps

# Check resource usage
docker stats
```

## 🗄️ Database Schema

### Core Tables

```sql
-- Main clinic records
clinics (id, npi, name, address, city, state, zip, phone, 
         latitude, longitude, taxonomy[], hbot_score, source_ids, 
         created_at, updated_at)

-- ETL job tracking
etl_jobs (id, job_type, source, status, started_at, completed_at,
          records_processed, records_success, records_failed)

-- Auxiliary data
yelp_reviews (id, clinic_id, yelp_id, rating, review_text, review_date)
google_ratings (id, clinic_id, place_id, rating, user_ratings_total)
crm_sync_log (id, clinic_id, sync_type, crm_id, sync_status, synced_at)
```

### Useful Queries

```sql
-- High-scoring HBOT prospects
SELECT name, city, state, hbot_score 
FROM clinics 
WHERE hbot_score >= 70 
ORDER BY hbot_score DESC;

-- Recent ETL performance
SELECT source, status, records_processed, 
       completed_at - started_at as duration
FROM etl_jobs 
WHERE started_at >= NOW() - INTERVAL '24 hours';
```

## 🔐 Security

### Production Checklist

- [ ] Change all default passwords in `.env`
- [ ] Set `ENVIRONMENT=production`
- [ ] Configure proper domain names
- [ ] Enable TLS certificates via Let's Encrypt
- [ ] Set `API_DASHBOARD=false` in Traefik config
- [ ] Configure firewall rules
- [ ] Set up backup procedures
- [ ] Enable audit logging

### Secrets Management

All sensitive data should be configured via environment variables:

```bash
# Generate secure secrets
openssl rand -hex 32  # For SECRET_KEY
openssl rand -hex 16  # For passwords
```

## 🔄 Data Pipeline

### Ingestion Sources

1. **NPPES NPI Registry** - Weekly bulk CSV downloads
2. **CMS Physician Compare** - Monthly healthcare provider data
3. **State Open Data** - Quarterly licensed facility updates
4. **OpenStreetMap** - Daily healthcare facility data
5. **Yelp Fusion API** - Daily business and review data
6. **Google Places API** - Daily location and rating data
7. **UHMS HBOT Centers** - Quarterly accredited center list
8. **SAMHSA Treatment Locator** - Monthly treatment facility data

### Processing Pipeline

```
Raw Data → Staging Tables → Normalization → Geocoding → 
Entity Resolution → HBOT Scoring → CRM Sync → Dashboard
```

### API Endpoints

```bash
# Trigger ETL job
POST /ingest/{source}

# Get paginated leads
GET /leads?page=1&limit=100&hbot_score_min=70

# Update clinic manually
PUT /leads/{clinic_id}

# Health check
GET /healthz

# Real-time dashboard data
GET /sse/leads  # Server-Sent Events
```

## 🚨 Troubleshooting

### Common Issues

1. **Services won't start**
   ```bash
   # Check logs
   docker compose logs <service-name>
   
   # Check resource usage
   docker system df
   docker system prune -f
   ```

2. **Database connection errors**
   ```bash
   # Verify database is ready
   docker compose exec postgres pg_isready
   
   # Check connection
   docker compose exec api python -c "from app.database import engine; print(engine.execute('SELECT 1').scalar())"
   ```

3. **High memory usage**
   ```bash
   # Monitor resource usage
   docker stats
   
   # Adjust worker concurrency
   WORKER_CONCURRENCY=2 docker compose up -d worker
   ```

4. **ETL job failures**
   ```bash
   # Check worker logs
   docker compose logs worker
   
   # Monitor job status in database
   docker compose exec postgres psql -U cliniclead -c "SELECT * FROM etl_jobs ORDER BY created_at DESC LIMIT 10;"
   ```

### Performance Tuning

```bash
# Scale workers
docker compose up -d --scale worker=3

# Increase database connections
# Edit POSTGRES_* settings in docker-compose.yml

# Monitor with htop
docker compose exec api htop
```

## 📈 Scaling

### Horizontal Scaling

```bash
# Scale workers
docker compose up -d --scale worker=5

# Scale API instances (requires load balancer)
docker compose up -d --scale api=3
```

### Resource Optimization

- **CPU**: 4 cores minimum, 8 cores recommended
- **Memory**: 8GB minimum, 16GB recommended
- **Storage**: 100GB minimum for data persistence
- **Network**: 1Gbps for large dataset downloads

## 🔄 Backup & Recovery

### Database Backup

```bash
# Create backup
docker compose exec postgres pg_dump -U cliniclead cliniclead > backup.sql

# Restore backup
docker compose exec -T postgres psql -U cliniclead cliniclead < backup.sql
```

### Volume Backup

```bash
# Backup all volumes
docker run --rm -v hbot-crm_postgres_data:/source -v $(pwd):/backup alpine tar czf /backup/postgres_backup.tar.gz -C /source .
```

## 📚 Additional Resources

- [FastAPI Documentation](https://fastapi.tiangolo.com/)
- [SuiteCRM API Guide](https://docs.suitecrm.com/developer/api/)
- [Prometheus Monitoring](https://prometheus.io/docs/)
- [Grafana Dashboards](https://grafana.com/docs/)
- [Traefik Configuration](https://doc.traefik.io/traefik/)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make changes with proper tests
4. Submit a pull request

## 📄 License

[Your License Here]

---

**Support**: For issues and questions, please create a GitHub issue or contact the development team.