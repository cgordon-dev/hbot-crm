"""
API Router Configuration

Main API router that aggregates all v1 API endpoints with proper
organization and middleware configuration.
"""

from fastapi import APIRouter

from app.api.v1 import dashboard, health, ingest, leads, etl, nlp, suitecrm, realtime


# Create main API router
api_router = APIRouter()

# Include route modules
api_router.include_router(
    health.router,
    prefix="/health",
    tags=["health"],
)

api_router.include_router(
    leads.router,
    prefix="/leads",
    tags=["leads"],
)

api_router.include_router(
    ingest.router,
    prefix="/ingest",
    tags=["data-ingestion"],
)

api_router.include_router(
    dashboard.router,
    prefix="/dashboard",
    tags=["dashboard"],
)

api_router.include_router(
    etl.router,
    prefix="/etl",
    tags=["etl"],
)

api_router.include_router(
    nlp.router,
    prefix="/nlp",
    tags=["nlp", "text-analysis"],
)

api_router.include_router(
    suitecrm.router,
    prefix="/suitecrm",
    tags=["suitecrm", "integration", "crm"],
)

api_router.include_router(
    realtime.router,
    prefix="/realtime",
    tags=["realtime", "sse", "events"],
)