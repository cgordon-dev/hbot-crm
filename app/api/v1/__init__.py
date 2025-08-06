"""
ClinicLead CRM - API v1 Package

Version 1 of the ClinicLead CRM API with all endpoints organized by functionality.
"""

from fastapi import APIRouter

from . import health, leads, ingest, dashboard

# Create v1 API router
api_router = APIRouter()

# Include all endpoint routers with appropriate prefixes and tags
api_router.include_router(
    health.router,
    tags=["Health"]
)

api_router.include_router(
    leads.router,
    prefix="/leads",
    tags=["Leads"]
)

api_router.include_router(
    ingest.router,
    prefix="/ingest",
    tags=["Data Ingestion"]
)

api_router.include_router(
    dashboard.router,
    prefix="/dashboard",
    tags=["Dashboard"]
)

__all__ = ["api_router"]