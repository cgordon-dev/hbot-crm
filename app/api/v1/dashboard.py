"""
ClinicLead CRM - Dashboard Endpoints

Dashboard data endpoints and web interface for sales analytics and lead management.
Provides both REST API endpoints and HTML dashboard interface with HTMX.
"""

from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
from fastapi import APIRouter, Depends, Request, Query, status, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, and_, desc
from sse_starlette.sse import EventSourceResponse

from app.core.deps import get_db, default_rate_limiter
from app.models import (
    Lead, LeadStatus, LeadSource, DashboardData, LeadMetrics, 
    LeadResponse, ETLJobResponse, SSEMessage, LeadUpdateEvent
)
from app.core.config import settings
from app.core.logging import get_logger, log_api_request
from app.services.etl_service import ETLService

logger = get_logger(__name__)
router = APIRouter()

# Initialize templates (will be configured in main.py)
templates = Jinja2Templates(directory="app/templates")
etl_service = ETLService()


@router.get("/data", response_model=DashboardData, tags=["Dashboard"])
async def get_dashboard_data(
    db: AsyncSession = Depends(get_db),
    days: int = Query(30, ge=1, le=365, description="Number of days for metrics"),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> DashboardData:
    """
    Get dashboard data including metrics, recent leads, and ETL jobs.
    
    Args:
        db: Database session
        days: Number of days to analyze for metrics
        
    Returns:
        DashboardData: Complete dashboard data
    """
    with log_api_request("GET", "/api/v1/dashboard/data") as log:
        try:
            # Get lead metrics
            metrics = await _get_lead_metrics(db, days)
            
            # Get recent leads (last 10)
            recent_leads_query = select(Lead).order_by(desc(Lead.created_at)).limit(10)
            recent_leads_result = await db.execute(recent_leads_query)
            recent_leads = [
                LeadResponse.from_orm(lead) 
                for lead in recent_leads_result.scalars().all()
            ]
            
            # Get recent ETL jobs
            etl_jobs = await etl_service.get_jobs(db, limit=5)
            
            # Generate alerts based on metrics and system status
            alerts = await _generate_alerts(db, metrics)
            
            dashboard_data = DashboardData(
                metrics=metrics,
                recent_leads=recent_leads,
                etl_jobs=etl_jobs,
                alerts=alerts,
            )
            
            log.info(f"Retrieved dashboard data with {len(recent_leads)} recent leads")
            return dashboard_data
            
        except Exception as e:
            log.error(f"Failed to retrieve dashboard data: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve dashboard data"
            )


@router.get("/", response_class=HTMLResponse, tags=["Dashboard"])
async def dashboard_home(
    request: Request,
    db: AsyncSession = Depends(get_db),
) -> HTMLResponse:
    """
    Main dashboard HTML interface.
    
    Args:
        request: FastAPI request object
        db: Database session
        
    Returns:
        HTMLResponse: Dashboard HTML page
    """
    try:
        # Get dashboard data
        dashboard_data = await get_dashboard_data(db)
        
        return templates.TemplateResponse(
            "dashboard/index.html",
            {
                "request": request,
                "dashboard_data": dashboard_data,
                "app_name": settings.APP_NAME,
                "version": settings.VERSION,
            }
        )
        
    except Exception as e:
        logger.error(f"Failed to render dashboard: {e}", exc_info=True)
        return templates.TemplateResponse(
            "error.html",
            {
                "request": request,
                "error": "Failed to load dashboard",
                "details": str(e) if settings.DEBUG else None,
            },
            status_code=500,
        )


@router.get("/leads", response_class=HTMLResponse, tags=["Dashboard"])
async def dashboard_leads(
    request: Request,
    db: AsyncSession = Depends(get_db),
    page: int = Query(1, ge=1),
    status_filter: Optional[LeadStatus] = Query(None, alias="status"),
    source_filter: Optional[LeadSource] = Query(None, alias="source"),
) -> HTMLResponse:
    """
    Leads management page with HTMX integration.
    
    Args:
        request: FastAPI request object
        db: Database session
        page: Page number for pagination
        status_filter: Optional status filter
        source_filter: Optional source filter
        
    Returns:
        HTMLResponse: Leads page HTML
    """
    try:
        # Import leads endpoint to get data
        from app.api.v1.leads import get_leads
        from app.core.deps import get_pagination_params
        
        # Build pagination params
        pagination = {"page": page, "size": 20, "offset": (page - 1) * 20, "limit": 20}
        
        # Get leads data (this would need to be adapted for the template)
        # For now, get basic leads list
        query = select(Lead).order_by(desc(Lead.created_at))
        
        if status_filter:
            query = query.where(Lead.status == status_filter)
        if source_filter:
            query = query.where(Lead.source == source_filter)
        
        query = query.offset(pagination["offset"]).limit(pagination["limit"])
        result = await db.execute(query)
        leads = result.scalars().all()
        
        # Get total count
        count_query = select(func.count(Lead.id))
        if status_filter:
            count_query = count_query.where(Lead.status == status_filter)
        if source_filter:
            count_query = count_query.where(Lead.source == source_filter)
        
        total_result = await db.execute(count_query)
        total = total_result.scalar() or 0
        
        return templates.TemplateResponse(
            "dashboard/leads.html",
            {
                "request": request,
                "leads": leads,
                "total": total,
                "page": page,
                "status_filter": status_filter,
                "source_filter": source_filter,
                "lead_statuses": list(LeadStatus),
                "lead_sources": list(LeadSource),
            }
        )
        
    except Exception as e:
        logger.error(f"Failed to render leads page: {e}", exc_info=True)
        return templates.TemplateResponse(
            "error.html",
            {
                "request": request,
                "error": "Failed to load leads page",
                "details": str(e) if settings.DEBUG else None,
            },
            status_code=500,
        )


@router.get("/analytics", response_class=HTMLResponse, tags=["Dashboard"])
async def dashboard_analytics(
    request: Request,
    db: AsyncSession = Depends(get_db),
    days: int = Query(30, ge=1, le=365),
) -> HTMLResponse:
    """
    Analytics and reporting page.
    
    Args:
        request: FastAPI request object
        db: Database session
        days: Number of days for analytics
        
    Returns:
        HTMLResponse: Analytics page HTML
    """
    try:
        # Get detailed analytics data
        metrics = await _get_lead_metrics(db, days)
        
        # Get trend data for charts
        trend_data = await _get_trend_data(db, days)
        
        return templates.TemplateResponse(
            "dashboard/analytics.html",
            {
                "request": request,
                "metrics": metrics,
                "trend_data": trend_data,
                "days": days,
            }
        )
        
    except Exception as e:
        logger.error(f"Failed to render analytics page: {e}", exc_info=True)
        return templates.TemplateResponse(
            "error.html",
            {
                "request": request,
                "error": "Failed to load analytics page",
                "details": str(e) if settings.DEBUG else None,
            },
            status_code=500,
        )


@router.get("/sse/leads", tags=["Dashboard"])
async def leads_sse_stream(
    db: AsyncSession = Depends(get_db),
) -> EventSourceResponse:
    """
    Server-Sent Events stream for real-time lead updates.
    
    Args:
        db: Database session
        
    Returns:
        EventSourceResponse: SSE stream
    """
    async def event_generator():
        """Generate SSE events for lead updates."""
        try:
            # This would typically connect to a message queue or database change stream
            # For now, implement basic polling mechanism
            
            last_check = datetime.utcnow()
            
            while True:
                # Check for new leads since last check
                new_leads_query = select(Lead).where(
                    Lead.created_at > last_check
                ).order_by(Lead.created_at)
                
                result = await db.execute(new_leads_query)
                new_leads = result.scalars().all()
                
                for lead in new_leads:
                    event_data = LeadUpdateEvent(
                        event="lead_created",
                        data={
                            "id": lead.id,
                            "name": lead.full_name,
                            "email": lead.email,
                            "company": lead.company,
                            "source": lead.source.value,
                            "status": lead.status.value,
                            "created_at": lead.created_at.isoformat(),
                        }
                    )
                    
                    yield {
                        "event": event_data.event,
                        "data": event_data.json(),
                        "id": str(lead.id),
                    }
                
                last_check = datetime.utcnow()
                
                # Send heartbeat every 30 seconds
                yield {
                    "event": "heartbeat",
                    "data": '{"timestamp": "' + datetime.utcnow().isoformat() + '"}',
                }
                
                # Wait before next check
                import asyncio
                await asyncio.sleep(30)
                
        except Exception as e:
            logger.error(f"SSE stream error: {e}", exc_info=True)
            yield {
                "event": "error",
                "data": f'{{"error": "{str(e)}"}}',
            }
    
    return EventSourceResponse(event_generator())


async def _get_lead_metrics(db: AsyncSession, days: int) -> LeadMetrics:
    """
    Calculate lead metrics for dashboard.
    
    Args:
        db: Database session
        days: Number of days to analyze
        
    Returns:
        LeadMetrics: Calculated metrics
    """
    since_date = datetime.utcnow() - timedelta(days=days)
    today = datetime.utcnow().date()
    week_ago = datetime.utcnow() - timedelta(days=7)
    
    # Total leads
    total_query = select(func.count(Lead.id))
    total_result = await db.execute(total_query)
    total_leads = total_result.scalar() or 0
    
    # Qualified leads
    qualified_query = select(func.count(Lead.id)).where(Lead.is_qualified == True)
    qualified_result = await db.execute(qualified_query)
    qualified_leads = qualified_result.scalar() or 0
    
    # New leads today
    today_query = select(func.count(Lead.id)).where(
        func.date(Lead.created_at) == today
    )
    today_result = await db.execute(today_query)
    new_leads_today = today_result.scalar() or 0
    
    # New leads this week
    week_query = select(func.count(Lead.id)).where(
        Lead.created_at >= week_ago
    )
    week_result = await db.execute(week_query)
    new_leads_week = week_result.scalar() or 0
    
    # Conversion rate
    converted_query = select(func.count(Lead.id)).where(
        Lead.status == LeadStatus.CONVERTED
    )
    converted_result = await db.execute(converted_query)
    converted_leads = converted_result.scalar() or 0
    
    conversion_rate = (converted_leads / total_leads * 100) if total_leads > 0 else 0.0
    
    # Average lead score
    avg_score_query = select(func.avg(Lead.score)).where(Lead.score.isnot(None))
    avg_score_result = await db.execute(avg_score_query)
    avg_lead_score = float(avg_score_result.scalar() or 0.0)
    
    # Top sources
    sources_query = select(
        Lead.source,
        func.count(Lead.id).label('count')
    ).group_by(Lead.source).order_by(desc('count')).limit(5)
    
    sources_result = await db.execute(sources_query)
    top_sources = [
        {"source": row.source.value, "count": row.count}
        for row in sources_result
    ]
    
    # Status distribution
    status_query = select(
        Lead.status,
        func.count(Lead.id).label('count')
    ).group_by(Lead.status)
    
    status_result = await db.execute(status_query)
    status_distribution = {
        row.status.value: row.count
        for row in status_result
    }
    
    return LeadMetrics(
        total_leads=total_leads,
        qualified_leads=qualified_leads,
        new_leads_today=new_leads_today,
        new_leads_week=new_leads_week,
        conversion_rate=round(conversion_rate, 2),
        avg_lead_score=round(avg_lead_score, 2),
        top_sources=top_sources,
        status_distribution=status_distribution,
    )


async def _get_trend_data(db: AsyncSession, days: int) -> Dict[str, Any]:
    """
    Get trend data for analytics charts.
    
    Args:
        db: Database session
        days: Number of days to analyze
        
    Returns:
        Dict: Trend data for charts
    """
    # This would typically generate time series data
    # For now, return mock trend data
    return {
        "daily_leads": [],
        "conversion_funnel": [],
        "source_performance": [],
    }


async def _generate_alerts(db: AsyncSession, metrics: LeadMetrics) -> List[Dict[str, Any]]:
    """
    Generate system alerts based on metrics and conditions.
    
    Args:
        db: Database session
        metrics: Lead metrics
        
    Returns:
        List[Dict]: List of alerts
    """
    alerts = []
    
    # Low conversion rate alert
    if metrics.conversion_rate > 0 and metrics.conversion_rate < 5.0:
        alerts.append({
            "type": "warning",
            "title": "Low Conversion Rate",
            "message": f"Current conversion rate is {metrics.conversion_rate}%. Consider reviewing lead quality.",
            "action": "Review lead qualification criteria",
        })
    
    # No new leads today
    if metrics.new_leads_today == 0:
        alerts.append({
            "type": "info",
            "title": "No New Leads Today",
            "message": "No new leads have been created today. Check data ingestion processes.",
            "action": "Review ETL jobs and data sources",
        })
    
    # High number of unqualified leads
    unqualified = metrics.total_leads - metrics.qualified_leads
    if unqualified > 0 and (unqualified / metrics.total_leads) > 0.7:
        alerts.append({
            "type": "warning",
            "title": "High Unqualified Lead Ratio",
            "message": f"{unqualified} leads are unqualified. Consider improving lead scoring.",
            "action": "Review and update lead scoring criteria",
        })
    
    return alerts