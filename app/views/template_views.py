"""
Template Views for ClinicLead CRM

FastAPI route handlers for rendering Jinja2 templates with proper context data,
authentication, and SEO optimization. Provides server-side rendering for
dashboard, leads, and other application pages.
"""

from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, desc, asc
from sqlalchemy.orm import selectinload

from app.core.deps import get_db_session, get_current_user
from app.core.config import settings
from app.models.lead import Lead
from app.models.clinic import Clinic
from app.core.logging import get_logger

logger = get_logger(__name__)

# Initialize Jinja2 templates
templates = Jinja2Templates(directory="app/templates")

# Create router
router = APIRouter()

class TemplateContext:
    """Helper class for building template contexts"""
    
    def __init__(self, request: Request, current_user: Optional[Dict] = None):
        self.request = request
        self.current_user = current_user
        
    def base_context(self, **kwargs) -> Dict[str, Any]:
        """Build base context for all templates"""
        return {
            "request": self.request,
            "current_user": self.current_user,
            "current_year": datetime.now().year,
            "version": settings.VERSION,
            "environment": settings.ENVIRONMENT,
            "last_updated": datetime.now().isoformat(),
            **kwargs
        }

def get_template_context(request: Request, current_user: Optional[Dict] = None):
    """Dependency for getting template context helper"""
    return TemplateContext(request, current_user)

@router.get("/", response_class=HTMLResponse)
async def dashboard(
    request: Request,
    db: AsyncSession = Depends(get_db_session),
    current_user: Optional[Dict] = Depends(get_current_user),
    context: TemplateContext = Depends(get_template_context)
):
    """Dashboard homepage with key metrics and charts"""
    try:
        # Calculate date ranges
        today = datetime.now().date()
        week_ago = today - timedelta(days=7)
        month_ago = today - timedelta(days=30)
        
        # Fetch key metrics
        total_leads_query = select(func.count(Lead.id))
        total_leads = await db.scalar(total_leads_query)
        
        # HBOT qualified leads (score >= 60)
        hbot_qualified_query = select(func.count(Lead.id)).where(Lead.hbot_score >= 60)
        hbot_qualified = await db.scalar(hbot_qualified_query)
        
        # Calculate conversion rate (qualified / total)
        conversion_rate = (hbot_qualified / total_leads * 100) if total_leads > 0 else 0
        
        # Pipeline value (example calculation)
        pipeline_value = hbot_qualified * 50000  # $50k average deal size
        
        # Week-over-week changes (simplified calculation)
        # In a real implementation, you'd calculate actual changes
        leads_change = 12.5  # +12.5%
        hbot_change = 8.3    # +8.3%
        conversion_change = -2.1  # -2.1%
        pipeline_change = 15.7    # +15.7%
        
        # Prepare metrics for template
        metrics = {
            "total_leads": total_leads or 0,
            "hbot_qualified": hbot_qualified or 0,
            "conversion_rate": conversion_rate,
            "pipeline_value": pipeline_value,
            "leads_change": leads_change,
            "hbot_change": hbot_change,
            "conversion_change": conversion_change,
            "pipeline_change": pipeline_change
        }
        
        # Prepare chart data (mock data for now)
        chart_data = {
            "lead_scoring": {
                "labels": ["Week 1", "Week 2", "Week 3", "Week 4"],
                "totalLeads": [150, 175, 200, 225],
                "hbotQualified": [75, 88, 105, 120],
                "highScore": [25, 30, 40, 45]
            },
            "hbot_distribution": {
                "labels": ["High (80-100)", "Medium (60-79)", "Low (40-59)", "Very Low (0-39)"],
                "values": [45, 75, 60, 45]
            },
            "geographic": {
                "labels": ["CA", "TX", "FL", "NY", "IL"],
                "totalLeads": [85, 65, 45, 38, 32],
                "hbotQualified": [52, 38, 28, 22, 18]
            }
        }
        
        # Set breadcrumbs
        breadcrumbs = [{"title": "Dashboard", "url": None}]
        
        return templates.TemplateResponse(
            "dashboard/index.html",
            context.base_context(
                metrics=metrics,
                chart_data=chart_data,
                breadcrumbs=breadcrumbs
            )
        )
        
    except Exception as e:
        logger.error(f"Error loading dashboard: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Error loading dashboard")

@router.get("/leads", response_class=HTMLResponse)
async def leads_list(
    request: Request,
    page: int = 1,
    search: Optional[str] = None,
    hbot_score: Optional[str] = None,
    status: Optional[str] = None,
    state: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    crm_status: Optional[str] = None,
    specialty: Optional[str] = None,
    clinic_size: Optional[str] = None,
    sort: str = "created_desc",
    view: str = "grid",
    db: AsyncSession = Depends(get_db_session),
    current_user: Optional[Dict] = Depends(get_current_user),
    context: TemplateContext = Depends(get_template_context)
):
    """Leads list page with filtering and pagination"""
    try:
        # Build query
        query = select(Lead)
        
        # Apply filters
        if search:
            query = query.where(
                Lead.clinic_name.ilike(f"%{search}%") |
                Lead.contact_email.ilike(f"%{search}%") |
                Lead.primary_contact.ilike(f"%{search}%")
            )
            
        if hbot_score:
            if hbot_score == "high":
                query = query.where(Lead.hbot_score >= 80)
            elif hbot_score == "medium":
                query = query.where(Lead.hbot_score.between(60, 79))
            elif hbot_score == "low":
                query = query.where(Lead.hbot_score.between(40, 59))
            elif hbot_score == "very-low":
                query = query.where(Lead.hbot_score < 40)
        
        if status:
            query = query.where(Lead.status == status)
            
        if state:
            query = query.where(Lead.state == state)
            
        if date_from:
            try:
                from_date = datetime.strptime(date_from, "%Y-%m-%d").date()
                query = query.where(Lead.created_at >= from_date)
            except ValueError:
                pass
                
        if date_to:
            try:
                to_date = datetime.strptime(date_to, "%Y-%m-%d").date()
                query = query.where(Lead.created_at <= to_date)
            except ValueError:
                pass
                
        if crm_status:
            query = query.where(Lead.crm_sync_status == crm_status)
        
        # Apply sorting
        if sort == "created_desc":
            query = query.order_by(desc(Lead.created_at))
        elif sort == "created_asc":
            query = query.order_by(asc(Lead.created_at))
        elif sort == "score_desc":
            query = query.order_by(desc(Lead.hbot_score))
        elif sort == "score_asc":
            query = query.order_by(asc(Lead.hbot_score))
        elif sort == "name_asc":
            query = query.order_by(asc(Lead.clinic_name))
        elif sort == "name_desc":
            query = query.order_by(desc(Lead.clinic_name))
        
        # Get total count for pagination
        count_query = select(func.count()).select_from(query.subquery())
        total_count = await db.scalar(count_query)
        
        # Apply pagination
        per_page = 20
        offset = (page - 1) * per_page
        query = query.offset(offset).limit(per_page)
        
        # Execute query
        result = await db.execute(query)
        leads = result.scalars().all()
        
        # Build pagination info
        total_pages = (total_count + per_page - 1) // per_page
        pagination = {
            "page": page,
            "per_page": per_page,
            "total": total_count,
            "pages": total_pages,
            "has_prev": page > 1,
            "has_next": page < total_pages,
            "prev_num": page - 1 if page > 1 else None,
            "next_num": page + 1 if page < total_pages else None,
            "start_index": offset + 1,
            "end_index": min(offset + per_page, total_count),
            "iter_pages": lambda: range(max(1, page - 2), min(total_pages + 1, page + 3))
        }
        
        # Prepare filters for template
        filters = {
            "search": search,
            "hbot_score": hbot_score,
            "status": status,
            "state": state,
            "date_from": date_from,
            "date_to": date_to,
            "crm_status": crm_status,
            "specialty": specialty,
            "clinic_size": clinic_size
        }
        
        # Mock data for dropdowns
        available_states = [
            {"code": "CA", "name": "California", "count": 85},
            {"code": "TX", "name": "Texas", "count": 65},
            {"code": "FL", "name": "Florida", "count": 45},
            {"code": "NY", "name": "New York", "count": 38},
            {"code": "IL", "name": "Illinois", "count": 32}
        ]
        
        available_specialties = [
            {"code": "internal", "name": "Internal Medicine"},
            {"code": "family", "name": "Family Medicine"},
            {"code": "cardiology", "name": "Cardiology"},
            {"code": "orthopedic", "name": "Orthopedic Surgery"},
            {"code": "wound", "name": "Wound Care"}
        ]
        
        # Set breadcrumbs
        breadcrumbs = [
            {"title": "Dashboard", "url": "/dashboard"},
            {"title": "Leads", "url": None}
        ]
        
        return templates.TemplateResponse(
            "leads/list.html",
            context.base_context(
                leads=leads,
                pagination=pagination,
                filters=filters,
                available_states=available_states,
                available_specialties=available_specialties,
                sort=sort,
                view_type=view,
                breadcrumbs=breadcrumbs
            )
        )
        
    except Exception as e:
        logger.error(f"Error loading leads list: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Error loading leads")

@router.get("/leads/{lead_id}", response_class=HTMLResponse)
async def lead_detail(
    lead_id: int,
    request: Request,
    db: AsyncSession = Depends(get_db_session),
    current_user: Optional[Dict] = Depends(get_current_user),
    context: TemplateContext = Depends(get_template_context)
):
    """Lead detail page"""
    try:
        # Fetch lead with related data
        query = select(Lead).where(Lead.id == lead_id)
        result = await db.execute(query)
        lead = result.scalar_one_or_none()
        
        if not lead:
            raise HTTPException(status_code=404, detail="Lead not found")
        
        # Set breadcrumbs
        breadcrumbs = [
            {"title": "Dashboard", "url": "/dashboard"},
            {"title": "Leads", "url": "/leads"},
            {"title": lead.clinic_name or f"Lead #{lead.id}", "url": None}
        ]
        
        return templates.TemplateResponse(
            "leads/detail.html",
            context.base_context(
                lead=lead,
                breadcrumbs=breadcrumbs
            )
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error loading lead detail: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Error loading lead")

@router.get("/analytics", response_class=HTMLResponse)
async def analytics(
    request: Request,
    db: AsyncSession = Depends(get_db_session),
    current_user: Optional[Dict] = Depends(get_current_user),
    context: TemplateContext = Depends(get_template_context)
):
    """Analytics page with detailed charts and metrics"""
    try:
        # Set breadcrumbs
        breadcrumbs = [
            {"title": "Dashboard", "url": "/dashboard"},
            {"title": "Analytics", "url": None}
        ]
        
        return templates.TemplateResponse(
            "analytics/index.html",
            context.base_context(
                breadcrumbs=breadcrumbs
            )
        )
        
    except Exception as e:
        logger.error(f"Error loading analytics: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Error loading analytics")

@router.get("/reports", response_class=HTMLResponse)
async def reports(
    request: Request,
    db: AsyncSession = Depends(get_db_session),
    current_user: Optional[Dict] = Depends(get_current_user),
    context: TemplateContext = Depends(get_template_context)
):
    """Reports page"""
    try:
        # Set breadcrumbs
        breadcrumbs = [
            {"title": "Dashboard", "url": "/dashboard"},
            {"title": "Reports", "url": None}
        ]
        
        return templates.TemplateResponse(
            "reports/index.html",
            context.base_context(
                breadcrumbs=breadcrumbs
            )
        )
        
    except Exception as e:
        logger.error(f"Error loading reports: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Error loading reports")

@router.get("/realtime/demo", response_class=HTMLResponse)
async def realtime_demo(
    request: Request,
    current_user: Optional[Dict] = Depends(get_current_user),
    context: TemplateContext = Depends(get_template_context)
):
    """Real-time events demo page"""
    try:
        # Set breadcrumbs
        breadcrumbs = [
            {"title": "Dashboard", "url": "/dashboard"},
            {"title": "Real-time Demo", "url": None}
        ]
        
        return templates.TemplateResponse(
            "realtime/demo.html",
            context.base_context(
                breadcrumbs=breadcrumbs
            )
        )
        
    except Exception as e:
        logger.error(f"Error loading real-time demo: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Error loading real-time demo")

# Template utility functions
def format_currency(amount: float, currency: str = "USD") -> str:
    """Format currency for templates"""
    return f"${amount:,.2f}"

def format_percentage(value: float, decimal_places: int = 1) -> str:
    """Format percentage for templates"""
    return f"{value:.{decimal_places}f}%"

def format_date(date: datetime, format_str: str = "%m/%d/%Y") -> str:
    """Format date for templates"""
    return date.strftime(format_str) if date else ""

def format_relative_time(date: datetime) -> str:
    """Format relative time (e.g., '2 hours ago')"""
    if not date:
        return ""
        
    now = datetime.now()
    delta = now - date
    
    if delta.days > 0:
        return f"{delta.days} day{'s' if delta.days != 1 else ''} ago"
    elif delta.seconds > 3600:
        hours = delta.seconds // 3600
        return f"{hours} hour{'s' if hours != 1 else ''} ago"
    elif delta.seconds > 60:
        minutes = delta.seconds // 60
        return f"{minutes} minute{'s' if minutes != 1 else ''} ago"
    else:
        return "Just now"

# Register template functions
templates.env.globals.update({
    "format_currency": format_currency,
    "format_percentage": format_percentage,
    "format_date": format_date,
    "format_relative_time": format_relative_time,
    "urlencode": urlencode
})