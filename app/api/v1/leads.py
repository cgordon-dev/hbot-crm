"""
ClinicLead CRM - Lead Management Endpoints

REST API endpoints for lead management including:
- Paginated lead listing with filtering
- Lead creation and updates
- Lead qualification and scoring
- Lead conversion tracking
"""

from typing import List, Optional, Dict, Any
from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, and_, or_
from sqlalchemy.orm import selectinload

from app.core.deps import get_db, get_pagination_params, default_rate_limiter
from app.models import (
    Lead, LeadStatus, LeadSource,
    LeadResponse, LeadListResponse, LeadCreate, LeadUpdate,
    PaginationMeta, StatusResponse, ErrorResponse
)
from app.core.logging import get_logger, log_api_request
from app.core.config import settings

logger = get_logger(__name__)
router = APIRouter()


@router.get("/", response_model=LeadListResponse, tags=["Leads"])
async def get_leads(
    db: AsyncSession = Depends(get_db),
    pagination: Dict[str, int] = Depends(get_pagination_params),
    # Filtering parameters
    status: Optional[LeadStatus] = Query(None, description="Filter by lead status"),
    source: Optional[LeadSource] = Query(None, description="Filter by lead source"),
    is_qualified: Optional[bool] = Query(None, description="Filter by qualification status"),
    min_score: Optional[int] = Query(None, ge=0, le=100, description="Minimum lead score"),
    max_score: Optional[int] = Query(None, ge=0, le=100, description="Maximum lead score"),
    company: Optional[str] = Query(None, description="Filter by company name"),
    created_since: Optional[str] = Query(None, description="Filter by creation date (ISO format)"),
    search: Optional[str] = Query(None, description="Search in name, email, company"),
    # Sorting
    sort_by: str = Query("created_at", description="Sort field"),
    sort_order: str = Query("desc", regex="^(asc|desc)$", description="Sort order"),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadListResponse:
    """
    Get paginated list of leads with filtering and sorting.
    
    Supports comprehensive filtering by status, source, qualification,
    score range, company, and creation date. Includes full-text search
    across name, email, and company fields.
    
    Args:
        db: Database session
        pagination: Pagination parameters
        status: Lead status filter
        source: Lead source filter
        is_qualified: Qualification status filter
        min_score: Minimum score filter
        max_score: Maximum score filter
        company: Company name filter
        created_since: Creation date filter
        search: Full-text search query
        sort_by: Field to sort by
        sort_order: Sort direction (asc/desc)
        
    Returns:
        LeadListResponse: Paginated lead list with metadata
    """
    with log_api_request("GET", "/api/v1/leads", search=search) as log:
        try:
            # Build base query
            query = select(Lead)
            
            # Apply filters
            filters = []
            
            if status:
                filters.append(Lead.status == status)
            
            if source:
                filters.append(Lead.source == source)
                
            if is_qualified is not None:
                filters.append(Lead.is_qualified == is_qualified)
            
            if min_score is not None:
                filters.append(Lead.score >= min_score)
                
            if max_score is not None:
                filters.append(Lead.score <= max_score)
            
            if company:
                filters.append(Lead.company.ilike(f"%{company}%"))
            
            if created_since:
                try:
                    from datetime import datetime
                    since_date = datetime.fromisoformat(created_since.replace('Z', '+00:00'))
                    filters.append(Lead.created_at >= since_date)
                except ValueError:
                    raise HTTPException(
                        status_code=status.HTTP_400_BAD_REQUEST,
                        detail="Invalid date format for created_since. Use ISO format."
                    )
            
            # Full-text search
            if search:
                search_term = f"%{search}%"
                search_filters = or_(
                    func.concat(Lead.first_name, ' ', Lead.last_name).ilike(search_term),
                    Lead.email.ilike(search_term),
                    Lead.company.ilike(search_term),
                )
                filters.append(search_filters)
            
            # Apply all filters
            if filters:
                query = query.where(and_(*filters))
            
            # Get total count for pagination
            count_query = select(func.count()).select_from(query.subquery())
            total_result = await db.execute(count_query)
            total = total_result.scalar() or 0
            
            # Apply sorting
            sort_column = getattr(Lead, sort_by, Lead.created_at)
            if sort_order == "desc":
                query = query.order_by(sort_column.desc())
            else:
                query = query.order_by(sort_column.asc())
            
            # Apply pagination
            query = query.offset(pagination["offset"]).limit(pagination["limit"])
            
            # Execute query
            result = await db.execute(query)
            leads = result.scalars().all()
            
            # Build pagination metadata
            total_pages = (total + pagination["size"] - 1) // pagination["size"]
            meta = PaginationMeta(
                total=total,
                page=pagination["page"],
                size=pagination["size"],
                pages=total_pages,
                has_next=pagination["page"] < total_pages,
                has_prev=pagination["page"] > 1,
            )
            
            # Convert to response models
            lead_responses = [LeadResponse.from_orm(lead) for lead in leads]
            
            log.info(f"Retrieved {len(leads)} leads (total: {total})")
            
            return LeadListResponse(items=lead_responses, meta=meta)
            
        except HTTPException:
            raise
        except Exception as e:
            log.error(f"Failed to retrieve leads: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve leads"
            )


@router.get("/{lead_id}", response_model=LeadResponse, tags=["Leads"])
async def get_lead(
    lead_id: int,
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadResponse:
    """
    Get a specific lead by ID.
    
    Args:
        lead_id: Lead ID
        db: Database session
        
    Returns:
        LeadResponse: Lead details
        
    Raises:
        HTTPException: If lead not found
    """
    with log_api_request("GET", f"/api/v1/leads/{lead_id}") as log:
        try:
            query = select(Lead).where(Lead.id == lead_id)
            result = await db.execute(query)
            lead = result.scalar_one_or_none()
            
            if not lead:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Lead with ID {lead_id} not found"
                )
            
            log.info(f"Retrieved lead {lead_id}")
            return LeadResponse.from_orm(lead)
            
        except HTTPException:
            raise
        except Exception as e:
            log.error(f"Failed to retrieve lead {lead_id}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve lead"
            )


@router.put("/{lead_id}", response_model=LeadResponse, tags=["Leads"])
async def update_lead(
    lead_id: int,
    lead_update: LeadUpdate,
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadResponse:
    """
    Update an existing lead with manual corrections.
    
    Args:
        lead_id: Lead ID to update
        lead_update: Lead update data
        db: Database session
        
    Returns:
        LeadResponse: Updated lead details
        
    Raises:
        HTTPException: If lead not found or update fails
    """
    with log_api_request("PUT", f"/api/v1/leads/{lead_id}") as log:
        try:
            # Get existing lead
            query = select(Lead).where(Lead.id == lead_id)
            result = await db.execute(query)
            lead = result.scalar_one_or_none()
            
            if not lead:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Lead with ID {lead_id} not found"
                )
            
            # Track changes for logging
            changes = []
            update_data = lead_update.dict(exclude_unset=True)
            
            for field, new_value in update_data.items():
                old_value = getattr(lead, field)
                if old_value != new_value:
                    changes.append(f"{field}: {old_value} ’ {new_value}")
                    setattr(lead, field, new_value)
            
            if not changes:
                log.info(f"No changes for lead {lead_id}")
                return LeadResponse.from_orm(lead)
            
            # Update lead
            await db.commit()
            await db.refresh(lead)
            
            # Log changes
            change_summary = "; ".join(changes)
            log.info(f"Updated lead {lead_id}: {change_summary}")
            
            # Add audit note
            from datetime import datetime
            timestamp = datetime.utcnow().isoformat()
            audit_note = f"[{timestamp}] Manual update: {change_summary}"
            if lead.notes:
                lead.notes += f"\n{audit_note}"
            else:
                lead.notes = audit_note
            
            await db.commit()
            
            return LeadResponse.from_orm(lead)
            
        except HTTPException:
            raise
        except Exception as e:
            await db.rollback()
            log.error(f"Failed to update lead {lead_id}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to update lead"
            )


@router.post("/{lead_id}/qualify", response_model=LeadResponse, tags=["Leads"])
async def qualify_lead(
    lead_id: int,
    qualified: bool = Query(..., description="Qualification status"),
    reason: Optional[str] = Query(None, description="Qualification reason"),
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadResponse:
    """
    Update lead qualification status.
    
    Args:
        lead_id: Lead ID
        qualified: New qualification status
        reason: Optional reason for qualification change
        db: Database session
        
    Returns:
        LeadResponse: Updated lead details
    """
    with log_api_request("POST", f"/api/v1/leads/{lead_id}/qualify") as log:
        try:
            # Get existing lead
            query = select(Lead).where(Lead.id == lead_id)
            result = await db.execute(query)
            lead = result.scalar_one_or_none()
            
            if not lead:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Lead with ID {lead_id} not found"
                )
            
            old_status = lead.is_qualified
            lead.is_qualified = qualified
            lead.qualification_reason = reason or f"Manual {'qualification' if qualified else 'disqualification'}"
            
            await db.commit()
            await db.refresh(lead)
            
            status_change = "qualified" if qualified else "disqualified"
            log.info(f"Lead {lead_id} {status_change} (was: {old_status})")
            
            return LeadResponse.from_orm(lead)
            
        except HTTPException:
            raise
        except Exception as e:
            await db.rollback()
            log.error(f"Failed to qualify lead {lead_id}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to update lead qualification"
            )


@router.post("/{lead_id}/score", response_model=LeadResponse, tags=["Leads"])
async def update_lead_score(
    lead_id: int,
    new_score: int = Query(..., ge=0, le=100, description="New lead score"),
    reason: Optional[str] = Query(None, description="Reason for score change"),
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadResponse:
    """
    Update lead score with automatic qualification logic.
    
    Args:
        lead_id: Lead ID
        new_score: New score (0-100)
        reason: Optional reason for score change
        db: Database session
        
    Returns:
        LeadResponse: Updated lead details
    """
    with log_api_request("POST", f"/api/v1/leads/{lead_id}/score") as log:
        try:
            # Get existing lead
            query = select(Lead).where(Lead.id == lead_id)
            result = await db.execute(query)
            lead = result.scalar_one_or_none()
            
            if not lead:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Lead with ID {lead_id} not found"
                )
            
            old_score = lead.score
            lead.update_score(new_score, reason)
            
            await db.commit()
            await db.refresh(lead)
            
            log.info(f"Updated lead {lead_id} score: {old_score} ’ {new_score}")
            
            return LeadResponse.from_orm(lead)
            
        except ValueError as e:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(e)
            )
        except HTTPException:
            raise
        except Exception as e:
            await db.rollback()
            log.error(f"Failed to update lead {lead_id} score: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to update lead score"
            )


@router.post("/{lead_id}/contact", response_model=LeadResponse, tags=["Leads"])
async def mark_lead_contacted(
    lead_id: int,
    contact_type: str = Query("email", description="Type of contact"),
    notes: Optional[str] = Query(None, description="Contact notes"),
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadResponse:
    """
    Mark lead as contacted.
    
    Args:
        lead_id: Lead ID
        contact_type: Type of contact (email, phone, etc.)
        notes: Optional contact notes
        db: Database session
        
    Returns:
        LeadResponse: Updated lead details
    """
    with log_api_request("POST", f"/api/v1/leads/{lead_id}/contact") as log:
        try:
            # Get existing lead
            query = select(Lead).where(Lead.id == lead_id)
            result = await db.execute(query)
            lead = result.scalar_one_or_none()
            
            if not lead:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Lead with ID {lead_id} not found"
                )
            
            lead.mark_contacted(contact_type, notes)
            
            await db.commit()
            await db.refresh(lead)
            
            log.info(f"Marked lead {lead_id} as contacted via {contact_type}")
            
            return LeadResponse.from_orm(lead)
            
        except HTTPException:
            raise
        except Exception as e:
            await db.rollback()
            log.error(f"Failed to mark lead {lead_id} as contacted: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to update lead contact status"
            )


@router.post("/{lead_id}/convert", response_model=LeadResponse, tags=["Leads"])
async def convert_lead(
    lead_id: int,
    conversion_notes: Optional[str] = Query(None, description="Conversion notes"),
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> LeadResponse:
    """
    Mark lead as converted.
    
    Args:
        lead_id: Lead ID
        conversion_notes: Optional conversion notes
        db: Database session
        
    Returns:
        LeadResponse: Updated lead details
    """
    with log_api_request("POST", f"/api/v1/leads/{lead_id}/convert") as log:
        try:
            # Get existing lead
            query = select(Lead).where(Lead.id == lead_id)
            result = await db.execute(query)
            lead = result.scalar_one_or_none()
            
            if not lead:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"Lead with ID {lead_id} not found"
                )
            
            if lead.status == LeadStatus.CONVERTED:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Lead is already converted"
                )
            
            lead.convert(conversion_notes)
            
            await db.commit()
            await db.refresh(lead)
            
            log.info(f"Converted lead {lead_id}")
            
            return LeadResponse.from_orm(lead)
            
        except HTTPException:
            raise
        except Exception as e:
            await db.rollback()
            log.error(f"Failed to convert lead {lead_id}: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to convert lead"
            )


@router.get("/stats/summary", tags=["Leads"])
async def get_lead_stats(
    db: AsyncSession = Depends(get_db),
    _rate_limit: bool = Depends(default_rate_limiter),
) -> Dict[str, Any]:
    """
    Get lead statistics summary.
    
    Returns:
        Dict: Lead statistics including counts, conversion rates, etc.
    """
    with log_api_request("GET", "/api/v1/leads/stats/summary") as log:
        try:
            # Get total counts by status
            status_query = select(
                Lead.status,
                func.count(Lead.id).label('count')
            ).group_by(Lead.status)
            
            status_result = await db.execute(status_query)
            status_counts = {row.status.value: row.count for row in status_result}
            
            # Get qualified count
            qualified_query = select(func.count(Lead.id)).where(Lead.is_qualified == True)
            qualified_result = await db.execute(qualified_query)
            qualified_count = qualified_result.scalar() or 0
            
            # Get conversion rate
            total_query = select(func.count(Lead.id))
            total_result = await db.execute(total_query)
            total_count = total_result.scalar() or 0
            
            converted_count = status_counts.get('converted', 0)
            conversion_rate = (converted_count / total_count * 100) if total_count > 0 else 0.0
            
            # Get average score
            avg_score_query = select(func.avg(Lead.score)).where(Lead.score.isnot(None))
            avg_score_result = await db.execute(avg_score_query)
            avg_score = avg_score_result.scalar() or 0.0
            
            stats = {
                'total_leads': total_count,
                'qualified_leads': qualified_count,
                'conversion_rate': round(conversion_rate, 2),
                'average_score': round(float(avg_score), 2),
                'status_distribution': status_counts,
            }
            
            log.info("Retrieved lead statistics")
            return stats
            
        except Exception as e:
            log.error(f"Failed to retrieve lead stats: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Failed to retrieve lead statistics"
            )