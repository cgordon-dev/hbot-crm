"""
ClinicLead CRM - Lead Service

Business logic layer for lead management operations.
This service handles lead qualification, scoring, and business rules.
"""

from typing import List, Optional, Dict, Any
from datetime import datetime, timedelta
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, and_, or_

from app.models import Lead, LeadStatus, LeadSource, LeadCreate, LeadUpdate
from app.core.logging import get_logger

logger = get_logger(__name__)


class LeadService:
    """
    Service layer for lead business logic.
    
    Handles lead qualification, scoring algorithms, and complex business rules
    that shouldn't be in the API layer or database models.
    """
    
    @staticmethod
    async def create_lead(
        lead_data: LeadCreate, 
        db: AsyncSession
    ) -> Lead:
        """
        Create a new lead with business logic validation.
        
        Args:
            lead_data: Lead creation data
            db: Database session
            
        Returns:
            Lead: Created lead instance
        """
        # Check for duplicates
        existing_lead = await LeadService.find_duplicate(lead_data.email, lead_data.source, db)
        if existing_lead:
            logger.warning(f"Duplicate lead detected: {lead_data.email} from {lead_data.source.value}")
            # Update existing lead instead of creating duplicate
            return await LeadService.merge_lead_data(existing_lead, lead_data, db)
        
        # Create new lead
        lead = Lead(**lead_data.dict())
        
        # Apply initial scoring
        await LeadService.calculate_lead_score(lead)
        
        # Apply qualification rules
        await LeadService.apply_qualification_rules(lead)
        
        db.add(lead)
        await db.commit()
        await db.refresh(lead)
        
        logger.info(f"Created new lead: {lead.id} ({lead.email})")
        return lead
    
    @staticmethod
    async def find_duplicate(
        email: str, 
        source: LeadSource, 
        db: AsyncSession
    ) -> Optional[Lead]:
        """
        Find duplicate leads by email and source.
        
        Args:
            email: Email address
            source: Lead source
            db: Database session
            
        Returns:
            Optional[Lead]: Existing lead if found
        """
        query = select(Lead).where(
            and_(
                Lead.email == email,
                Lead.source == source
            )
        )
        result = await db.execute(query)
        return result.scalar_one_or_none()
    
    @staticmethod
    async def merge_lead_data(
        existing_lead: Lead, 
        new_data: LeadCreate, 
        db: AsyncSession
    ) -> Lead:
        """
        Merge new lead data with existing lead.
        
        Args:
            existing_lead: Existing lead instance
            new_data: New lead data
            db: Database session
            
        Returns:
            Lead: Updated lead instance
        """
        # Update empty fields with new data
        merge_fields = ['phone', 'company', 'title', 'industry', 'notes']
        
        for field in merge_fields:
            existing_value = getattr(existing_lead, field)
            new_value = getattr(new_data, field, None)
            
            if not existing_value and new_value:
                setattr(existing_lead, field, new_value)
        
        # Merge raw data
        if new_data.raw_data:
            if existing_lead.raw_data:
                existing_lead.raw_data.update(new_data.raw_data)
            else:
                existing_lead.raw_data = new_data.raw_data
        
        # Recalculate score with merged data
        await LeadService.calculate_lead_score(existing_lead)
        await LeadService.apply_qualification_rules(existing_lead)
        
        await db.commit()
        await db.refresh(existing_lead)
        
        logger.info(f"Merged lead data: {existing_lead.id}")
        return existing_lead
    
    @staticmethod
    async def calculate_lead_score(lead: Lead) -> int:
        """
        Calculate lead score based on various factors.
        
        Args:
            lead: Lead instance to score
            
        Returns:
            int: Calculated score (0-100)
        """
        score = 0
        
        # Email domain scoring
        if lead.email:
            domain = lead.email.split('@')[1].lower()
            
            # Business domains get higher scores
            business_domains = ['gmail.com', 'yahoo.com', 'hotmail.com', 'outlook.com']
            if domain not in business_domains:
                score += 20
            else:
                score += 5
        
        # Company information
        if lead.company:
            score += 25
            
            # Bonus for healthcare-related companies
            healthcare_keywords = ['clinic', 'hospital', 'medical', 'health', 'wellness', 'therapy']
            if any(keyword in lead.company.lower() for keyword in healthcare_keywords):
                score += 15
        
        # Title/position
        if lead.title:
            score += 15
            
            # Decision maker titles get bonus
            decision_keywords = ['director', 'manager', 'owner', 'ceo', 'president', 'chief']
            if any(keyword in lead.title.lower() for keyword in decision_keywords):
                score += 20
        
        # Phone number availability
        if lead.phone:
            score += 10
        
        # Industry relevance
        if lead.industry:
            score += 10
            
            # Healthcare industry bonus
            if 'health' in lead.industry.lower():
                score += 15
        
        # Source quality modifier
        source_multipliers = {
            LeadSource.SALESFORCE: 1.2,
            LeadSource.HUBSPOT: 1.1,
            LeadSource.PIPEDRIVE: 1.0,
            LeadSource.API: 0.9,
            LeadSource.CSV: 0.8,
            LeadSource.MANUAL: 1.0,
        }
        
        score = int(score * source_multipliers.get(lead.source, 1.0))
        
        # Cap at 100
        score = min(score, 100)
        
        lead.score = score
        logger.debug(f"Calculated score for lead {lead.id}: {score}")
        
        return score
    
    @staticmethod
    async def apply_qualification_rules(lead: Lead) -> bool:
        """
        Apply business rules to determine if lead is qualified.
        
        Args:
            lead: Lead instance
            
        Returns:
            bool: True if lead is qualified
        """
        qualification_score = 0
        reasons = []
        
        # Score-based qualification
        if lead.score and lead.score >= 70:
            qualification_score += 40
            reasons.append("High lead score")
        elif lead.score and lead.score >= 50:
            qualification_score += 20
            reasons.append("Moderate lead score")
        
        # Company presence
        if lead.company:
            qualification_score += 25
            reasons.append("Has company information")
        
        # Contact information completeness
        if lead.phone:
            qualification_score += 15
            reasons.append("Has phone number")
        
        # Decision maker indicators
        if lead.title:
            decision_keywords = ['director', 'manager', 'owner', 'ceo', 'president', 'chief']
            if any(keyword in lead.title.lower() for keyword in decision_keywords):
                qualification_score += 20
                reasons.append("Decision maker title")
        
        # Qualify if score >= 60
        is_qualified = qualification_score >= 60
        
        lead.is_qualified = is_qualified
        lead.qualification_reason = "; ".join(reasons) if reasons else "Automatic qualification"
        
        logger.debug(f"Lead {lead.id} qualification: {is_qualified} (score: {qualification_score})")
        
        return is_qualified