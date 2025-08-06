"""
SuiteCRM Lead Management Integration

Specialized lead management with HBOT scoring integration, automatic 
assignment, status progression, activity tracking, and conversion analytics.
"""

from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple
from enum import Enum

import structlog
from sqlalchemy import select, and_, or_, desc
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import async_session_maker
from app.models.clinic import Clinic  
from app.models.sync import CRMSyncLog, SyncStatus, SyncType, LeadScore
from .client import SuiteCRMClient
from .config import SuiteCRMConfig
from .mappings import ClinicToSuiteCRMMapper, DataTransformationRules
from .sync_engine import SyncResult

logger = structlog.get_logger(__name__)


class LeadTier(str, Enum):
    """Lead tier classifications based on HBOT score."""
    PLATINUM = "platinum"  # 90-100
    GOLD = "gold"         # 80-89
    SILVER = "silver"     # 60-79
    BRONZE = "bronze"     # 40-59
    BASIC = "basic"       # 0-39


class LeadStatus(str, Enum):
    """SuiteCRM lead status values."""
    NEW = "New"
    ASSIGNED = "Assigned"
    CONTACTED = "Contacted"
    QUALIFIED = "Qualified"
    IN_PROCESS = "In Process"
    CONVERTED = "Converted"
    DEAD = "Dead"


class ConversionProbability(str, Enum):
    """Lead conversion probability categories."""
    VERY_HIGH = "Very High"  # 90%+
    HIGH = "High"           # 70-89%
    MEDIUM = "Medium"       # 40-69%
    LOW = "Low"            # 20-39%
    VERY_LOW = "Very Low"  # <20%


class SuiteCRMLeadManager:
    """
    Specialized lead management for SuiteCRM integration.
    
    Features:
    - HBOT score-based lead scoring and tiering
    - Automatic lead assignment based on score and territory
    - Lead status progression and workflow automation
    - Activity creation and follow-up scheduling
    - Conversion tracking and analytics
    - Duplicate detection and merging
    """
    
    def __init__(self, config: SuiteCRMConfig, client: SuiteCRMClient):
        self.config = config
        self.client = client
        self.mapper = ClinicToSuiteCRMMapper(config)
        self.transform = DataTransformationRules()
        
    # Lead Creation and Updates
    
    async def create_lead_from_clinic(
        self,
        clinic: Clinic,
        lead_score: Optional[LeadScore] = None,
        assigned_user_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Create a new lead in SuiteCRM from ClinicLead clinic.
        
        Args:
            clinic: ClinicLead clinic instance
            lead_score: Associated HBOT lead score
            assigned_user_id: SuiteCRM user ID for assignment
            
        Returns:
            Created lead data from SuiteCRM
        """
        try:
            # Map clinic to lead data
            lead_data = self.mapper.map_clinic_to_lead(clinic, lead_score)
            
            # Add HBOT-specific enhancements
            self._enhance_lead_with_hbot_data(lead_data, lead_score)
            
            # Set assignment if provided
            if assigned_user_id:
                lead_data["assigned_user_id"] = assigned_user_id
            else:
                # Auto-assign based on score and rules
                auto_assigned_user = await self._get_auto_assignment(lead_score, clinic)
                if auto_assigned_user:
                    lead_data["assigned_user_id"] = auto_assigned_user
            
            # Create lead in SuiteCRM
            response = await self.client.create_record("Leads", lead_data)
            
            if response.get("data"):
                lead_id = response["data"]["id"]
                
                # Create initial activities
                await self._create_initial_activities(lead_id, clinic, lead_score)
                
                # Schedule follow-up based on lead tier
                await self._schedule_follow_up(lead_id, lead_score)
                
                logger.info(
                    "Created SuiteCRM lead with HBOT scoring",
                    clinic_id=clinic.id,
                    lead_id=lead_id,
                    hbot_score=lead_score.score if lead_score else None
                )
            
            return response
            
        except Exception as e:
            logger.error(
                "Failed to create SuiteCRM lead",
                clinic_id=clinic.id,
                error=str(e)
            )
            raise
    
    async def update_lead_score(
        self,
        lead_id: str,
        new_lead_score: LeadScore,
        clinic: Clinic
    ) -> Dict[str, Any]:
        """
        Update existing lead with new HBOT score.
        
        Args:
            lead_id: SuiteCRM lead ID
            new_lead_score: Updated lead score
            clinic: Associated clinic
            
        Returns:
            Updated lead data
        """
        try:
            # Get current lead data
            current_lead = await self.client.get_record("Leads", lead_id)
            current_attributes = current_lead.get("data", {}).get("attributes", {})
            
            # Get custom field mappings
            custom_fields = self.config.field_mapping.custom_fields
            
            # Calculate score changes
            old_score = int(current_attributes.get(custom_fields["hbot_score"], 0))
            score_change = new_lead_score.score - old_score
            
            # Prepare update data
            update_data = {}
            
            # Update HBOT score fields
            update_data[custom_fields["hbot_score"]] = str(new_lead_score.score)
            update_data[custom_fields["lead_tier"]] = self._get_lead_tier(new_lead_score.score).value
            update_data[custom_fields["conversion_probability"]] = self._get_conversion_probability(new_lead_score.score).value
            update_data[custom_fields["last_sync"]] = self.transform.format_date(datetime.utcnow())
            
            # Update lead status based on score improvement
            if score_change > 0:
                new_status = self._determine_lead_status_upgrade(
                    current_attributes.get("status", "New"),
                    new_lead_score.score
                )
                if new_status != current_attributes.get("status"):
                    update_data["status"] = new_status
            
            # Add score change note to description
            if score_change != 0:
                score_note = f"HBOT Score updated: {old_score} → {new_lead_score.score} ({score_change:+d})"
                current_description = current_attributes.get("description", "")
                update_data["description"] = f"{current_description}\n\n{score_note}".strip()
            
            # Update lead in SuiteCRM
            response = await self.client.update_record("Leads", lead_id, update_data)
            
            # Create activity for score change
            if score_change != 0:
                await self._create_score_change_activity(lead_id, old_score, new_lead_score.score)
            
            # Update assignment if score tier changed significantly
            old_tier = self._get_lead_tier(old_score)
            new_tier = self._get_lead_tier(new_lead_score.score)
            
            if old_tier != new_tier:
                await self._handle_tier_change(lead_id, old_tier, new_tier, clinic)
            
            logger.info(
                "Updated SuiteCRM lead score",
                lead_id=lead_id,
                old_score=old_score,
                new_score=new_lead_score.score,
                score_change=score_change
            )
            
            return response
            
        except Exception as e:
            logger.error(
                "Failed to update lead score",
                lead_id=lead_id,
                error=str(e)
            )
            raise
    
    # Lead Assignment and Routing
    
    async def _get_auto_assignment(
        self,
        lead_score: Optional[LeadScore],
        clinic: Clinic
    ) -> Optional[str]:
        """
        Determine automatic lead assignment based on score and territory.
        
        Args:
            lead_score: Lead score for tier determination
            clinic: Clinic for territory matching
            
        Returns:
            SuiteCRM user ID for assignment
        """
        try:
            # Get lead tier
            if lead_score:
                tier = self._get_lead_tier(lead_score.score)
            else:
                tier = LeadTier.BASIC
            
            # Get territory/state for geographic assignment
            state = clinic.address_state
            
            # Assignment rules based on tier and territory
            assignment_rules = {
                LeadTier.PLATINUM: await self._get_senior_sales_rep(state),
                LeadTier.GOLD: await self._get_senior_sales_rep(state),
                LeadTier.SILVER: await self._get_standard_sales_rep(state),
                LeadTier.BRONZE: await self._get_standard_sales_rep(state),
                LeadTier.BASIC: await self._get_junior_sales_rep(state)
            }
            
            assigned_user = assignment_rules.get(tier)
            
            if assigned_user:
                logger.info(
                    "Auto-assigned lead",
                    clinic_id=clinic.id,
                    tier=tier.value,
                    assigned_user=assigned_user
                )
            
            return assigned_user
            
        except Exception as e:
            logger.error("Failed to determine auto-assignment", error=str(e))
            return None
    
    async def _get_senior_sales_rep(self, state: Optional[str]) -> Optional[str]:
        """Get senior sales rep for high-value leads."""
        # This would typically query SuiteCRM users with specific criteria
        # For now, return None to use default assignment
        return None
    
    async def _get_standard_sales_rep(self, state: Optional[str]) -> Optional[str]:
        """Get standard sales rep for medium-value leads."""
        return None
    
    async def _get_junior_sales_rep(self, state: Optional[str]) -> Optional[str]:
        """Get junior sales rep for low-value leads."""
        return None
    
    # Activity Creation and Follow-up
    
    async def _create_initial_activities(
        self,
        lead_id: str,
        clinic: Clinic,
        lead_score: Optional[LeadScore]
    ) -> None:
        """Create initial activities for new lead."""
        try:
            activities = []
            
            # Welcome/introduction activity
            activities.append({
                "name": f"Initial outreach to {clinic.name}",
                "description": f"New lead from ClinicLead - HBOT Score: {lead_score.score if lead_score else 'N/A'}",
                "activity_type": "Calls",
                "status": "Not Started",
                "date_due": (datetime.utcnow() + timedelta(days=1)).strftime('%Y-%m-%d'),
                "parent_type": "Leads",
                "parent_id": lead_id
            })
            
            # Research activity for high-value leads
            if lead_score and lead_score.score >= 70:
                activities.append({
                    "name": f"Research {clinic.name} for HBOT opportunity",
                    "description": f"High-value lead (Score: {lead_score.score}) - conduct detailed research",
                    "activity_type": "Tasks",
                    "status": "Not Started", 
                    "date_due": (datetime.utcnow() + timedelta(hours=4)).strftime('%Y-%m-%d'),
                    "parent_type": "Leads",
                    "parent_id": lead_id
                })
            
            # Create activities in SuiteCRM
            for activity_data in activities:
                try:
                    await self.client.create_record("Activities", activity_data)
                except Exception as e:
                    logger.warning(f"Failed to create activity: {str(e)}")
            
        except Exception as e:
            logger.error(f"Failed to create initial activities: {str(e)}")
    
    async def _schedule_follow_up(
        self,
        lead_id: str,
        lead_score: Optional[LeadScore]
    ) -> None:
        """Schedule follow-up activities based on lead tier."""
        if not lead_score:
            return
        
        try:
            tier = self._get_lead_tier(lead_score.score)
            
            # Follow-up schedule based on tier
            follow_up_schedule = {
                LeadTier.PLATINUM: [1, 3, 7, 14],      # Days
                LeadTier.GOLD: [2, 7, 14, 30],
                LeadTier.SILVER: [3, 14, 30],
                LeadTier.BRONZE: [7, 30],
                LeadTier.BASIC: [30]
            }
            
            follow_up_days = follow_up_schedule.get(tier, [30])
            
            for days in follow_up_days:
                follow_up_date = datetime.utcnow() + timedelta(days=days)
                
                activity_data = {
                    "name": f"Follow-up #{days}d - Lead Score {lead_score.score}",
                    "description": f"Scheduled follow-up for {tier.value} tier lead",
                    "activity_type": "Calls",
                    "status": "Not Started",
                    "date_due": follow_up_date.strftime('%Y-%m-%d'),
                    "parent_type": "Leads",
                    "parent_id": lead_id
                }
                
                try:
                    await self.client.create_record("Activities", activity_data)
                except Exception as e:
                    logger.warning(f"Failed to schedule follow-up: {str(e)}")
                    
        except Exception as e:
            logger.error(f"Failed to schedule follow-ups: {str(e)}")
    
    async def _create_score_change_activity(
        self,
        lead_id: str,
        old_score: int,
        new_score: int
    ) -> None:
        """Create activity noting score change."""
        try:
            change = new_score - old_score
            activity_data = {
                "name": f"HBOT Score Update: {old_score} → {new_score}",
                "description": f"Lead score changed by {change:+d} points. Review opportunity priority.",
                "activity_type": "Notes",
                "status": "Held",
                "date_due": datetime.utcnow().strftime('%Y-%m-%d'),
                "parent_type": "Leads", 
                "parent_id": lead_id
            }
            
            await self.client.create_record("Activities", activity_data)
            
        except Exception as e:
            logger.warning(f"Failed to create score change activity: {str(e)}")
    
    # Lead Status and Tier Management
    
    def _get_lead_tier(self, score: int) -> LeadTier:
        """Determine lead tier from HBOT score."""
        if score >= 90:
            return LeadTier.PLATINUM
        elif score >= 80:
            return LeadTier.GOLD
        elif score >= 60:
            return LeadTier.SILVER
        elif score >= 40:
            return LeadTier.BRONZE
        else:
            return LeadTier.BASIC
    
    def _get_conversion_probability(self, score: int) -> ConversionProbability:
        """Determine conversion probability from HBOT score."""
        if score >= 90:
            return ConversionProbability.VERY_HIGH
        elif score >= 70:
            return ConversionProbability.HIGH
        elif score >= 40:
            return ConversionProbability.MEDIUM
        elif score >= 20:
            return ConversionProbability.LOW
        else:
            return ConversionProbability.VERY_LOW
    
    def _determine_lead_status_upgrade(self, current_status: str, new_score: int) -> str:
        """Determine if lead status should be upgraded based on score."""
        # Only upgrade status, never downgrade automatically
        status_hierarchy = [
            LeadStatus.NEW.value,
            LeadStatus.ASSIGNED.value,
            LeadStatus.CONTACTED.value,
            LeadStatus.QUALIFIED.value,
            LeadStatus.IN_PROCESS.value
        ]
        
        current_index = status_hierarchy.index(current_status) if current_status in status_hierarchy else 0
        
        # Upgrade rules based on score
        if new_score >= 80 and current_index < 3:  # Qualified
            return LeadStatus.QUALIFIED.value
        elif new_score >= 60 and current_index < 2:  # Contacted
            return LeadStatus.CONTACTED.value
        elif new_score >= 40 and current_index < 1:  # Assigned
            return LeadStatus.ASSIGNED.value
        
        return current_status
    
    async def _handle_tier_change(
        self,
        lead_id: str,
        old_tier: LeadTier,
        new_tier: LeadTier,
        clinic: Clinic
    ) -> None:
        """Handle lead tier change (reassignment, priority change, etc.)."""
        try:
            logger.info(
                "Lead tier changed",
                lead_id=lead_id,
                old_tier=old_tier.value,
                new_tier=new_tier.value
            )
            
            # Create tier change activity
            activity_data = {
                "name": f"Lead Tier Changed: {old_tier.value} → {new_tier.value}",
                "description": f"Lead tier upgraded due to HBOT score improvement. Review assignment and priority.",
                "activity_type": "Notes",
                "status": "Held",
                "date_due": datetime.utcnow().strftime('%Y-%m-%d'),
                "parent_type": "Leads",
                "parent_id": lead_id
            }
            
            await self.client.create_record("Activities", activity_data)
            
            # Consider reassignment for significant upgrades
            tier_values = {
                LeadTier.BASIC: 1,
                LeadTier.BRONZE: 2, 
                LeadTier.SILVER: 3,
                LeadTier.GOLD: 4,
                LeadTier.PLATINUM: 5
            }
            
            if tier_values[new_tier] - tier_values[old_tier] >= 2:
                # Significant upgrade - consider reassignment
                new_assignee = await self._get_auto_assignment(None, clinic)
                if new_assignee:
                    await self.client.update_record(
                        "Leads", 
                        lead_id, 
                        {"assigned_user_id": new_assignee}
                    )
                    
                    # Create reassignment activity
                    reassign_activity = {
                        "name": f"Lead Reassigned - Tier Upgrade to {new_tier.value}",
                        "description": f"Lead reassigned due to significant tier upgrade",
                        "activity_type": "Notes",
                        "status": "Held",
                        "date_due": datetime.utcnow().strftime('%Y-%m-%d'),
                        "parent_type": "Leads",
                        "parent_id": lead_id
                    }
                    
                    await self.client.create_record("Activities", reassign_activity)
            
        except Exception as e:
            logger.error(f"Failed to handle tier change: {str(e)}")
    
    def _enhance_lead_with_hbot_data(
        self,
        lead_data: Dict[str, Any],
        lead_score: Optional[LeadScore]
    ) -> None:
        """Enhance lead data with HBOT-specific information."""
        if not lead_score:
            return
        
        # Add detailed scoring factors to description
        if lead_score.score_factors:
            factors_text = "\n\nHBOT Scoring Details:\n"
            for factor, value in lead_score.score_factors.items():
                factors_text += f"• {factor.replace('_', ' ').title()}: {value}\n"
            
            current_description = lead_data.get("description", "")
            lead_data["description"] = f"{current_description}{factors_text}".strip()
        
        # Set lead source to indicate HBOT scoring
        if not lead_data.get("lead_source"):
            lead_data["lead_source"] = "ClinicLead HBOT Analysis"
    
    # Analytics and Reporting
    
    async def get_lead_conversion_analytics(
        self,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None
    ) -> Dict[str, Any]:
        """Get lead conversion analytics by HBOT score tier."""
        try:
            # Default to last 30 days if no dates provided
            if not end_date:
                end_date = datetime.utcnow()
            if not start_date:
                start_date = end_date - timedelta(days=30)
            
            # Get leads with our custom fields
            custom_fields = list(self.config.field_mapping.custom_fields.values())
            fields = ["id", "status", "date_entered", "date_modified"] + custom_fields
            
            # Filter by date range
            filters = {
                "date_entered": start_date.strftime('%Y-%m-%d'),
                "date_modified": end_date.strftime('%Y-%m-%d')
            }
            
            response = await self.client.get_records(
                "Leads",
                filters=filters,
                fields=fields,
                page_size=1000
            )
            
            leads = response.get("data", [])
            
            # Analyze by tier
            analytics = {
                "total_leads": len(leads),
                "date_range": {
                    "start": start_date.isoformat(),
                    "end": end_date.isoformat()
                },
                "by_tier": {},
                "by_status": {},
                "conversion_rates": {}
            }
            
            # Group by tier and status
            tier_stats = {}
            status_stats = {}
            
            for lead in leads:
                attributes = lead.get("attributes", {})
                
                # Get tier
                hbot_score = int(attributes.get(
                    self.config.field_mapping.custom_fields["hbot_score"], 0
                ))
                tier = self._get_lead_tier(hbot_score).value
                
                # Get status
                status = attributes.get("status", "Unknown")
                
                # Count by tier
                if tier not in tier_stats:
                    tier_stats[tier] = {"total": 0, "converted": 0, "qualified": 0}
                tier_stats[tier]["total"] += 1
                
                if status == "Converted":
                    tier_stats[tier]["converted"] += 1
                elif status in ["Qualified", "In Process"]:
                    tier_stats[tier]["qualified"] += 1
                
                # Count by status
                status_stats[status] = status_stats.get(status, 0) + 1
            
            # Calculate conversion rates
            for tier, stats in tier_stats.items():
                conversion_rate = (stats["converted"] / stats["total"] * 100) if stats["total"] > 0 else 0
                qualification_rate = (stats["qualified"] / stats["total"] * 100) if stats["total"] > 0 else 0
                
                analytics["by_tier"][tier] = {
                    "total_leads": stats["total"],
                    "converted_leads": stats["converted"],
                    "qualified_leads": stats["qualified"],
                    "conversion_rate": round(conversion_rate, 2),
                    "qualification_rate": round(qualification_rate, 2)
                }
            
            analytics["by_status"] = status_stats
            
            # Overall conversion rate
            total_converted = sum(stats["converted"] for stats in tier_stats.values())
            overall_conversion_rate = (total_converted / len(leads) * 100) if leads else 0
            analytics["overall_conversion_rate"] = round(overall_conversion_rate, 2)
            
            return analytics
            
        except Exception as e:
            logger.error("Failed to get conversion analytics", error=str(e))
            return {"error": str(e)}
    
    async def get_top_performing_leads(
        self,
        limit: int = 10,
        min_score: int = 70
    ) -> List[Dict[str, Any]]:
        """Get top-performing leads by HBOT score."""
        try:
            # Get leads with high scores
            custom_fields = list(self.config.field_mapping.custom_fields.values())
            fields = ["id", "first_name", "last_name", "status", "email1"] + custom_fields
            
            response = await self.client.get_records(
                "Leads",
                fields=fields,
                page_size=limit * 2  # Get more to filter by score
            )
            
            leads = response.get("data", [])
            
            # Filter and sort by HBOT score
            high_score_leads = []
            
            for lead in leads:
                attributes = lead.get("attributes", {})
                hbot_score = int(attributes.get(
                    self.config.field_mapping.custom_fields["hbot_score"], 0
                ))
                
                if hbot_score >= min_score:
                    lead_info = {
                        "id": lead.get("id"),
                        "name": f"{attributes.get('first_name', '')} {attributes.get('last_name', '')}".strip(),
                        "email": attributes.get("email1"),
                        "status": attributes.get("status"),
                        "hbot_score": hbot_score,
                        "tier": self._get_lead_tier(hbot_score).value,
                        "conversion_probability": self._get_conversion_probability(hbot_score).value
                    }
                    high_score_leads.append(lead_info)
            
            # Sort by score descending
            high_score_leads.sort(key=lambda x: x["hbot_score"], reverse=True)
            
            return high_score_leads[:limit]
            
        except Exception as e:
            logger.error("Failed to get top performing leads", error=str(e))
            return []