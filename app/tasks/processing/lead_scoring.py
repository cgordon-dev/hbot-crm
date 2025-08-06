"""
Lead Scoring Processing Tasks

Tasks for calculating HBOT (Hyperbaric Oxygen Therapy) potential scores,
lead ranking, and identifying high-value prospects based on multiple criteria.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple

from sqlalchemy import select, update, func, desc
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import BatchETLTask, ETLProcessingError

logger = get_logger(__name__)


class LeadScoringProcessor:
    """Handles lead scoring and HBOT potential calculation."""
    
    # High-value specialties for HBOT therapy
    HBOT_HIGH_VALUE_SPECIALTIES = {
        # Orthopedic Surgery - High potential
        '207X00000X': {'score': 0.95, 'category': 'orthopedic_surgery'},
        '207XS0114X': {'score': 0.90, 'category': 'hand_surgery'},
        '207XX0004X': {'score': 0.92, 'category': 'foot_ankle_surgery'},
        '207XX0005X': {'score': 0.88, 'category': 'reconstructive_orthopedic'},
        
        # Wound Care & Dermatology - Very High potential
        '207N00000X': {'score': 0.95, 'category': 'dermatology'},
        '207ND0900X': {'score': 0.88, 'category': 'dermatopathology'},
        
        # Neurology & Neurosurgery - High potential
        '207T00000X': {'score': 0.90, 'category': 'neurological_surgery'},
        '2084N0400X': {'score': 0.85, 'category': 'neurology'},
        
        # Urology - Medium-High potential
        '208800000X': {'score': 0.80, 'category': 'urology'},
        '2088P0231X': {'score': 0.75, 'category': 'pediatric_urology'},
        
        # Surgery - Medium-High potential
        '208600000X': {'score': 0.75, 'category': 'general_surgery'},
        '2086S0120X': {'score': 0.78, 'category': 'pediatric_surgery'},
        '2086X0206X': {'score': 0.85, 'category': 'hand_surgery'},
        
        # Cardiothoracic - Medium potential
        '208G00000X': {'score': 0.70, 'category': 'cardiothoracic_surgery'},
        
        # Oncology-related - Medium-High potential
        '207RC0000X': {'score': 0.75, 'category': 'cardiovascular_disease'},
        '2080P0202X': {'score': 0.80, 'category': 'pediatric_hematology_oncology'},
        
        # Sports Medicine - High potential
        '208000000X': {'score': 0.65, 'category': 'pediatrics'},  # May include sports medicine
        
        # Emergency Medicine - Medium potential
        '207P00000X': {'score': 0.60, 'category': 'emergency_medicine'},
        
        # Family Medicine - Low-Medium potential
        '207Q00000X': {'score': 0.40, 'category': 'family_medicine'},
        '207QA0000X': {'score': 0.40, 'category': 'family_medicine'},
        
        # Internal Medicine - Low-Medium potential
        '207R00000X': {'score': 0.35, 'category': 'internal_medicine'},
        '207RH0000X': {'score': 0.35, 'category': 'internal_medicine'},
    }
    
    # Geographic scoring factors (ZIP code prefixes for high-value areas)
    HIGH_VALUE_ZIP_PREFIXES = {
        # California high-income areas
        '900': 0.15, '901': 0.12, '902': 0.15, '906': 0.10, '907': 0.10,
        '908': 0.10, '910': 0.12, '911': 0.10, '912': 0.08, '913': 0.08,
        '914': 0.12, '915': 0.08, '916': 0.08, '917': 0.08, '918': 0.08,
        '919': 0.10, '920': 0.12, '921': 0.08, '922': 0.10, '923': 0.08,
        '924': 0.12, '925': 0.15, '926': 0.08, '927': 0.08, '928': 0.08,
        '930': 0.15, '931': 0.12, '932': 0.08, '933': 0.10, '934': 0.12,
        '935': 0.08, '936': 0.08, '937': 0.10, '938': 0.08, '939': 0.08,
        '940': 0.12, '941': 0.15, '942': 0.12, '943': 0.08, '944': 0.12,
        '945': 0.10, '946': 0.08, '947': 0.08, '948': 0.10, '949': 0.18,
        '950': 0.08, '951': 0.10, '952': 0.08, '953': 0.08, '954': 0.12,
        '955': 0.08, '956': 0.08, '957': 0.08, '958': 0.08, '959': 0.08,
        '960': 0.08, '961': 0.08,
        
        # New York high-income areas
        '100': 0.20, '101': 0.25, '102': 0.22, '103': 0.18, '104': 0.15,
        '105': 0.12, '106': 0.10, '107': 0.08, '108': 0.08, '109': 0.08,
        '110': 0.12, '111': 0.10, '112': 0.15, '113': 0.12, '114': 0.10,
        '115': 0.08, '116': 0.08, '117': 0.08, '118': 0.08, '119': 0.08,
        
        # Florida high-income areas
        '330': 0.15, '331': 0.12, '332': 0.18, '333': 0.20, '334': 0.15,
        
        # Texas high-income areas
        '750': 0.12, '751': 0.08, '752': 0.10, '753': 0.08, '754': 0.08,
        '755': 0.08, '756': 0.08, '757': 0.08, '758': 0.08, '759': 0.08,
        '760': 0.08, '761': 0.08, '762': 0.08, '763': 0.08, '764': 0.08,
        '765': 0.08, '766': 0.08, '767': 0.08, '768': 0.08, '769': 0.08,
        '770': 0.12, '771': 0.08, '772': 0.08, '773': 0.08, '774': 0.08,
        '775': 0.08, '776': 0.08, '777': 0.15, '778': 0.08, '779': 0.08,
    }
    
    # Scoring weights for composite lead score
    SCORING_WEIGHTS = {
        'specialty_score': 0.40,        # Primary factor
        'geographic_score': 0.15,      # Location-based potential
        'practice_size_score': 0.15,   # Based on Medicare services volume
        'quality_score': 0.10,         # Data quality and completeness
        'cms_quality_score': 0.10,     # CMS quality metrics
        'competition_score': 0.05,     # Local competition density
        'accessibility_score': 0.05,   # Contact information availability
    }
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
    
    def calculate_specialty_score(self, primary_taxonomy: str, specialties: List[str] = None) -> float:
        """
        Calculate specialty-based HBOT potential score.
        
        Args:
            primary_taxonomy: Primary taxonomy code
            specialties: Additional specialty codes
            
        Returns:
            Specialty score (0.0 to 1.0)
        """
        if not primary_taxonomy:
            return 0.1  # Default low score
        
        # Check primary taxonomy
        if primary_taxonomy in self.HBOT_HIGH_VALUE_SPECIALTIES:
            primary_score = self.HBOT_HIGH_VALUE_SPECIALTIES[primary_taxonomy]['score']
        else:
            # Default scoring for unknown specialties based on taxonomy prefix
            primary_score = self._score_unknown_taxonomy(primary_taxonomy)
        
        # Boost score if additional relevant specialties
        specialty_boost = 0.0
        if specialties:
            for specialty in specialties:
                if specialty in self.HBOT_HIGH_VALUE_SPECIALTIES:
                    specialty_info = self.HBOT_HIGH_VALUE_SPECIALTIES[specialty]
                    specialty_boost += specialty_info['score'] * 0.1  # 10% of specialty value
        
        final_score = min(1.0, primary_score + specialty_boost)
        return final_score
    
    def _score_unknown_taxonomy(self, taxonomy: str) -> float:
        """Score unknown taxonomy codes based on prefix patterns."""
        if not taxonomy or len(taxonomy) < 4:
            return 0.1
        
        prefix = taxonomy[:4]
        
        # Medical specialties generally start with 207, 208
        if prefix.startswith('207'):
            if prefix in ['207X', '207T', '207N']:  # Surgery, neurosurgery, dermatology
                return 0.6
            elif prefix in ['207R', '207Q']:  # Internal, family medicine
                return 0.3
            else:
                return 0.4  # Other medical specialties
        
        elif prefix.startswith('208'):
            if prefix in ['2086', '2088']:  # Surgery, urology
                return 0.6
            elif prefix == '2080':  # Pediatrics
                return 0.4
            else:
                return 0.4
        
        # Allied health and other providers
        elif prefix.startswith('225'):  # Physical therapy
            return 0.3
        elif prefix.startswith('226'):  # Pharmacy
            return 0.1
        
        return 0.2  # Default for unknown patterns
    
    def calculate_geographic_score(self, zip_code: str, state: str) -> float:
        """
        Calculate geographic desirability score.
        
        Args:
            zip_code: ZIP code
            state: State code
            
        Returns:
            Geographic score (0.0 to 1.0)
        """
        if not zip_code:
            return 0.5  # Neutral score for missing ZIP
        
        # Clean ZIP code
        clean_zip = ''.join(c for c in zip_code if c.isdigit())
        if len(clean_zip) < 3:
            return 0.5
        
        zip_prefix = clean_zip[:3]
        
        # Check high-value ZIP prefixes
        if zip_prefix in self.HIGH_VALUE_ZIP_PREFIXES:
            base_score = 0.7
            geographic_bonus = self.HIGH_VALUE_ZIP_PREFIXES[zip_prefix]
            return min(1.0, base_score + geographic_bonus)
        
        # State-based scoring
        high_value_states = {'CA', 'NY', 'FL', 'TX', 'NJ', 'CT', 'MA'}
        medium_value_states = {'WA', 'OR', 'CO', 'IL', 'VA', 'MD', 'NC', 'GA'}
        
        if state in high_value_states:
            return 0.7
        elif state in medium_value_states:
            return 0.6
        else:
            return 0.5  # Neutral for other states
    
    def calculate_practice_size_score(
        self, 
        annual_medicare_services: int = None,
        medicare_participation: bool = None
    ) -> float:
        """
        Calculate practice size score based on Medicare data.
        
        Args:
            annual_medicare_services: Annual Medicare service count
            medicare_participation: Whether participates in Medicare
            
        Returns:
            Practice size score (0.0 to 1.0)
        """
        if not medicare_participation:
            return 0.3  # Lower score for non-Medicare providers
        
        if not annual_medicare_services:
            return 0.5  # Neutral for missing data
        
        # Score based on service volume
        if annual_medicare_services >= 5000:
            return 1.0  # Very large practice
        elif annual_medicare_services >= 2000:
            return 0.8  # Large practice
        elif annual_medicare_services >= 1000:
            return 0.7  # Medium-large practice
        elif annual_medicare_services >= 500:
            return 0.6  # Medium practice
        elif annual_medicare_services >= 100:
            return 0.5  # Small-medium practice
        else:
            return 0.4  # Small practice
    
    def calculate_competition_score(self, latitude: float, longitude: float) -> float:
        """
        Calculate competition density score (placeholder - would need geospatial analysis).
        
        Args:
            latitude: Clinic latitude
            longitude: Clinic longitude
            
        Returns:
            Competition score (0.0 to 1.0) - higher is better (less competition)
        """
        # This is a simplified implementation
        # In practice, you'd query for nearby competitors
        
        if not latitude or not longitude:
            return 0.5  # Neutral for missing coordinates
        
        # Placeholder logic - would implement actual geospatial competitor analysis
        # For now, return neutral score
        return 0.6
    
    def calculate_accessibility_score(
        self,
        phone: str = None,
        email: str = None,
        website: str = None
    ) -> float:
        """
        Calculate accessibility score based on contact information.
        
        Args:
            phone: Phone number
            email: Email address
            website: Website URL
            
        Returns:
            Accessibility score (0.0 to 1.0)
        """
        score = 0.0
        
        # Phone number (most important)
        if phone and len(phone.strip()) > 0:
            score += 0.6
        
        # Email address
        if email and '@' in email:
            score += 0.2
        
        # Website
        if website and ('http' in website or 'www' in website):
            score += 0.2
        
        return min(1.0, score)
    
    def calculate_composite_lead_score(self, clinic: Clinic) -> Dict[str, Any]:
        """
        Calculate comprehensive lead score for a clinic.
        
        Args:
            clinic: Clinic record
            
        Returns:
            Dictionary with component scores and overall lead score
        """
        # Calculate component scores
        specialty_score = self.calculate_specialty_score(
            clinic.primary_taxonomy, 
            clinic.specialties
        )
        
        geographic_score = self.calculate_geographic_score(
            clinic.zip_code, 
            clinic.state
        )
        
        practice_size_score = self.calculate_practice_size_score(
            clinic.annual_medicare_services,
            clinic.medicare_participation
        )
        
        quality_score = getattr(clinic, 'quality_score', 0.5) or 0.5
        cms_quality_score = getattr(clinic, 'cms_quality_score', 0.5) or 0.5
        
        competition_score = self.calculate_competition_score(
            clinic.latitude,
            clinic.longitude
        )
        
        accessibility_score = self.calculate_accessibility_score(
            clinic.phone,
            clinic.email,
            clinic.website
        )
        
        # Calculate weighted composite score
        component_scores = {
            'specialty_score': specialty_score,
            'geographic_score': geographic_score,
            'practice_size_score': practice_size_score,
            'quality_score': quality_score,
            'cms_quality_score': cms_quality_score,
            'competition_score': competition_score,
            'accessibility_score': accessibility_score,
        }
        
        composite_score = sum(
            component_scores[component] * weight
            for component, weight in self.SCORING_WEIGHTS.items()
        )
        
        # Determine lead tier based on composite score
        if composite_score >= 0.8:
            lead_tier = 'A'  # Hot leads
        elif composite_score >= 0.7:
            lead_tier = 'B'  # Warm leads
        elif composite_score >= 0.6:
            lead_tier = 'C'  # Cool leads
        elif composite_score >= 0.5:
            lead_tier = 'D'  # Cold leads
        else:
            lead_tier = 'F'  # Not viable
        
        # Determine recommended action
        if composite_score >= 0.8:
            recommended_action = 'immediate_contact'
        elif composite_score >= 0.7:
            recommended_action = 'priority_outreach'
        elif composite_score >= 0.6:
            recommended_action = 'standard_outreach'
        elif composite_score >= 0.5:
            recommended_action = 'nurture_campaign'
        else:
            recommended_action = 'monitor_only'
        
        return {
            'composite_score': composite_score,
            'lead_tier': lead_tier,
            'recommended_action': recommended_action,
            'component_scores': component_scores,
            'scoring_factors': {
                'primary_specialty': clinic.primary_taxonomy,
                'location': f"{clinic.city}, {clinic.state} {clinic.zip_code}",
                'medicare_services': clinic.annual_medicare_services,
                'has_contact_info': bool(clinic.phone or clinic.email)
            }
        }


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.calculate_hbot_potential_scores",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def calculate_hbot_potential_scores(
    self,
    clinic_ids: Optional[List[int]] = None,
    batch_size: int = 1000,
    update_database: bool = True
) -> Dict[str, Any]:
    """
    Calculate HBOT potential scores for clinics.
    
    Args:
        clinic_ids: Specific clinic IDs to score (None for all)
        batch_size: Number of clinics to process per batch
        update_database: Whether to update scores in database
        
    Returns:
        Scoring operation results
    """
    async def _calculate_scores():
        async with async_session_maker() as session:
            processor = LeadScoringProcessor(session)
            
            logger.info("Starting HBOT potential score calculation")
            
            # Build query
            query = select(Clinic).where(Clinic.is_active == True)
            if clinic_ids:
                query = query.where(Clinic.id.in_(clinic_ids))
            
            result = await session.execute(query)
            clinics = result.scalars().all()
            
            logger.info(f"Calculating scores for {len(clinics)} clinics")
            
            stats = {
                'total_clinics': len(clinics),
                'processed_clinics': 0,
                'tier_distribution': {'A': 0, 'B': 0, 'C': 0, 'D': 0, 'F': 0},
                'average_score': 0.0,
                'high_potential_leads': 0,
                'scoring_results': []
            }
            
            total_score = 0.0
            
            # Process clinics in batches
            for i in range(0, len(clinics), batch_size):
                batch = clinics[i:i + batch_size]
                
                for clinic in batch:
                    try:
                        # Calculate lead score
                        scoring_result = processor.calculate_composite_lead_score(clinic)
                        
                        # Update statistics
                        tier = scoring_result['lead_tier']
                        score = scoring_result['composite_score']
                        
                        stats['tier_distribution'][tier] += 1
                        total_score += score
                        
                        if score >= 0.7:  # High potential threshold
                            stats['high_potential_leads'] += 1
                        
                        # Store result
                        result_summary = {
                            'clinic_id': clinic.id,
                            'npi': clinic.npi,
                            'name': clinic.name,
                            'composite_score': score,
                            'lead_tier': tier,
                            'recommended_action': scoring_result['recommended_action'],
                            'primary_specialty': clinic.primary_taxonomy,
                            'location': f"{clinic.city}, {clinic.state}"
                        }
                        
                        stats['scoring_results'].append(result_summary)
                        
                        # Update clinic record if requested
                        if update_database:
                            await session.execute(
                                update(Clinic)
                                .where(Clinic.id == clinic.id)
                                .values(
                                    hbot_potential_score=score,
                                    lead_tier=tier,
                                    recommended_action=scoring_result['recommended_action'],
                                    last_scored=datetime.utcnow(),
                                    scoring_metadata={
                                        'component_scores': scoring_result['component_scores'],
                                        'scoring_factors': scoring_result['scoring_factors'],
                                        'scored_at': datetime.utcnow().isoformat()
                                    }
                                )
                            )
                        
                        stats['processed_clinics'] += 1
                        
                    except Exception as e:
                        logger.error(f"Error scoring clinic {clinic.id}: {str(e)}")
                        self.record_error(f"Scoring failed for clinic {clinic.id}: {str(e)}")
                
                # Update progress
                self.update_progress(
                    min(i + batch_size, len(clinics)),
                    len(clinics),
                    f"Scored {stats['processed_clinics']} clinics"
                )
                
                # Commit batch
                if update_database:
                    await session.commit()
            
            # Calculate final statistics
            if stats['processed_clinics'] > 0:
                stats['average_score'] = total_score / stats['processed_clinics']
            
            logger.info(f"HBOT potential scoring completed: {stats}")
            return stats
    
    return asyncio.run(_calculate_scores())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.update_lead_rankings",
    max_retries=1,
    default_retry_delay=900,  # 15 minutes
)
def update_lead_rankings(
    self,
    geographic_filter: Optional[str] = None,
    specialty_filter: Optional[str] = None,
    min_score_threshold: float = 0.5
) -> Dict[str, Any]:
    """
    Update lead rankings and priority order based on scores.
    
    Args:
        geographic_filter: State code to filter by
        specialty_filter: Taxonomy code to filter by
        min_score_threshold: Minimum score to include in rankings
        
    Returns:
        Ranking update results
    """
    async def _update_rankings():
        async with async_session_maker() as session:
            logger.info("Starting lead ranking update")
            
            # Build query for high-scoring leads
            query = select(Clinic).where(
                Clinic.is_active == True,
                Clinic.hbot_potential_score >= min_score_threshold
            )
            
            if geographic_filter:
                query = query.where(Clinic.state == geographic_filter.upper())
            
            if specialty_filter:
                query = query.where(Clinic.primary_taxonomy == specialty_filter)
            
            # Order by score descending
            query = query.order_by(desc(Clinic.hbot_potential_score))
            
            result = await session.execute(query)
            clinics = result.scalars().all()
            
            logger.info(f"Updating rankings for {len(clinics)} leads")
            
            stats = {
                'total_leads_ranked': len(clinics),
                'tier_a_leads': 0,
                'tier_b_leads': 0,
                'immediate_contact_leads': 0,
                'priority_outreach_leads': 0,
                'top_leads': []
            }
            
            # Update rankings and collect statistics
            for rank, clinic in enumerate(clinics, 1):
                try:
                    # Update lead ranking
                    await session.execute(
                        update(Clinic)
                        .where(Clinic.id == clinic.id)
                        .values(
                            lead_ranking=rank,
                            ranking_updated_at=datetime.utcnow()
                        )
                    )
                    
                    # Update statistics
                    if clinic.lead_tier == 'A':
                        stats['tier_a_leads'] += 1
                    elif clinic.lead_tier == 'B':
                        stats['tier_b_leads'] += 1
                    
                    if clinic.recommended_action == 'immediate_contact':
                        stats['immediate_contact_leads'] += 1
                    elif clinic.recommended_action == 'priority_outreach':
                        stats['priority_outreach_leads'] += 1
                    
                    # Collect top 50 leads for reporting
                    if rank <= 50:
                        stats['top_leads'].append({
                            'rank': rank,
                            'clinic_id': clinic.id,
                            'npi': clinic.npi,
                            'name': clinic.name,
                            'score': clinic.hbot_potential_score,
                            'tier': clinic.lead_tier,
                            'location': f"{clinic.city}, {clinic.state}",
                            'specialty': clinic.primary_taxonomy
                        })
                
                except Exception as e:
                    logger.error(f"Error updating ranking for clinic {clinic.id}: {str(e)}")
            
            await session.commit()
            
            logger.info(f"Lead ranking update completed: {stats}")
            return stats
    
    return asyncio.run(_update_rankings())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.identify_high_value_leads",
    max_retries=1,
    default_retry_delay=600,  # 10 minutes
)
def identify_high_value_leads(
    self,
    score_threshold: float = 0.8,
    geographic_focus: Optional[List[str]] = None,
    specialty_focus: Optional[List[str]] = None,
    limit: int = 500
) -> Dict[str, Any]:
    """
    Identify and analyze high-value leads for immediate action.
    
    Args:
        score_threshold: Minimum score for high-value classification
        geographic_focus: List of state codes to focus on
        specialty_focus: List of taxonomy codes to focus on
        limit: Maximum number of leads to return
        
    Returns:
        High-value leads analysis
    """
    async def _identify_leads():
        async with async_session_maker() as session:
            logger.info(f"Identifying high-value leads with score >= {score_threshold}")
            
            # Build query for high-value leads
            query = select(Clinic).where(
                Clinic.is_active == True,
                Clinic.hbot_potential_score >= score_threshold
            )
            
            if geographic_focus:
                query = query.where(Clinic.state.in_(geographic_focus))
            
            if specialty_focus:
                query = query.where(Clinic.primary_taxonomy.in_(specialty_focus))
            
            # Order by score and ranking
            query = query.order_by(
                desc(Clinic.hbot_potential_score),
                Clinic.lead_ranking.asc()
            ).limit(limit)
            
            result = await session.execute(query)
            high_value_leads = result.scalars().all()
            
            logger.info(f"Found {len(high_value_leads)} high-value leads")
            
            # Analyze the leads
            analysis = {
                'total_high_value_leads': len(high_value_leads),
                'average_score': 0.0,
                'geographic_distribution': {},
                'specialty_distribution': {},
                'action_recommendations': {
                    'immediate_contact': [],
                    'priority_outreach': [],
                    'standard_outreach': []
                },
                'contact_readiness': {
                    'has_phone': 0,
                    'has_email': 0,
                    'has_website': 0,
                    'complete_contact_info': 0
                },
                'leads_detail': []
            }
            
            total_score = 0.0
            
            for lead in high_value_leads:
                # Update statistics
                total_score += lead.hbot_potential_score or 0
                
                # Geographic distribution
                state = lead.state or 'Unknown'
                analysis['geographic_distribution'][state] = \
                    analysis['geographic_distribution'].get(state, 0) + 1
                
                # Specialty distribution
                specialty = lead.primary_taxonomy or 'Unknown'
                analysis['specialty_distribution'][specialty] = \
                    analysis['specialty_distribution'].get(specialty, 0) + 1
                
                # Contact readiness
                if lead.phone:
                    analysis['contact_readiness']['has_phone'] += 1
                if lead.email:
                    analysis['contact_readiness']['has_email'] += 1
                if lead.website:
                    analysis['contact_readiness']['has_website'] += 1
                if lead.phone and lead.email:
                    analysis['contact_readiness']['complete_contact_info'] += 1
                
                # Action recommendations
                action = lead.recommended_action or 'standard_outreach'
                if action in analysis['action_recommendations']:
                    analysis['action_recommendations'][action].append({
                        'clinic_id': lead.id,
                        'npi': lead.npi,
                        'name': lead.name,
                        'score': lead.hbot_potential_score,
                        'location': f"{lead.city}, {lead.state}",
                        'phone': lead.phone,
                        'email': lead.email,
                        'ranking': lead.lead_ranking
                    })
                
                # Detailed lead information
                analysis['leads_detail'].append({
                    'clinic_id': lead.id,
                    'npi': lead.npi,
                    'name': lead.name,
                    'score': lead.hbot_potential_score,
                    'tier': lead.lead_tier,
                    'ranking': lead.lead_ranking,
                    'location': f"{lead.city}, {lead.state} {lead.zip_code}",
                    'specialty': lead.primary_taxonomy,
                    'phone': lead.phone,
                    'email': lead.email,
                    'website': lead.website,
                    'recommended_action': lead.recommended_action,
                    'last_scored': lead.last_scored.isoformat() if lead.last_scored else None
                })
            
            # Calculate final statistics
            if len(high_value_leads) > 0:
                analysis['average_score'] = total_score / len(high_value_leads)
            
            logger.info(f"High-value leads analysis completed: {analysis}")
            return analysis
    
    return asyncio.run(_identify_leads())