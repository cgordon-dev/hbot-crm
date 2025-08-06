"""
Data Deduplication Processing Tasks

Tasks for identifying and merging duplicate clinic records using various
matching algorithms including name similarity, address matching, and NPI validation.
"""

import asyncio
import difflib
import hashlib
import re
from datetime import datetime
from typing import Dict, List, Optional, Any, Tuple, Set

from fuzzywuzzy import fuzz, process
from sqlalchemy import select, update, delete, and_, or_, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import BatchETLTask, ETLProcessingError

logger = get_logger(__name__)


class DeduplicationProcessor:
    """Handles clinic record deduplication with multiple matching strategies."""
    
    # Similarity thresholds for matching
    THRESHOLDS = {
        'name_exact': 0.95,      # Exact name match threshold
        'name_fuzzy': 0.85,      # Fuzzy name match threshold
        'address_exact': 0.90,   # Exact address match threshold
        'address_fuzzy': 0.80,   # Fuzzy address match threshold
        'phone_match': 1.0,      # Phone must match exactly
        'overall_match': 0.80,   # Overall composite score threshold
    }
    
    # Weight factors for composite scoring
    MATCH_WEIGHTS = {
        'name': 0.40,
        'address': 0.30,
        'phone': 0.15,
        'location': 0.10,
        'taxonomy': 0.05,
    }
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
    
    def normalize_text(self, text: str) -> str:
        """Normalize text for comparison."""
        if not text:
            return ""
        
        # Convert to lowercase and remove extra whitespace
        normalized = re.sub(r'\s+', ' ', text.lower().strip())
        
        # Remove common business suffixes
        suffixes = [
            'llc', 'inc', 'corp', 'ltd', 'pllc', 'pc', 'pa', 'md', 'do',
            'clinic', 'medical center', 'medical group', 'healthcare',
            'associates', 'practice', 'physicians', 'doctors'
        ]
        
        for suffix in suffixes:
            pattern = r'\b' + re.escape(suffix) + r'\b'
            normalized = re.sub(pattern, '', normalized)
        
        # Remove punctuation and extra spaces
        normalized = re.sub(r'[^\w\s]', '', normalized)
        normalized = re.sub(r'\s+', ' ', normalized).strip()
        
        return normalized
    
    def normalize_address(self, address: str) -> str:
        """Normalize address for comparison."""
        if not address:
            return ""
        
        # Convert to lowercase
        normalized = address.lower().strip()
        
        # Standardize common abbreviations
        abbreviations = {
            'street': 'st', 'avenue': 'ave', 'boulevard': 'blvd',
            'drive': 'dr', 'lane': 'ln', 'road': 'rd', 'court': 'ct',
            'place': 'pl', 'suite': 'ste', 'apartment': 'apt',
            'building': 'bldg', 'floor': 'fl', 'north': 'n',
            'south': 's', 'east': 'e', 'west': 'w'
        }
        
        for full, abbrev in abbreviations.items():
            normalized = re.sub(r'\b' + full + r'\b', abbrev, normalized)
        
        # Remove extra punctuation and spaces
        normalized = re.sub(r'[^\w\s]', ' ', normalized)
        normalized = re.sub(r'\s+', ' ', normalized).strip()
        
        return normalized
    
    def normalize_phone(self, phone: str) -> str:
        """Normalize phone number for comparison."""
        if not phone:
            return ""
        
        # Extract digits only
        digits = re.sub(r'\D', '', phone)
        
        # Handle US phone numbers
        if len(digits) == 11 and digits.startswith('1'):
            digits = digits[1:]
        
        return digits if len(digits) == 10 else phone
    
    def calculate_name_similarity(self, name1: str, name2: str) -> float:
        """Calculate name similarity score."""
        if not name1 or not name2:
            return 0.0
        
        norm1 = self.normalize_text(name1)
        norm2 = self.normalize_text(name2)
        
        if norm1 == norm2:
            return 1.0
        
        # Use multiple similarity metrics
        ratio = fuzz.ratio(norm1, norm2) / 100.0
        partial_ratio = fuzz.partial_ratio(norm1, norm2) / 100.0
        token_sort_ratio = fuzz.token_sort_ratio(norm1, norm2) / 100.0
        token_set_ratio = fuzz.token_set_ratio(norm1, norm2) / 100.0
        
        # Weighted average with emphasis on token-based matching
        similarity = (
            ratio * 0.2 +
            partial_ratio * 0.2 +
            token_sort_ratio * 0.3 +
            token_set_ratio * 0.3
        )
        
        return similarity
    
    def calculate_address_similarity(self, addr1: str, addr2: str) -> float:
        """Calculate address similarity score."""
        if not addr1 or not addr2:
            return 0.0
        
        norm1 = self.normalize_address(addr1)
        norm2 = self.normalize_address(addr2)
        
        if norm1 == norm2:
            return 1.0
        
        # Use fuzzy matching for addresses
        ratio = fuzz.ratio(norm1, norm2) / 100.0
        token_sort_ratio = fuzz.token_sort_ratio(norm1, norm2) / 100.0
        
        # Address similarity is average of ratio and token sort
        return (ratio + token_sort_ratio) / 2
    
    def calculate_phone_similarity(self, phone1: str, phone2: str) -> float:
        """Calculate phone similarity score."""
        if not phone1 or not phone2:
            return 0.0
        
        norm1 = self.normalize_phone(phone1)
        norm2 = self.normalize_phone(phone2)
        
        return 1.0 if norm1 == norm2 else 0.0
    
    def calculate_location_similarity(
        self, 
        city1: str, state1: str, zip1: str,
        city2: str, state2: str, zip2: str
    ) -> float:
        """Calculate location similarity score."""
        similarity = 0.0
        
        # State comparison (most important)
        if state1 and state2:
            if state1.upper() == state2.upper():
                similarity += 0.5
        
        # ZIP code comparison
        if zip1 and zip2:
            # Extract 5-digit ZIP codes
            zip1_clean = re.sub(r'\D', '', zip1)[:5]
            zip2_clean = re.sub(r'\D', '', zip2)[:5]
            
            if zip1_clean == zip2_clean:
                similarity += 0.3
            elif zip1_clean[:3] == zip2_clean[:3]:  # Same ZIP prefix
                similarity += 0.15
        
        # City comparison
        if city1 and city2:
            city_sim = fuzz.ratio(city1.lower(), city2.lower()) / 100.0
            similarity += city_sim * 0.2
        
        return min(similarity, 1.0)
    
    def calculate_taxonomy_similarity(self, tax1: str, tax2: str) -> float:
        """Calculate taxonomy/specialty similarity score."""
        if not tax1 or not tax2:
            return 0.0
        
        return 1.0 if tax1 == tax2 else 0.0
    
    def calculate_composite_similarity(
        self, 
        clinic1: Clinic, 
        clinic2: Clinic
    ) -> Dict[str, float]:
        """
        Calculate composite similarity score between two clinics.
        
        Args:
            clinic1: First clinic record
            clinic2: Second clinic record
            
        Returns:
            Dictionary with individual and composite similarity scores
        """
        scores = {
            'name': self.calculate_name_similarity(clinic1.name, clinic2.name),
            'address': self.calculate_address_similarity(
                clinic1.address_line1 or "", clinic2.address_line1 or ""
            ),
            'phone': self.calculate_phone_similarity(
                clinic1.phone or "", clinic2.phone or ""
            ),
            'location': self.calculate_location_similarity(
                clinic1.city or "", clinic1.state or "", clinic1.zip_code or "",
                clinic2.city or "", clinic2.state or "", clinic2.zip_code or ""
            ),
            'taxonomy': self.calculate_taxonomy_similarity(
                clinic1.primary_taxonomy or "", clinic2.primary_taxonomy or ""
            ),
        }
        
        # Calculate weighted composite score
        composite = sum(
            scores[factor] * weight 
            for factor, weight in self.MATCH_WEIGHTS.items()
        )
        
        scores['composite'] = composite
        
        return scores
    
    def is_potential_duplicate(self, scores: Dict[str, float]) -> bool:
        """
        Determine if two clinics are potential duplicates based on similarity scores.
        
        Args:
            scores: Similarity scores dictionary
            
        Returns:
            True if potential duplicate
        """
        # Check individual thresholds first
        if scores['name'] >= self.THRESHOLDS['name_exact']:
            return True
        
        if scores['phone'] >= self.THRESHOLDS['phone_match'] and scores['phone'] > 0:
            return True
        
        # Check composite score
        if scores['composite'] >= self.THRESHOLDS['overall_match']:
            return True
        
        # Special case: high name + address similarity
        if (scores['name'] >= self.THRESHOLDS['name_fuzzy'] and 
            scores['address'] >= self.THRESHOLDS['address_fuzzy']):
            return True
        
        return False
    
    async def find_duplicate_candidates(
        self, 
        clinic_ids: Optional[List[int]] = None,
        batch_size: int = 1000
    ) -> List[Dict[str, Any]]:
        """
        Find potential duplicate clinic records.
        
        Args:
            clinic_ids: Specific clinic IDs to check (None for all)
            batch_size: Number of clinics to process per batch
            
        Returns:
            List of duplicate candidate pairs with similarity scores
        """
        duplicates = []
        
        # Build query
        query = select(Clinic).where(Clinic.is_active == True)
        if clinic_ids:
            query = query.where(Clinic.id.in_(clinic_ids))
        
        # Get all clinics to compare
        result = await self.session.execute(query)
        clinics = result.scalars().all()
        
        logger.info(f"Checking {len(clinics)} clinics for duplicates")
        
        # Compare each clinic with others
        processed_pairs = set()
        
        for i, clinic1 in enumerate(clinics):
            for j, clinic2 in enumerate(clinics[i+1:], i+1):
                # Skip self-comparison and already processed pairs
                pair_key = tuple(sorted([clinic1.id, clinic2.id]))
                if pair_key in processed_pairs:
                    continue
                
                processed_pairs.add(pair_key)
                
                # Calculate similarity scores
                scores = self.calculate_composite_similarity(clinic1, clinic2)
                
                # Check if potential duplicate
                if self.is_potential_duplicate(scores):
                    duplicate_info = {
                        'clinic1_id': clinic1.id,
                        'clinic1_npi': clinic1.npi,
                        'clinic1_name': clinic1.name,
                        'clinic2_id': clinic2.id,
                        'clinic2_npi': clinic2.npi,
                        'clinic2_name': clinic2.name,
                        'similarity_scores': scores,
                        'confidence': scores['composite'],
                        'match_reasons': self._get_match_reasons(scores),
                        'recommended_action': self._recommend_action(scores, clinic1, clinic2),
                        'created_at': datetime.utcnow()
                    }
                    
                    duplicates.append(duplicate_info)
        
        logger.info(f"Found {len(duplicates)} potential duplicate pairs")
        return duplicates
    
    def _get_match_reasons(self, scores: Dict[str, float]) -> List[str]:
        """Get list of reasons why records might be duplicates."""
        reasons = []
        
        if scores['name'] >= self.THRESHOLDS['name_exact']:
            reasons.append("Exact name match")
        elif scores['name'] >= self.THRESHOLDS['name_fuzzy']:
            reasons.append("Similar name")
        
        if scores['phone'] >= self.THRESHOLDS['phone_match'] and scores['phone'] > 0:
            reasons.append("Phone number match")
        
        if scores['address'] >= self.THRESHOLDS['address_exact']:
            reasons.append("Exact address match")
        elif scores['address'] >= self.THRESHOLDS['address_fuzzy']:
            reasons.append("Similar address")
        
        if scores['location'] > 0.8:
            reasons.append("Same location")
        
        if scores['taxonomy'] > 0:
            reasons.append("Same specialty")
        
        return reasons
    
    def _recommend_action(
        self, 
        scores: Dict[str, float], 
        clinic1: Clinic, 
        clinic2: Clinic
    ) -> str:
        """Recommend action for potential duplicate pair."""
        
        # High confidence - auto-merge candidates
        if scores['composite'] >= 0.95:
            return "auto_merge"
        
        # Exact name and phone match
        if (scores['name'] >= self.THRESHOLDS['name_exact'] and 
            scores['phone'] >= self.THRESHOLDS['phone_match'] and 
            scores['phone'] > 0):
            return "auto_merge"
        
        # Medium confidence - manual review
        if scores['composite'] >= 0.85:
            return "manual_review"
        
        # Lower confidence - flag for investigation
        return "investigate"
    
    async def merge_clinic_records(
        self, 
        primary_clinic_id: int, 
        duplicate_clinic_id: int,
        merge_metadata: Optional[Dict] = None
    ) -> Dict[str, Any]:
        """
        Merge duplicate clinic records, keeping the primary and archiving the duplicate.
        
        Args:
            primary_clinic_id: ID of clinic to keep
            duplicate_clinic_id: ID of clinic to merge/archive
            merge_metadata: Additional metadata about the merge
            
        Returns:
            Merge operation results
        """
        try:
            # Get both clinic records
            result = await self.session.execute(
                select(Clinic).where(Clinic.id.in_([primary_clinic_id, duplicate_clinic_id]))
            )
            clinics = {clinic.id: clinic for clinic in result.scalars().all()}
            
            if len(clinics) != 2:
                raise ETLProcessingError("Could not find both clinic records to merge")
            
            primary_clinic = clinics[primary_clinic_id]
            duplicate_clinic = clinics[duplicate_clinic_id]
            
            # Merge data from duplicate into primary
            merge_data = self._merge_clinic_data(primary_clinic, duplicate_clinic)
            
            # Update primary clinic with merged data
            await self.session.execute(
                update(Clinic)
                .where(Clinic.id == primary_clinic_id)
                .values(**merge_data)
            )
            
            # Archive the duplicate record
            await self.session.execute(
                update(Clinic)
                .where(Clinic.id == duplicate_clinic_id)
                .values(
                    is_active=False,
                    archived_at=datetime.utcnow(),
                    archived_reason='duplicate_merge',
                    merged_into_clinic_id=primary_clinic_id,
                    merge_metadata=merge_metadata or {}
                )
            )
            
            merge_result = {
                'primary_clinic_id': primary_clinic_id,
                'duplicate_clinic_id': duplicate_clinic_id,
                'merged_fields': list(merge_data.keys()),
                'merge_timestamp': datetime.utcnow(),
                'merge_metadata': merge_metadata
            }
            
            logger.info(f"Successfully merged clinic {duplicate_clinic_id} into {primary_clinic_id}")
            return merge_result
            
        except Exception as e:
            logger.error(f"Error merging clinics {primary_clinic_id}, {duplicate_clinic_id}: {str(e)}")
            raise
    
    def _merge_clinic_data(self, primary: Clinic, duplicate: Clinic) -> Dict[str, Any]:
        """
        Merge data from duplicate clinic into primary clinic.
        Prioritizes more complete/recent data.
        """
        merge_data = {}
        
        # Fields to potentially update
        mergeable_fields = [
            'address_line1', 'address_line2', 'city', 'state', 'zip_code',
            'phone', 'fax', 'email', 'website', 'description',
            'primary_taxonomy', 'specialties', 'medicare_participation',
            'annual_medicare_services', 'average_medicare_payment'
        ]
        
        for field in mergeable_fields:
            primary_value = getattr(primary, field)
            duplicate_value = getattr(duplicate, field)
            
            # Use duplicate value if primary is empty/null
            if not primary_value and duplicate_value:
                merge_data[field] = duplicate_value
            
            # For specialties, merge the lists
            elif field == 'specialties':
                if primary_value and duplicate_value:
                    # Merge and deduplicate specialty lists
                    combined = list(set((primary_value or []) + (duplicate_value or [])))
                    if combined != primary_value:
                        merge_data[field] = combined
        
        # Update metadata with merge information
        merge_info = {
            'merged_from_clinic_id': duplicate.id,
            'merged_from_npi': duplicate.npi,
            'merge_timestamp': datetime.utcnow().isoformat(),
            'data_sources': list(set([primary.data_source, duplicate.data_source]))
        }
        
        existing_metadata = primary.metadata or {}
        existing_metadata['merge_history'] = existing_metadata.get('merge_history', [])
        existing_metadata['merge_history'].append(merge_info)
        
        merge_data['metadata'] = existing_metadata
        merge_data['updated_at'] = datetime.utcnow()
        
        return merge_data


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.find_duplicate_candidates",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def find_duplicate_candidates(
    self, 
    clinic_ids: Optional[List[int]] = None,
    batch_size: int = 1000
) -> Dict[str, Any]:
    """
    Find potential duplicate clinic records using similarity matching.
    
    Args:
        clinic_ids: Specific clinic IDs to check (None for all)
        batch_size: Number of clinics to process per batch
        
    Returns:
        List of potential duplicate pairs with similarity scores
    """
    async def _find_duplicates():
        async with async_session_maker() as session:
            processor = DeduplicationProcessor(session)
            
            logger.info("Starting duplicate detection process")
            
            # Find duplicate candidates
            duplicates = await processor.find_duplicate_candidates(clinic_ids, batch_size)
            
            # Group by confidence level
            stats = {
                'total_duplicates_found': len(duplicates),
                'high_confidence': len([d for d in duplicates if d['confidence'] >= 0.95]),
                'medium_confidence': len([d for d in duplicates if 0.85 <= d['confidence'] < 0.95]),
                'low_confidence': len([d for d in duplicates if d['confidence'] < 0.85]),
                'auto_merge_candidates': len([d for d in duplicates if d['recommended_action'] == 'auto_merge']),
                'manual_review_needed': len([d for d in duplicates if d['recommended_action'] == 'manual_review']),
                'duplicates': duplicates[:100]  # Return first 100 for inspection
            }
            
            logger.info(f"Duplicate detection completed: {stats}")
            return stats
    
    return asyncio.run(_find_duplicates())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.merge_duplicate_records",
    max_retries=1,
    default_retry_delay=600,  # 10 minutes
)
def merge_duplicate_records(
    self, 
    merge_pairs: List[Dict[str, int]],
    auto_merge_only: bool = True
) -> Dict[str, Any]:
    """
    Merge duplicate clinic records based on provided pairs.
    
    Args:
        merge_pairs: List of dicts with 'primary_id' and 'duplicate_id'
        auto_merge_only: Only merge high-confidence pairs
        
    Returns:
        Merge operation results
    """
    async def _merge_duplicates():
        async with async_session_maker() as session:
            processor = DeduplicationProcessor(session)
            
            logger.info(f"Starting merge process for {len(merge_pairs)} pairs")
            
            stats = {
                'merge_attempts': 0,
                'successful_merges': 0,
                'failed_merges': 0,
                'skipped_merges': 0,
                'merge_results': []
            }
            
            for i, pair in enumerate(merge_pairs):
                primary_id = pair['primary_id']
                duplicate_id = pair['duplicate_id']
                
                try:
                    stats['merge_attempts'] += 1
                    
                    # If auto_merge_only, verify high confidence
                    if auto_merge_only:
                        # Re-calculate similarity to verify
                        result = await session.execute(
                            select(Clinic).where(Clinic.id.in_([primary_id, duplicate_id]))
                        )
                        clinics = {clinic.id: clinic for clinic in result.scalars().all()}
                        
                        if len(clinics) != 2:
                            stats['failed_merges'] += 1
                            continue
                        
                        scores = processor.calculate_composite_similarity(
                            clinics[primary_id], clinics[duplicate_id]
                        )
                        
                        if scores['composite'] < 0.95:
                            stats['skipped_merges'] += 1
                            logger.info(f"Skipping merge {primary_id}:{duplicate_id} - low confidence")
                            continue
                    
                    # Perform merge
                    merge_result = await processor.merge_clinic_records(
                        primary_id, duplicate_id,
                        merge_metadata={
                            'merge_method': 'automated_batch',
                            'confidence_threshold': 0.95 if auto_merge_only else 0.80
                        }
                    )
                    
                    stats['successful_merges'] += 1
                    stats['merge_results'].append(merge_result)
                    
                    # Update progress
                    self.update_progress(
                        i + 1,
                        len(merge_pairs),
                        f"Merged {stats['successful_merges']} records"
                    )
                    
                    # Commit after each merge
                    await session.commit()
                    
                except Exception as e:
                    stats['failed_merges'] += 1
                    logger.error(f"Failed to merge {primary_id}:{duplicate_id}: {str(e)}")
                    self.record_error(f"Merge failed: {str(e)}")
                    await session.rollback()
            
            logger.info(f"Merge process completed: {stats}")
            return stats
    
    return asyncio.run(_merge_duplicates())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.deduplicate_clinics",
    max_retries=1,
    default_retry_delay=1800,  # 30 minutes
)
def deduplicate_clinics(
    self,
    auto_merge_threshold: float = 0.95,
    batch_size: int = 1000
) -> Dict[str, Any]:
    """
    Complete deduplication process: find duplicates and merge high-confidence matches.
    
    Args:
        auto_merge_threshold: Confidence threshold for automatic merging
        batch_size: Batch size for processing
        
    Returns:
        Complete deduplication results
    """
    async def _deduplicate():
        logger.info("Starting complete deduplication process")
        
        # Step 1: Find duplicate candidates
        find_result = find_duplicate_candidates.apply_async(
            kwargs={'batch_size': batch_size},
            priority=7
        ).get()
        
        duplicates = find_result.get('duplicates', [])
        
        # Step 2: Extract high-confidence pairs for auto-merge
        auto_merge_pairs = []
        for dup in duplicates:
            if (dup['confidence'] >= auto_merge_threshold and 
                dup['recommended_action'] == 'auto_merge'):
                auto_merge_pairs.append({
                    'primary_id': dup['clinic1_id'],
                    'duplicate_id': dup['clinic2_id']
                })
        
        merge_results = {'successful_merges': 0, 'failed_merges': 0}
        
        # Step 3: Merge high-confidence duplicates
        if auto_merge_pairs:
            logger.info(f"Auto-merging {len(auto_merge_pairs)} high-confidence pairs")
            merge_results = merge_duplicate_records.apply_async(
                args=[auto_merge_pairs],
                kwargs={'auto_merge_only': True},
                priority=7
            ).get()
        
        # Combine results
        final_results = {
            'deduplication_completed': True,
            'duplicates_found': find_result['total_duplicates_found'],
            'high_confidence_duplicates': find_result['high_confidence'],
            'auto_merged': merge_results['successful_merges'],
            'merge_failures': merge_results['failed_merges'],
            'manual_review_needed': find_result['manual_review_needed'],
            'timestamp': datetime.utcnow()
        }
        
        logger.info(f"Deduplication process completed: {final_results}")
        return final_results
    
    return asyncio.run(_deduplicate())