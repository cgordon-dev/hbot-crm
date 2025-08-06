"""
Data Processing Pipeline Tasks

This module contains Celery tasks for data processing including deduplication,
validation, normalization, geocoding, and lead scoring.
"""

from .deduplication import *
from .validation import *
from .geocoding import *
from .lead_scoring import *

__all__ = [
    # Deduplication tasks
    "deduplicate_clinics",
    "find_duplicate_candidates",
    "merge_duplicate_records",
    "validate_merges",
    
    # Validation tasks
    "validate_clinic_data",
    "validate_addresses",
    "validate_contact_info",
    "quality_score_clinics",
    
    # Geocoding tasks
    "geocode_clinic_addresses",
    "batch_geocode_addresses",
    "validate_coordinates",
    
    # Lead scoring tasks
    "calculate_hbot_potential_scores",
    "update_lead_rankings",
    "identify_high_value_leads",
]