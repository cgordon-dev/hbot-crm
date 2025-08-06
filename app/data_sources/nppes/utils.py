"""
NPPES Utilities

Utility functions for NPPES data processing including NPI validation,
checksum verification, and data transformation.
"""

import re
from typing import List, Optional


def validate_npi_checksum(npi: str) -> bool:
    """
    Validate NPI checksum using the Luhn algorithm.
    
    The NPI checksum is calculated using a modified Luhn algorithm:
    1. Double the value of alternate digits beginning with the rightmost digit
    2. Add the individual digits of products plus unaffected digits
    3. Subtract the total from the next higher number ending in zero
    4. This is the check digit
    
    Args:
        npi: 10-digit NPI number as string
        
    Returns:
        True if checksum is valid, False otherwise
    """
    if not npi or len(npi) != 10 or not npi.isdigit():
        return False
    
    # Convert to list of integers
    digits = [int(d) for d in npi]
    
    # Apply Luhn algorithm starting from rightmost digit (excluding check digit)
    total = 0
    for i in range(8, -1, -1):  # Process digits 0-8 (9th digit is check digit)
        digit = digits[i]
        
        # Double every other digit starting from the right (position 1, 3, 5, etc.)
        if (9 - i) % 2 == 0:  # Even positions from right (0-indexed)
            digit *= 2
            if digit > 9:
                digit = digit // 10 + digit % 10  # Sum individual digits
        
        total += digit
    
    # Calculate check digit
    check_digit = (10 - (total % 10)) % 10
    
    # Compare with actual check digit (last digit)
    return check_digit == digits[9]


def format_npi(npi: str) -> Optional[str]:
    """
    Format NPI by removing non-digits and validating length.
    
    Args:
        npi: Raw NPI string
        
    Returns:
        Formatted 10-digit NPI or None if invalid
    """
    if not npi:
        return None
    
    # Remove all non-digits
    clean_npi = re.sub(r'\D', '', npi)
    
    # Check length
    if len(clean_npi) != 10:
        return None
    
    return clean_npi


def is_individual_provider(entity_type_code: int) -> bool:
    """Check if entity type represents an individual provider."""
    return entity_type_code == 1


def is_organization_provider(entity_type_code: int) -> bool:
    """Check if entity type represents an organization provider."""
    return entity_type_code == 2


def extract_state_from_address(address_data: dict) -> Optional[str]:
    """Extract state code from NPPES address data."""
    if not address_data:
        return None
    
    state = address_data.get('state') or address_data.get('state_name')
    if not state:
        return None
    
    # Convert state name to code if needed
    state_mapping = {
        'alabama': 'AL', 'alaska': 'AK', 'arizona': 'AZ', 'arkansas': 'AR',
        'california': 'CA', 'colorado': 'CO', 'connecticut': 'CT', 'delaware': 'DE',
        'florida': 'FL', 'georgia': 'GA', 'hawaii': 'HI', 'idaho': 'ID',
        'illinois': 'IL', 'indiana': 'IN', 'iowa': 'IA', 'kansas': 'KS',
        'kentucky': 'KY', 'louisiana': 'LA', 'maine': 'ME', 'maryland': 'MD',
        'massachusetts': 'MA', 'michigan': 'MI', 'minnesota': 'MN', 'mississippi': 'MS',
        'missouri': 'MO', 'montana': 'MT', 'nebraska': 'NE', 'nevada': 'NV',
        'new hampshire': 'NH', 'new jersey': 'NJ', 'new mexico': 'NM', 'new york': 'NY',
        'north carolina': 'NC', 'north dakota': 'ND', 'ohio': 'OH', 'oklahoma': 'OK',
        'oregon': 'OR', 'pennsylvania': 'PA', 'rhode island': 'RI', 'south carolina': 'SC',
        'south dakota': 'SD', 'tennessee': 'TN', 'texas': 'TX', 'utah': 'UT',
        'vermont': 'VT', 'virginia': 'VA', 'washington': 'WA', 'west virginia': 'WV',
        'wisconsin': 'WI', 'wyoming': 'WY', 'district of columbia': 'DC'
    }
    
    state_lower = state.lower().strip()
    
    # Return as-is if already a 2-letter code
    if len(state) == 2 and state.isupper():
        return state
    
    # Look up in mapping
    return state_mapping.get(state_lower, state.upper()[:2])


def normalize_phone_number(phone: str) -> Optional[str]:
    """Normalize phone number to standard format."""
    if not phone:
        return None
    
    # Remove all non-digits
    digits = re.sub(r'\D', '', phone)
    
    # Remove leading 1 if present (US country code)
    if len(digits) == 11 and digits.startswith('1'):
        digits = digits[1:]
    
    # Check for valid 10-digit US phone number
    if len(digits) != 10:
        return None
    
    # Format as (XXX) XXX-XXXX
    return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"


def extract_zip_code(postal_code: str) -> Optional[str]:
    """Extract and normalize ZIP code."""
    if not postal_code:
        return None
    
    # Remove spaces and hyphens
    clean_zip = re.sub(r'[\s\-]', '', postal_code)
    
    # Extract first 5 digits
    match = re.match(r'(\d{5})', clean_zip)
    return match.group(1) if match else None


def get_taxonomy_specialty(taxonomy_code: str) -> Optional[str]:
    """Get human-readable specialty from taxonomy code."""
    # Common healthcare taxonomy codes and their specialties
    taxonomy_map = {
        # Physicians
        '163W00000X': 'Wound Specialist',
        '163WW0000X': 'Wound Care Management',
        '163WW0101X': 'Hyperbaric Medicine',
        '207K00000X': 'Allergy & Immunology',
        '207L00000X': 'Anesthesiology',
        '207N00000X': 'Dermatology',
        '207P00000X': 'Emergency Medicine',
        '207Q00000X': 'Family Medicine',
        '207R00000X': 'Internal Medicine',
        '207T00000X': 'Neurological Surgery',
        '207U00000X': 'Nuclear Medicine',
        '207V00000X': 'Obstetrics & Gynecology',
        '207X00000X': 'Orthopaedic Surgery',
        '207Y00000X': 'Otolaryngology',
        '208000000X': 'Pediatrics',
        '208100000X': 'Physical Medicine & Rehabilitation',
        '208200000X': 'Plastic Surgery',
        '208600000X': 'Surgery',
        '208800000X': 'Urology',
        
        # Facilities
        '261QA1903X': 'Ambulatory Surgery Center',
        '261QH0100X': 'Hyperbaric Medicine Clinic',
        '261QW0200X': 'Wound Care Center',
        '273100000X': 'Psychiatric Hospital',
        '273R00000X': 'Rehabilitation Hospital',
        '282E00000X': 'Home Health Agency',
        '282N00000X': 'General Acute Care Hospital',
        '283Q00000X': 'Psychiatric Residential Treatment Facility',
        '284300000X': 'Special Hospital',
        
        # Allied Health
        '225100000X': 'Physical Therapist',
        '225200000X': 'Physical Therapy Assistant',
        '225400000X': 'Rehabilitation Practitioner',
        '225500000X': 'Specialist/Technologist',
        '225600000X': 'Occupational Therapist',
        '225700000X': 'Occupational Therapy Assistant',
        '225800000X': 'Respiratory Therapist',
        '225A00000X': 'Music Therapist',
        '225B00000X': 'Pulmonary Function Technologist',
        '225C00000X': 'Rehabilitation Counselor',
        '225X00000X': 'Occupational Therapy Assistant',
    }
    
    return taxonomy_map.get(taxonomy_code)


def calculate_hbot_score(provider_data: dict) -> int:
    """
    Calculate HBOT potential score based on provider characteristics.
    
    Scoring factors:
    - Wound care taxonomy: +40 points
    - Hyperbaric medicine: +50 points  
    - Hospital/facility: +20 points
    - Diabetes/endocrinology: +30 points
    - Podiatry: +25 points
    - Plastic surgery: +20 points
    - Rehabilitation: +15 points
    - Geographic factors: +/-10 points
    
    Args:
        provider_data: Provider data dictionary
        
    Returns:
        HBOT potential score (0-100)
    """
    score = 0
    taxonomies = provider_data.get('taxonomies', [])
    
    if not taxonomies:
        return 0
    
    # Extract taxonomy codes and descriptions
    taxonomy_codes = []
    taxonomy_descriptions = []
    
    for taxonomy in taxonomies:
        if isinstance(taxonomy, dict):
            code = taxonomy.get('code', '')
            desc = taxonomy.get('desc', '')
        else:
            code = getattr(taxonomy, 'code', '')
            desc = getattr(taxonomy, 'desc', '')
        
        taxonomy_codes.append(code.upper())
        taxonomy_descriptions.append(desc.lower() if desc else '')
    
    # High-value specialties
    if '163WW0101X' in taxonomy_codes:  # Hyperbaric Medicine
        score += 50
    elif any('163W' in code for code in taxonomy_codes):  # Wound Specialist
        score += 40
    elif '261QH0100X' in taxonomy_codes:  # Hyperbaric Medicine Clinic
        score += 45
    elif '261QW0200X' in taxonomy_codes:  # Wound Care Center  
        score += 40
    
    # Medium-value specialties
    diabetes_keywords = ['diabetes', 'endocrin', 'metabolic']
    if any(keyword in desc for desc in taxonomy_descriptions for keyword in diabetes_keywords):
        score += 30
    
    podiatry_codes = ['213E', '213EP', '213ER', '213ES']
    if any(code.startswith(pod) for code in taxonomy_codes for pod in podiatry_codes):
        score += 25
    
    # Plastic surgery
    if any(code.startswith('208200') for code in taxonomy_codes):
        score += 20
    
    # Hospital/facility bonus
    facility_prefixes = ['261Q', '273', '282', '283', '284']
    if any(code.startswith(prefix) for code in taxonomy_codes for prefix in facility_prefixes):
        score += 20
    
    # Rehabilitation
    rehab_keywords = ['rehab', 'physical medicine', 'physical therapy']
    if any(keyword in desc for desc in taxonomy_descriptions for keyword in rehab_keywords):
        score += 15
    
    # Other wound-related keywords
    wound_keywords = ['wound', 'ulcer', 'pressure sore', 'burn']
    if any(keyword in desc for desc in taxonomy_descriptions for keyword in wound_keywords):
        score += 20
    
    # General surgery bonus
    if any(code.startswith('208600') for code in taxonomy_codes):
        score += 10
    
    # Cap at 100
    return min(score, 100)


def get_primary_specialty_keywords() -> List[str]:
    """Get list of keywords for identifying primary HBOT-relevant specialties."""
    return [
        'hyperbaric',
        'wound care',
        'wound management', 
        'diabetic foot',
        'pressure ulcer',
        'burn care',
        'plastic surgery',
        'vascular surgery',
        'podiatry',
        'endocrinology',
        'diabetes',
        'rehabilitation',
        'physical medicine'
    ]