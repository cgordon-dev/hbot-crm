"""
CMS Utilities

Utility functions for CMS data processing including PAC ID validation,
data transformation, and quality scoring.
"""

import re
from typing import Dict, List, Optional, Tuple


def validate_pac_id(pac_id: str) -> bool:
    """
    Validate PAC ID format.
    
    PAC IDs are typically 10-digit numeric identifiers used by CMS
    to track providers across different programs.
    
    Args:
        pac_id: PAC ID string
        
    Returns:
        True if format is valid, False otherwise
    """
    if not pac_id:
        return False
    
    # Remove any non-digits
    clean_pac_id = re.sub(r'\D', '', pac_id)
    
    # PAC IDs are typically 10 digits
    return len(clean_pac_id) == 10 and clean_pac_id.isdigit()


def format_pac_id(pac_id: str) -> Optional[str]:
    """
    Format PAC ID by removing non-digits and validating.
    
    Args:
        pac_id: Raw PAC ID string
        
    Returns:
        Formatted 10-digit PAC ID or None if invalid
    """
    if not pac_id:
        return None
    
    # Remove all non-digits
    clean_pac_id = re.sub(r'\D', '', pac_id)
    
    # Check length
    if len(clean_pac_id) != 10:
        return None
    
    return clean_pac_id


def validate_ccn(ccn: str) -> bool:
    """
    Validate CMS Certification Number (CCN) format.
    
    CCNs are 6-character identifiers where:
    - First 2 digits: State code
    - Next 4 characters: Facility identifier
    
    Args:
        ccn: CCN string
        
    Returns:
        True if format is valid, False otherwise
    """
    if not ccn or len(ccn) != 6:
        return False
    
    # First 2 characters should be digits (state code)
    # Last 4 can be alphanumeric
    return ccn[:2].isdigit() and ccn[2:].isalnum()


def parse_medicare_participation_status(status: str) -> Tuple[bool, bool]:
    """
    Parse Medicare participation status string.
    
    Args:
        status: Participation status string
        
    Returns:
        Tuple of (participating, accepts_assignment)
    """
    if not status:
        return False, False
    
    status_lower = status.lower().strip()
    
    # Common status values
    participating_indicators = ["y", "yes", "participating", "par"]
    assignment_indicators = ["assignment", "assign"]
    
    participating = any(indicator in status_lower for indicator in participating_indicators)
    accepts_assignment = any(indicator in status_lower for indicator in assignment_indicators)
    
    return participating, accepts_assignment


def normalize_specialty_code(specialty_code: str) -> Optional[str]:
    """
    Normalize specialty code format.
    
    Args:
        specialty_code: Raw specialty code
        
    Returns:
        Normalized specialty code or None if invalid
    """
    if not specialty_code:
        return None
    
    # Remove spaces and convert to uppercase
    clean_code = specialty_code.strip().upper()
    
    # Specialty codes are typically 2-3 digits
    if clean_code.isdigit() and 2 <= len(clean_code) <= 3:
        return clean_code.zfill(3)  # Pad to 3 digits
    
    return clean_code


def get_specialty_description(specialty_code: str) -> Optional[str]:
    """
    Get human-readable description for specialty code.
    
    Args:
        specialty_code: CMS specialty code
        
    Returns:
        Specialty description or None if unknown
    """
    # Common CMS specialty codes
    specialty_map = {
        "01": "General Practice",
        "02": "General Surgery", 
        "03": "Allergy/Immunology",
        "04": "Otolaryngology",
        "05": "Anesthesiology",
        "06": "Cardiology",
        "07": "Dermatology",
        "08": "Family Practice",
        "09": "Interventional Pain Management",
        "10": "Gastroenterology",
        "11": "Internal Medicine",
        "12": "Osteopathic Manipulative Medicine",
        "13": "Neurology",
        "14": "Neurosurgery",
        "15": "Speech Language Pathology",
        "16": "Obstetrics/Gynecology",
        "17": "Hospice and Palliative Care",
        "18": "Ophthalmology",
        "19": "Oral Surgery (dentists only)",
        "20": "Orthopedic Surgery",
        "21": "Cardiac Electrophysiology",
        "22": "Pathology",
        "23": "Sports Medicine",
        "24": "Plastic and Reconstructive Surgery",
        "25": "Physical Medicine and Rehabilitation",
        "26": "Psychiatry",
        "27": "Geriatric Psychiatry",
        "28": "Colorectal Surgery (formerly proctology)",
        "29": "Pulmonary Disease",
        "30": "Diagnostic Radiology",
        "31": "Interventional Radiology",
        "32": "Anesthesiologist Assistants",
        "33": "Thoracic Surgery",
        "34": "Urology",
        "35": "Chiropractic",
        "36": "Nuclear Medicine",
        "37": "Pediatric Medicine",
        "38": "Geriatric Medicine",
        "39": "Nephrology",
        "40": "Hand Surgery",
        "41": "Optometry",
        "42": "Certified Nurse Midwife",
        "43": "CRNA",
        "44": "Infectious Disease",
        "45": "Mammography Screening Center",
        "46": "Endocrinology",
        "47": "Independent Diagnostic Testing Facility",
        "48": "Podiatry",
        "49": "Ambulatory Surgical Center",
        "50": "Nurse Practitioner",
        "62": "Psychologist (Clinical)",
        "64": "Audiologist",
        "65": "Physical Therapist",
        "67": "Occupational Therapist",
        "68": "Clinical Psychologist",
        "69": "Clinical Laboratory",
        "70": "Multispecialty Clinic/Group Practice",
        "72": "Pain Management",
        "73": "Mass Immunization Roster Biller",
        "74": "Radiation Therapy Centers",
        "75": "Slide Preparation Facilities",
        "76": "Peripheral Vascular Disease",
        "77": "Vascular Surgery",
        "78": "Cardiac Surgery",
        "79": "Addiction Medicine",
        "80": "Licensed Clinical Social Worker",
        "81": "Critical Care (Intensivists)",
        "82": "Hematology",
        "83": "Hematology/Oncology",
        "84": "Preventive Medicine",
        "85": "Maxillofacial Surgery",
        "86": "Neuropsychiatry",
        "87": "All Other Suppliers",
        "88": "Unknown Supplier/Provider",
        "89": "Certified Clinical Nurse Specialist",
        "90": "Medical Oncology",
        "91": "Surgical Oncology",
        "92": "Radiation Oncology",
        "93": "Emergency Medicine",
        "94": "Interventional Cardiology",
        "95": "Independent Physiological Laboratory",
        "96": "Optician",
        "97": "Physician Assistant",
        "98": "Gynecologist/Oncologist",
        "99": "Unknown Physician Specialty"
    }
    
    return specialty_map.get(specialty_code)


def calculate_cms_quality_score(quality_metrics: List[Dict]) -> float:
    """
    Calculate overall quality score from CMS quality metrics.
    
    Args:
        quality_metrics: List of quality metric dictionaries
        
    Returns:
        Overall quality score (0-100)
    """
    if not quality_metrics:
        return 0.0
    
    scores = []
    
    for metric in quality_metrics:
        score = metric.get("score")
        performance_rate = metric.get("performance_rate")
        
        # Try to extract numeric score
        numeric_score = None
        
        if isinstance(score, (int, float)):
            numeric_score = float(score)
        elif isinstance(score, str):
            # Handle percentage strings
            if score.endswith('%'):
                try:
                    numeric_score = float(score.rstrip('%'))
                except ValueError:
                    pass
            else:
                try:
                    numeric_score = float(score)
                except ValueError:
                    pass
        
        # Fall back to performance rate
        if numeric_score is None and isinstance(performance_rate, (int, float)):
            numeric_score = float(performance_rate)
        
        if numeric_score is not None:
            scores.append(numeric_score)
    
    if not scores:
        return 0.0
    
    # Calculate weighted average (equal weights for now)
    return sum(scores) / len(scores)


def calculate_hbot_relevance_score(provider_data: Dict) -> int:
    """
    Calculate HBOT relevance score for CMS provider.
    
    Scoring factors:
    - Wound care specialty: +40 points
    - Hyperbaric medicine: +50 points
    - Hospital/facility: +20 points
    - Plastic surgery: +25 points
    - Podiatry: +25 points
    - Endocrinology/diabetes: +30 points
    - High utilization: +10 points
    - Quality metrics: +10 points
    - Medicare participation: +5 points
    
    Args:
        provider_data: Provider data dictionary
        
    Returns:
        HBOT relevance score (0-100)
    """
    score = 0
    
    # Check specialties
    specialty_info = provider_data.get("specialty_info", [])
    specialty_descriptions = []
    
    for specialty in specialty_info:
        if isinstance(specialty, dict):
            desc = specialty.get("specialty_description", "")
        else:
            desc = getattr(specialty, "specialty_description", "")
        
        if desc:
            specialty_descriptions.append(desc.lower())
    
    # High-value specialties
    wound_care_keywords = ["wound", "hyperbaric", "hbot", "ulcer", "pressure sore"]
    if any(keyword in desc for desc in specialty_descriptions for keyword in wound_care_keywords):
        score += 40
    
    plastic_surgery_keywords = ["plastic", "reconstructive"]
    if any(keyword in desc for desc in specialty_descriptions for keyword in plastic_surgery_keywords):
        score += 25
    
    podiatry_keywords = ["podiatry", "foot", "ankle"]
    if any(keyword in desc for desc in specialty_descriptions for keyword in podiatry_keywords):
        score += 25
    
    diabetes_keywords = ["endocrinology", "diabetes", "metabolic"]
    if any(keyword in desc for desc in specialty_descriptions for keyword in diabetes_keywords):
        score += 30
    
    # Provider type bonus
    provider_type = provider_data.get("provider_type", "").lower()
    if "hospital" in provider_type or "facility" in provider_type or "center" in provider_type:
        score += 20
    
    # Utilization bonus
    utilization_data = provider_data.get("utilization_data")
    if utilization_data:
        total_services = None
        if isinstance(utilization_data, dict):
            total_services = utilization_data.get("total_services")
        else:
            total_services = getattr(utilization_data, "total_services", None)
        
        if total_services and total_services > 1000:  # High volume provider
            score += 10
    
    # Quality metrics bonus
    quality_metrics = provider_data.get("quality_metrics", [])
    if quality_metrics:
        quality_score = calculate_cms_quality_score(quality_metrics)
        if quality_score > 80:  # High quality provider
            score += 10
    
    # Medicare participation bonus
    participation_info = provider_data.get("participation_info")
    if participation_info:
        participating = False
        if isinstance(participation_info, dict):
            participating = participation_info.get("participating_in_medicare", False)
        else:
            participating = getattr(participation_info, "participating_in_medicare", False)
        
        if participating:
            score += 5
    
    # Cap at 100
    return min(score, 100)


def extract_state_from_cms_address(address_data: Dict) -> Optional[str]:
    """Extract and normalize state code from CMS address data."""
    if not address_data:
        return None
    
    state = address_data.get("state")
    if not state:
        return None
    
    # State should already be a 2-letter code in CMS data
    state = state.strip().upper()
    
    if len(state) == 2 and state.isalpha():
        return state
    
    return None


def normalize_cms_phone(phone: str) -> Optional[str]:
    """Normalize phone number from CMS data."""
    if not phone:
        return None
    
    # Remove all non-digits
    digits = re.sub(r'\D', '', phone)
    
    # Remove leading 1 if present
    if len(digits) == 11 and digits.startswith('1'):
        digits = digits[1:]
    
    # Check for valid 10-digit US phone number
    if len(digits) != 10:
        return None
    
    # Format as (XXX) XXX-XXXX
    return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"


def extract_zip_from_cms_address(address_data: Dict) -> Optional[str]:
    """Extract and normalize ZIP code from CMS address data."""
    if not address_data:
        return None
    
    zip_code = address_data.get("zip_code")
    if not zip_code:
        return None
    
    # Extract first 5 digits
    match = re.match(r'(\d{5})', str(zip_code))
    return match.group(1) if match else None


def get_wound_care_keywords() -> List[str]:
    """Get list of wound care related keywords for filtering."""
    return [
        "wound",
        "hyperbaric", 
        "hbot",
        "ulcer",
        "pressure sore",
        "diabetic foot",
        "burn",
        "plastic surgery",
        "reconstructive surgery",
        "podiatry",
        "vascular surgery",
        "endocrinology",
        "diabetes"
    ]


def parse_cms_date(date_str: str) -> Optional[str]:
    """Parse various CMS date formats to ISO format."""
    if not date_str:
        return None
    
    # Common CMS date formats
    date_formats = [
        "%Y-%m-%d",        # ISO format
        "%m/%d/%Y",        # MM/DD/YYYY
        "%m-%d-%Y",        # MM-DD-YYYY
        "%Y%m%d",          # YYYYMMDD
        "%m/%d/%y",        # MM/DD/YY
        "%m-%d-%y"         # MM-DD-YY
    ]
    
    from datetime import datetime
    
    for fmt in date_formats:
        try:
            parsed_date = datetime.strptime(date_str.strip(), fmt)
            return parsed_date.date().isoformat()
        except ValueError:
            continue
    
    return None