"""
SuiteCRM Data Mapping Layer

Handles field mapping, data transformation, and validation between
ClinicLead and SuiteCRM schemas with custom field handling and 
conflict resolution strategies.
"""

import re
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Union
from decimal import Decimal

import structlog
from pydantic import BaseModel, Field, field_validator

from app.models.clinic import Clinic
from app.models.lead import LeadScore
from .config import SuiteCRMConfig

logger = structlog.get_logger(__name__)


class MappingValidationError(Exception):
    """Data mapping validation error."""
    pass


class ConflictResolutionStrategy:
    """Strategies for resolving data conflicts during synchronization."""
    
    LAST_WRITER_WINS = "last_writer_wins"
    SUITECRM_WINS = "suitecrm_wins"
    CLINICLEAD_WINS = "cliniclead_wins"
    MANUAL_RESOLUTION = "manual_resolution"


class DataTransformationRules:
    """Rules for transforming data between systems."""
    
    @staticmethod
    def normalize_phone(phone: Optional[str]) -> Optional[str]:
        """Normalize phone number format."""
        if not phone:
            return None
        
        # Remove all non-digit characters
        digits = re.sub(r'\D', '', phone)
        
        # Format as (XXX) XXX-XXXX for US numbers
        if len(digits) == 10:
            return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
        elif len(digits) == 11 and digits.startswith('1'):
            return f"({digits[1:4]}) {digits[4:7]}-{digits[7:]}"
        
        # Return original if can't format
        return phone
    
    @staticmethod
    def normalize_email(email: Optional[str]) -> Optional[str]:
        """Normalize email address."""
        if not email:
            return None
        return email.lower().strip()
    
    @staticmethod
    def normalize_website(website: Optional[str]) -> Optional[str]:
        """Normalize website URL."""
        if not website:
            return None
        
        website = website.strip()
        if not website.startswith(('http://', 'https://')):
            website = f"https://{website}"
        
        return website
    
    @staticmethod
    def format_currency(amount: Optional[Union[str, int, float, Decimal]]) -> Optional[str]:
        """Format currency amount."""
        if amount is None:
            return None
        
        try:
            amount_decimal = Decimal(str(amount))
            return f"{amount_decimal:,.2f}"
        except (ValueError, TypeError):
            return None
    
    @staticmethod
    def format_date(date_value: Optional[Union[str, datetime]]) -> Optional[str]:
        """Format date for SuiteCRM."""
        if not date_value:
            return None
        
        if isinstance(date_value, str):
            try:
                date_value = datetime.fromisoformat(date_value.replace('Z', '+00:00'))
            except ValueError:
                return None
        
        if isinstance(date_value, datetime):
            return date_value.strftime('%Y-%m-%d %H:%M:%S')
        
        return None
    
    @staticmethod
    def format_boolean(value: Optional[Union[bool, str, int]]) -> Optional[str]:
        """Format boolean for SuiteCRM."""
        if value is None:
            return None
        
        if isinstance(value, bool):
            return "1" if value else "0"
        elif isinstance(value, str):
            return "1" if value.lower() in ('true', 'yes', '1') else "0"
        elif isinstance(value, int):
            return "1" if value else "0"
        
        return "0"


class ClinicToSuiteCRMMapper:
    """Maps ClinicLead clinic data to SuiteCRM format."""
    
    def __init__(self, config: SuiteCRMConfig):
        self.config = config
        self.field_mapping = config.field_mapping
        self.transform = DataTransformationRules()
    
    def map_clinic_to_lead(self, clinic: Clinic, lead_score: Optional[LeadScore] = None) -> Dict[str, Any]:
        """
        Map ClinicLead clinic to SuiteCRM lead format.
        
        Args:
            clinic: ClinicLead clinic instance
            lead_score: Associated lead score if available
            
        Returns:
            SuiteCRM lead data
        """
        # Get base field mapping
        mapping = self.config.get_field_mapping_for_module("leads")
        
        # Build SuiteCRM lead data
        lead_data = {}
        
        # Map standard fields
        if clinic.name:
            lead_data["first_name"] = ""
            lead_data["last_name"] = clinic.name
        
        if clinic.phone:
            lead_data["phone_work"] = self.transform.normalize_phone(clinic.phone)
        
        if clinic.email:
            lead_data["email1"] = self.transform.normalize_email(clinic.email)
        
        if clinic.website:
            lead_data["website"] = self.transform.normalize_website(clinic.website)
        
        # Address mapping
        if clinic.address_line1:
            lead_data["primary_address_street"] = clinic.address_line1
        
        if clinic.address_city:
            lead_data["primary_address_city"] = clinic.address_city
        
        if clinic.address_state:
            lead_data["primary_address_state"] = clinic.address_state
        
        if clinic.address_postal_code:
            lead_data["primary_address_postalcode"] = clinic.address_postal_code
        
        if clinic.address_country:
            lead_data["primary_address_country"] = clinic.address_country
        
        # Description and notes
        if clinic.description:
            lead_data["description"] = clinic.description
        
        # Lead source mapping
        lead_source = self.field_mapping.lead_source_mapping.get(clinic.source or "manual", "Other")
        lead_data["lead_source"] = lead_source
        
        # Default lead status
        lead_data["status"] = "New"
        
        # Custom fields for HBOT scoring
        custom_fields = self.field_mapping.custom_fields
        
        if lead_score:
            lead_data[custom_fields["hbot_score"]] = str(lead_score.score)
            lead_data[custom_fields["lead_tier"]] = lead_score.get_score_category()
            
            # Calculate conversion probability based on score
            if lead_score.score >= 80:
                conversion_prob = "High"
            elif lead_score.score >= 60:
                conversion_prob = "Medium"
            else:
                conversion_prob = "Low"
            
            lead_data[custom_fields["conversion_probability"]] = conversion_prob
            
            # Add primary scoring factors
            primary_factors = lead_score.get_primary_factors(3)
            if primary_factors:
                factor_text = ", ".join([f"{name}: {value}" for name, value in primary_factors])
                lead_data["description"] = f"{lead_data.get('description', '')}\n\nHBOT Scoring Factors: {factor_text}".strip()
        
        # Data source tracking
        lead_data[custom_fields["data_source"]] = f"ClinicLead ({clinic.source or 'manual'})"
        lead_data[custom_fields["last_sync"]] = self.transform.format_date(datetime.utcnow())
        
        # Timestamps
        if clinic.created_at:
            lead_data["date_entered"] = self.transform.format_date(clinic.created_at)
        
        if clinic.updated_at:
            lead_data["date_modified"] = self.transform.format_date(clinic.updated_at)
        
        return lead_data
    
    def map_clinic_to_account(self, clinic: Clinic) -> Dict[str, Any]:
        """
        Map ClinicLead clinic to SuiteCRM account format.
        
        Args:
            clinic: ClinicLead clinic instance
            
        Returns:
            SuiteCRM account data
        """
        account_data = {}
        
        # Basic fields
        if clinic.name:
            account_data["name"] = clinic.name
        
        if clinic.phone:
            account_data["phone_office"] = self.transform.normalize_phone(clinic.phone)
        
        if clinic.email:
            account_data["email1"] = self.transform.normalize_email(clinic.email)
        
        if clinic.website:
            account_data["website"] = self.transform.normalize_website(clinic.website)
        
        # Address mapping
        if clinic.address_line1:
            account_data["billing_address_street"] = clinic.address_line1
        
        if clinic.address_city:
            account_data["billing_address_city"] = clinic.address_city
        
        if clinic.address_state:
            account_data["billing_address_state"] = clinic.address_state
        
        if clinic.address_postal_code:
            account_data["billing_address_postalcode"] = clinic.address_postal_code
        
        if clinic.address_country:
            account_data["billing_address_country"] = clinic.address_country
        
        # Industry and type
        account_data["industry"] = "Healthcare"
        account_data["account_type"] = "Prospect"
        
        # Description
        if clinic.description:
            account_data["description"] = clinic.description
        
        # Custom fields
        custom_fields = self.field_mapping.custom_fields
        account_data[custom_fields["data_source"]] = f"ClinicLead ({clinic.source or 'manual'})"
        account_data[custom_fields["last_sync"]] = self.transform.format_date(datetime.utcnow())
        
        return account_data
    
    def map_clinic_to_contact(self, clinic: Clinic, contact_name: Optional[str] = None) -> Dict[str, Any]:
        """
        Map ClinicLead clinic to SuiteCRM contact format.
        
        Args:
            clinic: ClinicLead clinic instance
            contact_name: Contact name if different from clinic name
            
        Returns:
            SuiteCRM contact data
        """
        contact_data = {}
        
        # Name parsing
        name_to_use = contact_name or clinic.name or "Unknown Contact"
        name_parts = name_to_use.split()
        
        if len(name_parts) >= 2:
            contact_data["first_name"] = " ".join(name_parts[:-1])
            contact_data["last_name"] = name_parts[-1]
        else:
            contact_data["first_name"] = ""
            contact_data["last_name"] = name_to_use
        
        # Communication details
        if clinic.phone:
            contact_data["phone_work"] = self.transform.normalize_phone(clinic.phone)
        
        if clinic.email:
            contact_data["email1"] = self.transform.normalize_email(clinic.email)
        
        # Address (primary)
        if clinic.address_line1:
            contact_data["primary_address_street"] = clinic.address_line1
        
        if clinic.address_city:
            contact_data["primary_address_city"] = clinic.address_city
        
        if clinic.address_state:
            contact_data["primary_address_state"] = clinic.address_state
        
        if clinic.address_postal_code:
            contact_data["primary_address_postalcode"] = clinic.address_postal_code
        
        if clinic.address_country:
            contact_data["primary_address_country"] = clinic.address_country
        
        # Professional details
        contact_data["title"] = "Healthcare Professional"
        contact_data["department"] = "Administration"
        
        # Description
        if clinic.description:
            contact_data["description"] = f"Contact from {clinic.name}: {clinic.description}"
        
        # Custom fields
        custom_fields = self.field_mapping.custom_fields
        contact_data[custom_fields["data_source"]] = f"ClinicLead ({clinic.source or 'manual'})"
        contact_data[custom_fields["last_sync"]] = self.transform.format_date(datetime.utcnow())
        
        return contact_data


class SuiteCRMToClinicMapper:
    """Maps SuiteCRM data back to ClinicLead format."""
    
    def __init__(self, config: SuiteCRMConfig):
        self.config = config
        self.field_mapping = config.field_mapping
        self.transform = DataTransformationRules()
    
    def map_lead_to_clinic_data(self, lead_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Map SuiteCRM lead data to ClinicLead clinic format.
        
        Args:
            lead_data: SuiteCRM lead data
            
        Returns:
            ClinicLead clinic data
        """
        clinic_data = {}
        
        # Name mapping
        first_name = lead_data.get("first_name", "").strip()
        last_name = lead_data.get("last_name", "").strip()
        
        if first_name and last_name:
            clinic_data["name"] = f"{first_name} {last_name}".strip()
        elif last_name:
            clinic_data["name"] = last_name
        elif first_name:
            clinic_data["name"] = first_name
        
        # Communication
        if lead_data.get("phone_work"):
            clinic_data["phone"] = lead_data["phone_work"]
        
        if lead_data.get("email1"):
            clinic_data["email"] = lead_data["email1"]
        
        if lead_data.get("website"):
            clinic_data["website"] = lead_data["website"]
        
        # Address
        if lead_data.get("primary_address_street"):
            clinic_data["address_line1"] = lead_data["primary_address_street"]
        
        if lead_data.get("primary_address_city"):
            clinic_data["address_city"] = lead_data["primary_address_city"]
        
        if lead_data.get("primary_address_state"):
            clinic_data["address_state"] = lead_data["primary_address_state"]
        
        if lead_data.get("primary_address_postalcode"):
            clinic_data["address_postal_code"] = lead_data["primary_address_postalcode"]
        
        if lead_data.get("primary_address_country"):
            clinic_data["address_country"] = lead_data["primary_address_country"]
        
        # Description
        if lead_data.get("description"):
            clinic_data["description"] = lead_data["description"]
        
        # Source mapping
        lead_source = lead_data.get("lead_source", "")
        source_mapping = {v: k for k, v in self.field_mapping.lead_source_mapping.items()}
        clinic_data["source"] = source_mapping.get(lead_source, "suitecrm")
        
        return clinic_data
    
    def map_account_to_clinic_data(self, account_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Map SuiteCRM account data to ClinicLead clinic format.
        
        Args:
            account_data: SuiteCRM account data
            
        Returns:
            ClinicLead clinic data
        """
        clinic_data = {}
        
        # Name
        if account_data.get("name"):
            clinic_data["name"] = account_data["name"]
        
        # Communication
        if account_data.get("phone_office"):
            clinic_data["phone"] = account_data["phone_office"]
        
        if account_data.get("email1"):
            clinic_data["email"] = account_data["email1"]
        
        if account_data.get("website"):
            clinic_data["website"] = account_data["website"]
        
        # Address
        if account_data.get("billing_address_street"):
            clinic_data["address_line1"] = account_data["billing_address_street"]
        
        if account_data.get("billing_address_city"):
            clinic_data["address_city"] = account_data["billing_address_city"]
        
        if account_data.get("billing_address_state"):
            clinic_data["address_state"] = account_data["billing_address_state"]
        
        if account_data.get("billing_address_postalcode"):
            clinic_data["address_postal_code"] = account_data["billing_address_postalcode"]
        
        if account_data.get("billing_address_country"):
            clinic_data["address_country"] = account_data["billing_address_country"]
        
        # Description
        if account_data.get("description"):
            clinic_data["description"] = account_data["description"]
        
        # Default source
        clinic_data["source"] = "suitecrm"
        
        return clinic_data


class ConflictResolver:
    """Resolves data conflicts between ClinicLead and SuiteCRM."""
    
    def __init__(self, strategy: str = ConflictResolutionStrategy.LAST_WRITER_WINS):
        self.strategy = strategy
    
    def resolve_conflicts(
        self,
        cliniclead_data: Dict[str, Any],
        suitecrm_data: Dict[str, Any],
        cliniclead_modified: datetime,
        suitecrm_modified: datetime
    ) -> Dict[str, Any]:
        """
        Resolve conflicts between ClinicLead and SuiteCRM data.
        
        Args:
            cliniclead_data: Data from ClinicLead
            suitecrm_data: Data from SuiteCRM
            cliniclead_modified: ClinicLead modification timestamp
            suitecrm_modified: SuiteCRM modification timestamp
            
        Returns:
            Resolved data
        """
        if self.strategy == ConflictResolutionStrategy.LAST_WRITER_WINS:
            return self._last_writer_wins(
                cliniclead_data, suitecrm_data,
                cliniclead_modified, suitecrm_modified
            )
        elif self.strategy == ConflictResolutionStrategy.SUITECRM_WINS:
            return suitecrm_data
        elif self.strategy == ConflictResolutionStrategy.CLINICLEAD_WINS:
            return cliniclead_data
        else:
            # Manual resolution - return both with conflict markers
            return self._mark_conflicts(cliniclead_data, suitecrm_data)
    
    def _last_writer_wins(
        self,
        cliniclead_data: Dict[str, Any],
        suitecrm_data: Dict[str, Any],
        cliniclead_modified: datetime,
        suitecrm_modified: datetime
    ) -> Dict[str, Any]:
        """Resolve conflicts using last writer wins strategy."""
        if suitecrm_modified > cliniclead_modified:
            logger.info("SuiteCRM data is newer, using SuiteCRM values")
            return suitecrm_data
        else:
            logger.info("ClinicLead data is newer, using ClinicLead values")
            return cliniclead_data
    
    def _mark_conflicts(
        self,
        cliniclead_data: Dict[str, Any],
        suitecrm_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Mark conflicts for manual resolution."""
        resolved_data = cliniclead_data.copy()
        conflicts = []
        
        for key, suitecrm_value in suitecrm_data.items():
            cliniclead_value = cliniclead_data.get(key)
            
            if cliniclead_value != suitecrm_value:
                conflicts.append({
                    "field": key,
                    "cliniclead_value": cliniclead_value,
                    "suitecrm_value": suitecrm_value
                })
        
        if conflicts:
            resolved_data["_conflicts"] = conflicts
            logger.warning(f"Data conflicts detected in {len(conflicts)} fields")
        
        return resolved_data
    
    def detect_conflicts(
        self,
        data1: Dict[str, Any],
        data2: Dict[str, Any],
        ignore_fields: Optional[Set[str]] = None
    ) -> List[Dict[str, Any]]:
        """
        Detect conflicts between two datasets.
        
        Args:
            data1: First dataset
            data2: Second dataset
            ignore_fields: Fields to ignore in conflict detection
            
        Returns:
            List of conflicts found
        """
        ignore_fields = ignore_fields or set()
        conflicts = []
        
        all_keys = set(data1.keys()) | set(data2.keys())
        
        for key in all_keys:
            if key in ignore_fields:
                continue
            
            value1 = data1.get(key)
            value2 = data2.get(key)
            
            # Skip if both are None or empty
            if not value1 and not value2:
                continue
            
            # Normalize values for comparison
            if isinstance(value1, str):
                value1 = value1.strip()
            if isinstance(value2, str):
                value2 = value2.strip()
            
            if value1 != value2:
                conflicts.append({
                    "field": key,
                    "value1": value1,
                    "value2": value2,
                    "type": "value_mismatch"
                })
        
        return conflicts


class DataValidator:
    """Validates data before synchronization."""
    
    def __init__(self):
        self.required_fields = {
            "leads": ["last_name"],
            "accounts": ["name"],
            "contacts": ["last_name"]
        }
    
    def validate_lead_data(self, data: Dict[str, Any]) -> List[str]:
        """Validate lead data before sync."""
        errors = []
        
        # Required fields
        for field in self.required_fields["leads"]:
            if not data.get(field):
                errors.append(f"Required field '{field}' is missing or empty")
        
        # Email validation
        email = data.get("email1")
        if email and not self._is_valid_email(email):
            errors.append(f"Invalid email format: {email}")
        
        # Phone validation
        phone = data.get("phone_work")
        if phone and not self._is_valid_phone(phone):
            errors.append(f"Invalid phone format: {phone}")
        
        return errors
    
    def validate_account_data(self, data: Dict[str, Any]) -> List[str]:
        """Validate account data before sync."""
        errors = []
        
        # Required fields
        for field in self.required_fields["accounts"]:
            if not data.get(field):
                errors.append(f"Required field '{field}' is missing or empty")
        
        # Website validation
        website = data.get("website")
        if website and not self._is_valid_url(website):
            errors.append(f"Invalid website URL: {website}")
        
        return errors
    
    def validate_contact_data(self, data: Dict[str, Any]) -> List[str]:
        """Validate contact data before sync."""
        errors = []
        
        # Required fields
        for field in self.required_fields["contacts"]:
            if not data.get(field):
                errors.append(f"Required field '{field}' is missing or empty")
        
        return errors
    
    def _is_valid_email(self, email: str) -> bool:
        """Basic email validation."""
        pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        return bool(re.match(pattern, email))
    
    def _is_valid_phone(self, phone: str) -> bool:
        """Basic phone validation."""
        # Allow various phone formats
        digits = re.sub(r'\D', '', phone)
        return len(digits) >= 10
    
    def _is_valid_url(self, url: str) -> bool:
        """Basic URL validation."""
        pattern = r'^https?://.+'
        return bool(re.match(pattern, url))


# Factory functions for easy instantiation

def create_clinic_to_suitecrm_mapper(config: SuiteCRMConfig) -> ClinicToSuiteCRMMapper:
    """Create a ClinicLead to SuiteCRM mapper."""
    return ClinicToSuiteCRMMapper(config)


def create_suitecrm_to_clinic_mapper(config: SuiteCRMConfig) -> SuiteCRMToClinicMapper:
    """Create a SuiteCRM to ClinicLead mapper."""
    return SuiteCRMToClinicMapper(config)


def create_conflict_resolver(strategy: str = ConflictResolutionStrategy.LAST_WRITER_WINS) -> ConflictResolver:
    """Create a conflict resolver with specified strategy."""
    return ConflictResolver(strategy)


def create_data_validator() -> DataValidator:
    """Create a data validator."""
    return DataValidator()