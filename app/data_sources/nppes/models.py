"""
NPPES Data Models

Pydantic models for NPPES provider data validation and type safety.
"""

from datetime import datetime
from typing import List, Optional

from pydantic import BaseModel, Field, validator

from app.data_sources.base import ConnectorConfig


class NPPESConfig(ConnectorConfig):
    """Configuration for NPPES connector."""
    
    base_url: str = Field(
        default="https://npiregistry.cms.hhs.gov/api",
        description="NPPES API base URL"
    )
    csv_url: str = Field(
        default="https://download.cms.gov/nppes/NPPES_Data_Dissemination_",
        description="NPPES CSV download URL pattern"
    )
    download_dir: str = Field(
        default="/tmp/nppes_downloads",
        description="Directory for NPPES file downloads"
    )
    api_version: str = Field(default="2.1", description="NPPES API version")
    search_limit: int = Field(default=200, description="Maximum results per API search")
    verify_checksum: bool = Field(default=True, description="Verify NPI checksums")
    
    class Config:
        extra = "allow"


class NPPESAddress(BaseModel):
    """NPPES address model."""
    
    address_1: Optional[str] = Field(None, description="First address line")
    address_2: Optional[str] = Field(None, description="Second address line")
    city: Optional[str] = Field(None, description="City name")
    state: Optional[str] = Field(None, description="State code")
    postal_code: Optional[str] = Field(None, description="ZIP/postal code")
    country_code: Optional[str] = Field("US", description="Country code")
    telephone_number: Optional[str] = Field(None, description="Phone number")
    fax_number: Optional[str] = Field(None, description="Fax number")
    
    def get_full_address(self) -> Optional[str]:
        """Get formatted full address."""
        components = []
        if self.address_1:
            components.append(self.address_1)
        if self.address_2:
            components.append(self.address_2)
        if self.city:
            components.append(self.city)
        if self.state:
            components.append(self.state)
        if self.postal_code:
            components.append(self.postal_code)
        
        return ", ".join(components) if components else None


class NPPESTaxonomy(BaseModel):
    """NPPES taxonomy classification."""
    
    code: str = Field(..., description="Taxonomy code")
    taxonomy_group: Optional[str] = Field(None, description="Taxonomy group")
    desc: Optional[str] = Field(None, description="Taxonomy description")
    state: Optional[str] = Field(None, description="State for taxonomy")
    license: Optional[str] = Field(None, description="License number")
    primary: Optional[bool] = Field(False, description="Is primary taxonomy")


class NPPESProvider(BaseModel):
    """NPPES provider model matching API response structure."""
    
    # Basic identification
    npi: str = Field(..., description="National Provider Identifier", min_length=10, max_length=10)
    entity_type_code: int = Field(..., description="Entity type (1=Individual, 2=Organization)")
    replacement_npi: Optional[str] = Field(None, description="Replacement NPI if deactivated")
    employer_identification_number: Optional[str] = Field(None, description="EIN")
    
    # Provider names
    provider_organization_name: Optional[str] = Field(None, description="Organization name")
    provider_last_name: Optional[str] = Field(None, description="Individual last name")
    provider_first_name: Optional[str] = Field(None, description="Individual first name")
    provider_middle_name: Optional[str] = Field(None, description="Individual middle name")
    provider_name_prefix: Optional[str] = Field(None, description="Name prefix (Dr., etc.)")
    provider_name_suffix: Optional[str] = Field(None, description="Name suffix (Jr., etc.)")
    provider_credential: Optional[str] = Field(None, description="Credentials")
    provider_other_organization_name: Optional[str] = Field(None, description="Other org name")
    provider_other_organization_name_type_code: Optional[str] = Field(None, description="Other org name type")
    
    # Addresses
    provider_business_mailing_address: Optional[NPPESAddress] = Field(None, description="Business mailing address")
    provider_business_practice_location_address: Optional[NPPESAddress] = Field(None, description="Practice location")
    
    # Status and dates
    npi_status: Optional[str] = Field(None, description="NPI status (A=Active, D=Deactivated)")
    npi_deactivation_reason: Optional[str] = Field(None, description="Deactivation reason")
    npi_deactivation_date: Optional[datetime] = Field(None, description="Deactivation date")
    npi_reactivation_date: Optional[datetime] = Field(None, description="Reactivation date")
    provider_enumeration_date: Optional[datetime] = Field(None, description="Enumeration date")
    last_update_date: Optional[datetime] = Field(None, description="Last update date")
    
    # Classifications
    taxonomies: List[NPPESTaxonomy] = Field(default_factory=list, description="Provider taxonomies")
    
    # Additional identifiers
    other_provider_identifier: Optional[List[dict]] = Field(default_factory=list, description="Other identifiers")
    
    @validator('npi')
    def validate_npi_format(cls, v):
        """Validate NPI format and checksum."""
        if not v.isdigit() or len(v) != 10:
            raise ValueError("NPI must be 10 digits")
        return v
    
    @validator('entity_type_code')
    def validate_entity_type(cls, v):
        """Validate entity type code."""
        if v not in [1, 2]:
            raise ValueError("Entity type must be 1 (Individual) or 2 (Organization)")
        return v
    
    def get_provider_name(self) -> str:
        """Get formatted provider name."""
        if self.entity_type_code == 2:
            # Organization
            return self.provider_organization_name or "Unknown Organization"
        else:
            # Individual
            name_parts = []
            if self.provider_name_prefix:
                name_parts.append(self.provider_name_prefix)
            if self.provider_first_name:
                name_parts.append(self.provider_first_name)
            if self.provider_middle_name:
                name_parts.append(self.provider_middle_name)
            if self.provider_last_name:
                name_parts.append(self.provider_last_name)
            if self.provider_name_suffix:
                name_parts.append(self.provider_name_suffix)
            
            name = " ".join(name_parts) if name_parts else "Unknown Provider"
            
            if self.provider_credential:
                name += f", {self.provider_credential}"
            
            return name
    
    def get_primary_address(self) -> Optional[NPPESAddress]:
        """Get primary address (practice location preferred)."""
        return (
            self.provider_business_practice_location_address or 
            self.provider_business_mailing_address
        )
    
    def get_primary_taxonomy(self) -> Optional[NPPESTaxonomy]:
        """Get primary taxonomy classification."""
        if not self.taxonomies:
            return None
        
        # Look for primary taxonomy first
        for taxonomy in self.taxonomies:
            if taxonomy.primary:
                return taxonomy
        
        # Return first taxonomy if no primary marked
        return self.taxonomies[0]
    
    def is_active(self) -> bool:
        """Check if provider is active."""
        return self.npi_status == "A"
    
    def is_healthcare_provider(self) -> bool:
        """Check if provider is a healthcare provider based on taxonomy."""
        if not self.taxonomies:
            return False
        
        # Check for healthcare-related taxonomy codes
        healthcare_prefixes = [
            "101",  # Behavioral health
            "102",  # Dental
            "103",  # Dietary
            "104",  # Emergency medical
            "105",  # Eye and vision
            "106",  # Nursing
            "107",  # Pharmacy
            "163",  # Physician
            "193",  # Physician assistant
            "208",  # Respiratory therapy
            "213",  # Podiatric medicine
            "225",  # Respiratory therapy
            "261",  # Clinic/center
            "273",  # Hospital
            "282",  # Home health
            "283",  # Nursing facility
            "284",  # Skilled nursing facility
            "285",  # Critical access hospital
        ]
        
        for taxonomy in self.taxonomies:
            if any(taxonomy.code.startswith(prefix) for prefix in healthcare_prefixes):
                return True
        
        return False
    
    def has_wound_care_taxonomy(self) -> bool:
        """Check if provider has wound care related taxonomy."""
        if not self.taxonomies:
            return False
        
        wound_care_codes = [
            "163W00000X",  # Wound specialist
            "163WW0000X",  # Wound care management
            "208000000X",  # Respiratory therapist
        ]
        
        wound_care_keywords = [
            "wound", "hyperbaric", "oxygen", "hbot", "ulcer", "diabetic"
        ]
        
        for taxonomy in self.taxonomies:
            # Check exact codes
            if taxonomy.code in wound_care_codes:
                return True
            
            # Check description for keywords
            if taxonomy.desc:
                desc_lower = taxonomy.desc.lower()
                if any(keyword in desc_lower for keyword in wound_care_keywords):
                    return True
        
        return False


class NPPESSearchResponse(BaseModel):
    """NPPES API search response model."""
    
    result_count: int = Field(..., description="Number of results returned")
    results: List[NPPESProvider] = Field(default_factory=list, description="Provider results")
    
    
class NPPESValidationResult(BaseModel):
    """NPPES-specific validation result."""
    
    is_valid: bool = Field(..., description="Whether provider data is valid")
    npi_valid: bool = Field(True, description="Whether NPI checksum is valid")
    required_fields_present: bool = Field(True, description="Whether required fields are present")
    taxonomy_valid: bool = Field(True, description="Whether taxonomy codes are valid")
    address_valid: bool = Field(True, description="Whether address is valid")
    errors: List[str] = Field(default_factory=list, description="Validation errors")
    
    def add_error(self, error: str) -> None:
        """Add validation error."""
        self.errors.append(error)
        self.is_valid = False