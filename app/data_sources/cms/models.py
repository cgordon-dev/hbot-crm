"""
CMS Data Models

Pydantic models for CMS provider data validation and type safety.
"""

from datetime import datetime
from typing import Dict, List, Optional, Union

from pydantic import BaseModel, Field, validator

from app.data_sources.base import ConnectorConfig


class CMSConfig(ConnectorConfig):
    """Configuration for CMS connector."""
    
    base_url: str = Field(
        default="https://data.cms.gov/api/1",
        description="CMS Data API base URL"
    )
    provider_data_url: str = Field(
        default="https://data.cms.gov/provider-data",
        description="CMS Provider Data portal URL"
    )
    pac_id_crosswalk_url: str = Field(
        default="https://data.cms.gov/provider-data/dataset/pac-id-npi-crosswalk",
        description="PAC ID to NPI crosswalk dataset URL"
    )
    api_token: Optional[str] = Field(None, description="CMS API token (if required)")
    download_dir: str = Field(
        default="/tmp/cms_downloads",
        description="Directory for CMS file downloads"
    )
    include_quality_metrics: bool = Field(
        default=True,
        description="Include quality metrics in data"
    )
    include_utilization_data: bool = Field(
        default=True,
        description="Include utilization data"
    )
    medicare_only: bool = Field(
        default=False,
        description="Filter to Medicare participating providers only"
    )
    
    class Config:
        extra = "allow"


class CMSAddress(BaseModel):
    """CMS provider address model."""
    
    street_address: Optional[str] = Field(None, description="Street address")
    city: Optional[str] = Field(None, description="City name")
    state: Optional[str] = Field(None, description="State abbreviation")
    zip_code: Optional[str] = Field(None, description="ZIP code")
    phone: Optional[str] = Field(None, description="Phone number")
    
    def get_full_address(self) -> Optional[str]:
        """Get formatted full address."""
        components = []
        if self.street_address:
            components.append(self.street_address)
        if self.city:
            components.append(self.city)
        if self.state:
            components.append(self.state)
        if self.zip_code:
            components.append(self.zip_code)
        
        return ", ".join(components) if components else None


class CMSQualityMetric(BaseModel):
    """CMS quality metric model."""
    
    measure_id: str = Field(..., description="Quality measure identifier")
    measure_title: Optional[str] = Field(None, description="Quality measure title")
    score: Optional[Union[float, str]] = Field(None, description="Quality score")
    performance_rate: Optional[float] = Field(None, description="Performance rate")
    benchmark: Optional[float] = Field(None, description="National benchmark")
    percentile: Optional[int] = Field(None, description="Percentile ranking")
    reporting_period: Optional[str] = Field(None, description="Reporting period")


class CMSUtilizationData(BaseModel):
    """CMS utilization data model."""
    
    total_services: Optional[int] = Field(None, description="Total services provided")
    total_medicare_beneficiaries: Optional[int] = Field(None, description="Total Medicare beneficiaries")
    total_submitted_charges: Optional[float] = Field(None, description="Total submitted charges")
    total_medicare_payments: Optional[float] = Field(None, description="Total Medicare payments")
    avg_submitted_charge: Optional[float] = Field(None, description="Average submitted charge")
    avg_medicare_payment: Optional[float] = Field(None, description="Average Medicare payment")


class CMSSpecialtyInfo(BaseModel):
    """CMS specialty information."""
    
    specialty_code: Optional[str] = Field(None, description="Provider specialty code")
    specialty_description: Optional[str] = Field(None, description="Specialty description")
    is_primary: Optional[bool] = Field(False, description="Is primary specialty")


class CMSParticipationInfo(BaseModel):
    """CMS participation information."""
    
    medicare_participation: Optional[str] = Field(None, description="Medicare participation status")
    participating_in_medicare: Optional[bool] = Field(None, description="Participating in Medicare")
    accepts_medicare_assignment: Optional[bool] = Field(None, description="Accepts Medicare assignment")
    medicaid_participation: Optional[str] = Field(None, description="Medicaid participation status")
    participating_in_medicaid: Optional[bool] = Field(None, description="Participating in Medicaid")


class CMSProvider(BaseModel):
    """CMS provider model."""
    
    # Basic identification
    npi: Optional[str] = Field(None, description="National Provider Identifier")
    pac_id: Optional[str] = Field(None, description="Provider Associate Control ID")
    ccn: Optional[str] = Field(None, description="CMS Certification Number")
    provider_type: Optional[str] = Field(None, description="Provider type")
    
    # Provider names
    organization_legal_name: Optional[str] = Field(None, description="Legal organization name")
    organization_dba_name: Optional[str] = Field(None, description="Doing business as name")
    last_name: Optional[str] = Field(None, description="Individual last name")
    first_name: Optional[str] = Field(None, description="Individual first name")
    middle_initial: Optional[str] = Field(None, description="Middle initial")
    
    # Contact information
    address: Optional[CMSAddress] = Field(None, description="Provider address")
    
    # Specialty and participation
    specialty_info: List[CMSSpecialtyInfo] = Field(default_factory=list, description="Specialty information")
    participation_info: Optional[CMSParticipationInfo] = Field(None, description="Participation information")
    
    # Quality and utilization
    quality_metrics: List[CMSQualityMetric] = Field(default_factory=list, description="Quality metrics")
    utilization_data: Optional[CMSUtilizationData] = Field(None, description="Utilization data")
    
    # Additional fields
    graduation_year: Optional[int] = Field(None, description="Medical school graduation year")
    gender: Optional[str] = Field(None, description="Provider gender")
    credentials: Optional[str] = Field(None, description="Provider credentials")
    
    # Dates
    enrollment_date: Optional[datetime] = Field(None, description="Medicare enrollment date")
    last_update_date: Optional[datetime] = Field(None, description="Last update date")
    
    @validator('npi')
    def validate_npi_format(cls, v):
        """Validate NPI format."""
        if v and (not v.isdigit() or len(v) != 10):
            raise ValueError("NPI must be 10 digits")
        return v
    
    def get_provider_name(self) -> str:
        """Get formatted provider name."""
        if self.organization_legal_name:
            return self.organization_dba_name or self.organization_legal_name
        elif self.last_name:
            name_parts = []
            if self.first_name:
                name_parts.append(self.first_name)
            if self.middle_initial:
                name_parts.append(self.middle_initial)
            if self.last_name:
                name_parts.append(self.last_name)
            
            name = " ".join(name_parts)
            if self.credentials:
                name += f", {self.credentials}"
            
            return name
        else:
            return "Unknown Provider"
    
    def get_primary_specialty(self) -> Optional[CMSSpecialtyInfo]:
        """Get primary specialty."""
        if not self.specialty_info:
            return None
        
        # Look for marked primary specialty
        for specialty in self.specialty_info:
            if specialty.is_primary:
                return specialty
        
        # Return first specialty if no primary marked
        return self.specialty_info[0]
    
    def is_medicare_participating(self) -> bool:
        """Check if provider participates in Medicare."""
        if not self.participation_info:
            return False
        
        return (
            self.participation_info.participating_in_medicare or
            self.participation_info.medicare_participation == "Y" or
            self.participation_info.medicare_participation == "Yes"
        )
    
    def is_medicaid_participating(self) -> bool:
        """Check if provider participates in Medicaid."""
        if not self.participation_info:
            return False
        
        return (
            self.participation_info.participating_in_medicaid or
            self.participation_info.medicaid_participation == "Y" or
            self.participation_info.medicaid_participation == "Yes"
        )
    
    def has_quality_data(self) -> bool:
        """Check if provider has quality metrics."""
        return len(self.quality_metrics) > 0
    
    def has_utilization_data(self) -> bool:
        """Check if provider has utilization data."""
        return self.utilization_data is not None
    
    def get_quality_score_average(self) -> Optional[float]:
        """Calculate average quality score."""
        if not self.quality_metrics:
            return None
        
        numeric_scores = []
        for metric in self.quality_metrics:
            if isinstance(metric.score, (int, float)):
                numeric_scores.append(float(metric.score))
            elif isinstance(metric.score, str) and metric.score.replace('.', '').isdigit():
                numeric_scores.append(float(metric.score))
        
        return sum(numeric_scores) / len(numeric_scores) if numeric_scores else None
    
    def is_wound_care_provider(self) -> bool:
        """Check if provider specializes in wound care."""
        if not self.specialty_info:
            return False
        
        wound_care_keywords = [
            "wound", "hyperbaric", "hbot", "ulcer", "diabetic foot",
            "pressure sore", "burn", "plastic surgery", "podiatry",
            "vascular surgery", "infectious disease"
        ]
        
        for specialty in self.specialty_info:
            if specialty.specialty_description:
                desc_lower = specialty.specialty_description.lower()
                if any(keyword in desc_lower for keyword in wound_care_keywords):
                    return True
        
        return False


class CMSSearchResponse(BaseModel):
    """CMS API search response model."""
    
    total_count: int = Field(0, description="Total number of results")
    results: List[CMSProvider] = Field(default_factory=list, description="Provider results")
    next_page_url: Optional[str] = Field(None, description="Next page URL")
    has_more: bool = Field(False, description="Whether more results available")


class CMSDataset(BaseModel):
    """CMS dataset metadata."""
    
    identifier: str = Field(..., description="Dataset identifier")
    title: str = Field(..., description="Dataset title")
    description: Optional[str] = Field(None, description="Dataset description")
    modified: Optional[datetime] = Field(None, description="Last modified date")
    download_url: Optional[str] = Field(None, description="Download URL")
    format: Optional[str] = Field(None, description="File format")
    size: Optional[int] = Field(None, description="File size in bytes")
    
    
class CMSValidationResult(BaseModel):
    """CMS-specific validation result."""
    
    is_valid: bool = Field(True, description="Whether provider data is valid")
    has_identifier: bool = Field(True, description="Whether NPI or PAC ID is present")
    has_name: bool = Field(True, description="Whether provider name is present")
    has_address: bool = Field(True, description="Whether address is present")
    has_specialty: bool = Field(True, description="Whether specialty is present")
    participation_valid: bool = Field(True, description="Whether participation data is valid")
    errors: List[str] = Field(default_factory=list, description="Validation errors")
    
    def add_error(self, error: str) -> None:
        """Add validation error."""
        self.errors.append(error)
        self.is_valid = False