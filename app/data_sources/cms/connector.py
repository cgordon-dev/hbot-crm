"""
CMS Data Connector

Connector for fetching and processing provider data from CMS (Centers for Medicare 
& Medicaid Services) data sources, including provider participation, quality metrics,
and utilization data.
"""

import asyncio
import csv
import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urljoin, urlparse

import httpx
import pandas as pd
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.data_sources.base import BaseDataConnector, ValidationResult, DataConnectorError
from app.models.clinic import Clinic
from .models import CMSConfig, CMSProvider, CMSSearchResponse, CMSValidationResult
from .utils import (
    validate_pac_id,
    format_pac_id,
    validate_ccn,
    parse_medicare_participation_status,
    normalize_specialty_code,
    get_specialty_description,
    calculate_hbot_relevance_score,
    extract_state_from_cms_address,
    normalize_cms_phone,
    extract_zip_from_cms_address,
    parse_cms_date
)

logger = get_logger(__name__)


class CMSConnector(BaseDataConnector):
    """
    CMS data connector for fetching provider data from various CMS data sources.
    
    Supports provider participation data, quality metrics, utilization data,
    and PAC ID to NPI crosswalk processing.
    """
    
    def __init__(self, config: Optional[CMSConfig] = None):
        if config is None:
            config = CMSConfig()
        
        super().__init__(config)
        self.config: CMSConfig = config
        
        # Ensure download directory exists
        self.download_dir = Path(self.config.download_dir)
        self.download_dir.mkdir(parents=True, exist_ok=True)
        
        # Cache for PAC ID to NPI mappings
        self._pac_npi_cache: Dict[str, str] = {}
    
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default HTTP headers for CMS API requests."""
        headers = {
            "User-Agent": "ClinicLead-CRM/1.0 (Healthcare Data Connector)",
            "Accept": "application/json",
            "Content-Type": "application/json"
        }
        
        if self.config.api_token:
            headers["Authorization"] = f"Bearer {self.config.api_token}"
        
        return headers
    
    async def validate_connection(self) -> bool:
        """Validate connection to CMS data sources."""
        try:
            # Test connection to CMS Data API
            response = await self.make_request("GET", "/metadata")
            return "datasets" in response or "title" in response
            
        except Exception as e:
            self.logger.error(f"CMS connection validation failed: {str(e)}")
            return False
    
    async def fetch_data(
        self, 
        since: Optional[datetime] = None,
        limit: Optional[int] = None,
        dataset_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Fetch provider data from CMS data sources.
        
        Args:
            since: Only fetch records updated since this timestamp
            limit: Maximum number of records to fetch
            dataset_id: Specific dataset identifier to fetch
            
        Returns:
            Dictionary with fetched provider data
        """
        params = {}
        
        if limit:
            params["$limit"] = limit
        if since:
            params["$where"] = f"last_update_date >= '{since.isoformat()}'"
        
        endpoint = f"/datasets/{dataset_id}/data" if dataset_id else "/datasets"
        
        try:
            response = await self.make_request("GET", endpoint, params=params)
            
            # Handle different response formats
            if isinstance(response, list):
                records = response
                total_count = len(records)
            elif isinstance(response, dict):
                records = response.get("data", response.get("results", []))
                total_count = response.get("total", response.get("count", len(records)))
            else:
                raise DataConnectorError("Invalid CMS API response format")
            
            providers = []
            for record in records:
                try:
                    provider = self._parse_cms_record(record)
                    if provider:
                        providers.append(provider)
                except Exception as e:
                    self.logger.warning(f"Failed to parse CMS provider: {str(e)}")
                    continue
            
            return {
                "source": "cms_api",
                "dataset_id": dataset_id,
                "fetched_at": datetime.utcnow(),
                "total_results": total_count,
                "returned_results": len(providers),
                "records": [provider.dict() for provider in providers]
            }
            
        except Exception as e:
            raise DataConnectorError(f"Failed to fetch CMS data: {str(e)}")
    
    async def fetch_provider_participation_data(
        self,
        state: Optional[str] = None,
        specialty: Optional[str] = None,
        limit: Optional[int] = None
    ) -> List[CMSProvider]:
        """
        Fetch Medicare provider participation data.
        
        Args:
            state: State to filter by
            specialty: Provider specialty to filter by
            limit: Maximum results
            
        Returns:
            List of providers with participation data
        """
        params = {}
        
        if state:
            params["state"] = state.upper()
        if specialty:
            params["specialty"] = specialty
        if limit:
            params["$limit"] = limit
        
        try:
            # Use Medicare Provider Utilization dataset
            data = await self.fetch_data(dataset_id="medicare-provider-utilization", limit=limit)
            
            providers = []
            for record in data.get("records", []):
                try:
                    provider = CMSProvider(**record)
                    
                    # Filter by criteria
                    if state and provider.address and provider.address.state != state.upper():
                        continue
                    
                    if specialty and not self._matches_specialty(provider, specialty):
                        continue
                    
                    providers.append(provider)
                    
                except Exception as e:
                    self.logger.warning(f"Failed to parse participation data: {str(e)}")
            
            return providers
            
        except Exception as e:
            raise DataConnectorError(f"Failed to fetch participation data: {str(e)}")
    
    async def fetch_quality_metrics(
        self,
        npi_list: Optional[List[str]] = None,
        year: Optional[int] = None
    ) -> Dict[str, List[Dict]]:
        """
        Fetch provider quality metrics from CMS.
        
        Args:
            npi_list: List of NPIs to fetch metrics for
            year: Reporting year
            
        Returns:
            Dictionary mapping NPI to quality metrics
        """
        if not self.config.include_quality_metrics:
            return {}
        
        params = {}
        if year:
            params["reporting_year"] = year
        
        try:
            # Fetch from Physician Quality Reporting System dataset
            data = await self.fetch_data(dataset_id="physician-quality-reporting")
            
            quality_by_npi = {}
            
            for record in data.get("records", []):
                npi = record.get("npi")
                if not npi:
                    continue
                
                # Filter by NPI list if provided
                if npi_list and npi not in npi_list:
                    continue
                
                # Parse quality metrics
                metrics = self._parse_quality_metrics(record)
                if metrics:
                    if npi not in quality_by_npi:
                        quality_by_npi[npi] = []
                    quality_by_npi[npi].extend(metrics)
            
            return quality_by_npi
            
        except Exception as e:
            self.logger.warning(f"Failed to fetch quality metrics: {str(e)}")
            return {}
    
    async def load_pac_npi_crosswalk(self, force_refresh: bool = False) -> Dict[str, str]:
        """
        Load PAC ID to NPI crosswalk data.
        
        Args:
            force_refresh: Force refresh of cached data
            
        Returns:
            Dictionary mapping PAC ID to NPI
        """
        if self._pac_npi_cache and not force_refresh:
            return self._pac_npi_cache
        
        self.logger.info("Loading PAC ID to NPI crosswalk data")
        
        try:
            # Download crosswalk file
            crosswalk_file = await self.download_crosswalk_file()
            
            # Process CSV file
            pac_npi_map = {}
            
            with open(crosswalk_file, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                
                for row in reader:
                    pac_id = row.get("PAC_ID") or row.get("pac_id")
                    npi = row.get("NPI") or row.get("npi")
                    
                    if pac_id and npi:
                        # Validate and format IDs
                        formatted_pac_id = format_pac_id(pac_id)
                        formatted_npi = npi.strip()
                        
                        if formatted_pac_id and len(formatted_npi) == 10:
                            pac_npi_map[formatted_pac_id] = formatted_npi
            
            self._pac_npi_cache = pac_npi_map
            self.logger.info(f"Loaded {len(pac_npi_map)} PAC ID to NPI mappings")
            
            return pac_npi_map
            
        except Exception as e:
            self.logger.error(f"Failed to load PAC ID crosswalk: {str(e)}")
            return {}
    
    async def download_crosswalk_file(self) -> Path:
        """Download PAC ID to NPI crosswalk file."""
        file_name = "pac_id_npi_crosswalk.csv"
        file_path = self.download_dir / file_name
        
        # Check if file exists and is recent (within 30 days)
        if file_path.exists():
            age = datetime.now() - datetime.fromtimestamp(file_path.stat().st_mtime)
            if age < timedelta(days=30):
                self.logger.info(f"Using cached crosswalk file: {file_path}")
                return file_path
        
        self.logger.info(f"Downloading PAC ID crosswalk file: {self.config.pac_id_crosswalk_url}")
        
        try:
            async with httpx.AsyncClient(timeout=120.0) as client:
                response = await client.get(self.config.pac_id_crosswalk_url)
                response.raise_for_status()
                
                with open(file_path, "wb") as f:
                    f.write(response.content)
            
            self.logger.info(f"Crosswalk file downloaded: {file_path}")
            return file_path
            
        except Exception as e:
            raise DataConnectorError(f"Failed to download crosswalk file: {str(e)}")
    
    async def search_hbot_providers(
        self,
        state: Optional[str] = None,
        limit: Optional[int] = None
    ) -> List[CMSProvider]:
        """
        Search for providers with HBOT/wound care specialties in CMS data.
        
        Args:
            state: State to search in
            limit: Maximum results
            
        Returns:
            List of HBOT-relevant providers
        """
        providers = []
        
        # Search wound care related specialties
        wound_care_specialties = [
            "24",  # Plastic and Reconstructive Surgery
            "48",  # Podiatry
            "46",  # Endocrinology
            "44",  # Infectious Disease
            "25",  # Physical Medicine and Rehabilitation
            "77"   # Vascular Surgery
        ]
        
        for specialty_code in wound_care_specialties:
            try:
                specialty_providers = await self.fetch_provider_participation_data(
                    state=state,
                    specialty=specialty_code,
                    limit=limit // len(wound_care_specialties) if limit else None
                )
                
                # Filter for high HBOT relevance
                for provider in specialty_providers:
                    hbot_score = calculate_hbot_relevance_score(provider.dict())
                    if hbot_score >= 20:  # Minimum relevance threshold
                        providers.append(provider)
                
                # Add delay between requests
                await asyncio.sleep(0.5)
                
            except Exception as e:
                self.logger.warning(f"Failed to search specialty {specialty_code}: {str(e)}")
        
        # Remove duplicates based on NPI
        unique_providers = {}
        for provider in providers:
            if provider.npi and provider.npi not in unique_providers:
                unique_providers[provider.npi] = provider
        
        return list(unique_providers.values())
    
    def _parse_cms_record(self, record: Dict[str, Any]) -> Optional[CMSProvider]:
        """Parse raw CMS record into CMSProvider model."""
        try:
            # Handle different CMS data formats
            provider_data = {}
            
            # Basic identification
            provider_data["npi"] = record.get("npi") or record.get("NPI")
            provider_data["pac_id"] = record.get("pac_id") or record.get("PAC_ID")
            provider_data["ccn"] = record.get("ccn") or record.get("CCN")
            
            # Provider names
            provider_data["organization_legal_name"] = (
                record.get("organization_legal_name") or 
                record.get("legal_business_name") or
                record.get("provider_organization_name")
            )
            
            provider_data["organization_dba_name"] = (
                record.get("organization_dba_name") or
                record.get("dba_name")
            )
            
            provider_data["last_name"] = record.get("last_name") or record.get("provider_last_name")
            provider_data["first_name"] = record.get("first_name") or record.get("provider_first_name")
            provider_data["middle_initial"] = record.get("middle_initial")
            
            # Address
            address_data = {}
            for field_map in [
                ("street_address", ["street_address", "address_line_1", "street"]),
                ("city", ["city", "provider_city"]),
                ("state", ["state", "provider_state"]),
                ("zip_code", ["zip_code", "zip", "postal_code"]),
                ("phone", ["phone", "telephone", "phone_number"])
            ]:
                field_name, possible_keys = field_map
                for key in possible_keys:
                    if record.get(key):
                        address_data[field_name] = record[key]
                        break
            
            if address_data:
                from .models import CMSAddress
                provider_data["address"] = CMSAddress(**address_data)
            
            # Specialty information
            specialty_code = record.get("specialty_code") or record.get("provider_type")
            if specialty_code:
                from .models import CMSSpecialtyInfo
                specialty_info = CMSSpecialtyInfo(
                    specialty_code=normalize_specialty_code(specialty_code),
                    specialty_description=get_specialty_description(specialty_code),
                    is_primary=True
                )
                provider_data["specialty_info"] = [specialty_info]
            
            # Participation information
            medicare_participation = record.get("medicare_participation")
            if medicare_participation:
                from .models import CMSParticipationInfo
                participating, accepts_assignment = parse_medicare_participation_status(medicare_participation)
                
                provider_data["participation_info"] = CMSParticipationInfo(
                    medicare_participation=medicare_participation,
                    participating_in_medicare=participating,
                    accepts_medicare_assignment=accepts_assignment
                )
            
            # Utilization data
            utilization_fields = [
                "total_services", "total_medicare_beneficiaries", 
                "total_submitted_charges", "total_medicare_payments"
            ]
            
            utilization_data = {}
            for field in utilization_fields:
                value = record.get(field)
                if value is not None:
                    try:
                        utilization_data[field] = float(value) if '.' in str(value) else int(value)
                    except (ValueError, TypeError):
                        pass
            
            if utilization_data:
                from .models import CMSUtilizationData
                provider_data["utilization_data"] = CMSUtilizationData(**utilization_data)
            
            # Dates
            for date_field in ["enrollment_date", "last_update_date"]:
                date_value = record.get(date_field)
                if date_value:
                    parsed_date = parse_cms_date(date_value)
                    if parsed_date:
                        provider_data[date_field] = datetime.fromisoformat(parsed_date)
            
            # Additional fields
            provider_data["provider_type"] = record.get("provider_type")
            provider_data["credentials"] = record.get("credentials")
            provider_data["gender"] = record.get("gender")
            
            graduation_year = record.get("graduation_year")
            if graduation_year:
                try:
                    provider_data["graduation_year"] = int(graduation_year)
                except (ValueError, TypeError):
                    pass
            
            return CMSProvider(**provider_data)
            
        except Exception as e:
            self.logger.debug(f"Failed to parse CMS record: {str(e)}")
            return None
    
    def _parse_quality_metrics(self, record: Dict[str, Any]) -> List[Dict]:
        """Parse quality metrics from CMS record."""
        metrics = []
        
        # Look for quality measure fields
        measure_fields = [k for k in record.keys() if "measure" in k.lower() or "quality" in k.lower()]
        
        for field in measure_fields:
            if "_score" in field or "_rate" in field:
                measure_id = field.replace("_score", "").replace("_rate", "")
                score = record.get(field)
                
                if score is not None:
                    metric = {
                        "measure_id": measure_id,
                        "score": score,
                        "reporting_period": record.get("reporting_year") or record.get("year")
                    }
                    metrics.append(metric)
        
        return metrics
    
    def _matches_specialty(self, provider: CMSProvider, specialty: str) -> bool:
        """Check if provider matches specialty criteria."""
        if not provider.specialty_info:
            return False
        
        specialty_lower = specialty.lower()
        
        for specialty_info in provider.specialty_info:
            if specialty_info.specialty_code == specialty:
                return True
            
            if specialty_info.specialty_description:
                if specialty_lower in specialty_info.specialty_description.lower():
                    return True
        
        return False
    
    def validate_record(self, record: Dict[str, Any]) -> ValidationResult:
        """Validate CMS provider record."""
        result = CMSValidationResult()
        
        # Check for identifier (NPI or PAC ID)
        npi = record.get("npi")
        pac_id = record.get("pac_id")
        
        if not npi and not pac_id:
            result.add_error("Either NPI or PAC ID is required")
            result.has_identifier = False
        
        # Validate NPI format if present
        if npi and (not npi.isdigit() or len(npi) != 10):
            result.add_error("Invalid NPI format")
            result.has_identifier = False
        
        # Validate PAC ID format if present
        if pac_id and not validate_pac_id(pac_id):
            result.add_error("Invalid PAC ID format")
        
        # Check for provider name
        org_name = record.get("organization_legal_name")
        last_name = record.get("last_name")
        
        if not org_name and not last_name:
            result.add_error("Provider name is required")
            result.has_name = False
        
        # Check for address
        address = record.get("address")
        if not address:
            # Check for individual address fields
            city = record.get("city")
            state = record.get("state")
            
            if not city or not state:
                result.add_error("Address information is required")
                result.has_address = False
        
        # Check for specialty
        specialty_info = record.get("specialty_info")
        specialty_code = record.get("specialty_code")
        
        if not specialty_info and not specialty_code:
            result.add_error("Specialty information is required")
            result.has_specialty = False
        
        # Convert to base ValidationResult
        base_result = ValidationResult(
            is_valid=result.is_valid,
            record_count=1,
            error_count=len(result.errors),
            errors=result.errors
        )
        
        return base_result
    
    async def process_record(self, record: Dict[str, Any]) -> Optional[Clinic]:
        """Process CMS provider record and convert to Clinic model."""
        try:
            # Create CMSProvider from record
            if isinstance(record, dict):
                provider = CMSProvider(**record)
            else:
                provider = record
            
            # Skip if no valid identifier
            if not provider.npi and not provider.pac_id:
                return None
            
            # Get NPI from PAC ID if needed
            npi = provider.npi
            if not npi and provider.pac_id:
                pac_npi_map = await self.load_pac_npi_crosswalk()
                npi = pac_npi_map.get(provider.pac_id)
            
            if not npi:
                return None
            
            # Filter by Medicare participation if configured
            if self.config.medicare_only and not provider.is_medicare_participating():
                return None
            
            # Calculate HBOT relevance score
            hbot_score = calculate_hbot_relevance_score(provider.dict())
            
            # Create Clinic model
            clinic_data = {
                "npi": npi,
                "name": provider.get_provider_name(),
                "hbot_score": hbot_score
            }
            
            # Add address information
            if provider.address:
                clinic_data.update({
                    "address": provider.address.get_full_address(),
                    "city": provider.address.city,
                    "state": extract_state_from_cms_address(provider.address.dict()),
                    "zip": extract_zip_from_cms_address(provider.address.dict()),
                    "phone": normalize_cms_phone(provider.address.phone)
                })
            
            # Add specialty information
            if provider.specialty_info:
                taxonomy_codes = []
                for specialty in provider.specialty_info:
                    if specialty.specialty_code:
                        taxonomy_codes.append(specialty.specialty_code)
                clinic_data["taxonomy"] = taxonomy_codes
            
            clinic = Clinic(**clinic_data)
            
            # Add source IDs
            clinic.add_source_id("cms", provider.pac_id or npi)
            if provider.pac_id:
                clinic.add_source_id("cms_pac_id", provider.pac_id)
            if provider.ccn:
                clinic.add_source_id("cms_ccn", provider.ccn)
            
            return clinic
            
        except Exception as e:
            self.logger.warning(f"Failed to process CMS record: {str(e)}")
            return None
    
    def get_source_name(self) -> str:
        """Get the data source name."""
        return "cms"