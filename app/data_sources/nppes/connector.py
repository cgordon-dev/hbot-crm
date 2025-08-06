"""
NPPES Data Connector

Connector for fetching and processing provider data from the NPPES (National Plan 
and Provider Enumeration System) NPI Registry, including both API and CSV file processing.
"""

import asyncio
import csv
import os
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urljoin

import httpx
import pandas as pd
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.logging import get_logger
from app.data_sources.base import BaseDataConnector, ValidationResult, DataConnectorError
from app.models.clinic import Clinic
from .models import NPPESConfig, NPPESProvider, NPPESSearchResponse, NPPESValidationResult
from .utils import (
    validate_npi_checksum,
    format_npi,
    extract_state_from_address,
    normalize_phone_number,
    extract_zip_code,
    calculate_hbot_score,
    get_primary_specialty_keywords
)

logger = get_logger(__name__)


class NPPESConnector(BaseDataConnector):
    """
    NPPES data connector for fetching provider data from NPPES NPI Registry.
    
    Supports both API-based searches and bulk CSV file processing with
    incremental synchronization and NPI checksum validation.
    """
    
    def __init__(self, config: Optional[NPPESConfig] = None):
        if config is None:
            config = NPPESConfig()
        
        super().__init__(config)
        self.config: NPPESConfig = config
        
        # Ensure download directory exists
        self.download_dir = Path(self.config.download_dir)
        self.download_dir.mkdir(parents=True, exist_ok=True)
    
    def _get_default_headers(self) -> Dict[str, str]:
        """Get default HTTP headers for NPPES API requests."""
        return {
            "User-Agent": "ClinicLead-CRM/1.0 (Healthcare Data Connector)",
            "Accept": "application/json",
            "Content-Type": "application/json"
        }
    
    async def validate_connection(self) -> bool:
        """Validate connection to NPPES API."""
        try:
            # Test API connection with a simple search
            response = await self.make_request(
                "GET", 
                "",
                params={
                    "version": self.config.api_version,
                    "number": "1234567893",  # Test NPI
                    "limit": 1
                }
            )
            
            return "results" in response
            
        except Exception as e:
            self.logger.error(f"NPPES connection validation failed: {str(e)}")
            return False
    
    async def fetch_data(
        self, 
        since: Optional[datetime] = None,
        limit: Optional[int] = None,
        search_params: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Fetch provider data from NPPES API.
        
        Args:
            since: Only fetch records updated since this timestamp
            limit: Maximum number of records to fetch
            search_params: Additional search parameters
            
        Returns:
            Dictionary with fetched provider data
        """
        params = {
            "version": self.config.api_version,
            "limit": min(limit or self.config.search_limit, self.config.search_limit)
        }
        
        # Add search parameters
        if search_params:
            params.update(search_params)
        
        # NPPES API doesn't support date-based filtering, so we simulate it
        # by fetching recent data and filtering on our side
        if since:
            self.logger.info(f"Fetching NPPES data updated since {since}")
        
        try:
            response = await self.make_request("GET", "", params=params)
            
            # Validate response structure
            if "results" not in response:
                raise DataConnectorError("Invalid NPPES API response: missing 'results' field")
            
            providers = []
            for result in response.get("results", []):
                try:
                    provider = NPPESProvider(**result)
                    
                    # Filter by date if specified
                    if since and provider.last_update_date and provider.last_update_date < since:
                        continue
                    
                    providers.append(provider)
                    
                except Exception as e:
                    self.logger.warning(f"Failed to parse NPPES provider: {str(e)}")
                    continue
            
            return {
                "source": "nppes_api",
                "fetched_at": datetime.utcnow(),
                "total_results": response.get("result_count", 0),
                "returned_results": len(providers),
                "records": [provider.dict() for provider in providers]
            }
            
        except Exception as e:
            raise DataConnectorError(f"Failed to fetch NPPES data: {str(e)}")
    
    async def search_providers(
        self,
        npi: Optional[str] = None,
        organization_name: Optional[str] = None,
        first_name: Optional[str] = None,
        last_name: Optional[str] = None,
        city: Optional[str] = None,
        state: Optional[str] = None,
        postal_code: Optional[str] = None,
        taxonomy_description: Optional[str] = None,
        limit: Optional[int] = None
    ) -> List[NPPESProvider]:
        """
        Search for providers using specific criteria.
        
        Args:
            npi: National Provider Identifier
            organization_name: Organization name
            first_name: Provider first name
            last_name: Provider last name
            city: City name
            state: State code
            postal_code: ZIP code
            taxonomy_description: Taxonomy description
            limit: Maximum results
            
        Returns:
            List of matching providers
        """
        search_params = {}
        
        if npi:
            search_params["number"] = format_npi(npi)
        if organization_name:
            search_params["organization_name"] = organization_name
        if first_name:
            search_params["first_name"] = first_name
        if last_name:
            search_params["last_name"] = last_name
        if city:
            search_params["city"] = city
        if state:
            search_params["state"] = state
        if postal_code:
            search_params["postal_code"] = postal_code
        if taxonomy_description:
            search_params["taxonomy_description"] = taxonomy_description
        
        data = await self.fetch_data(limit=limit, search_params=search_params)
        
        providers = []
        for record in data.get("records", []):
            try:
                provider = NPPESProvider(**record)
                providers.append(provider)
            except Exception as e:
                self.logger.warning(f"Failed to parse provider record: {str(e)}")
        
        return providers
    
    async def search_hbot_providers(
        self,
        state: Optional[str] = None,
        limit: Optional[int] = None
    ) -> List[NPPESProvider]:
        """
        Search for providers with HBOT/wound care specialties.
        
        Args:
            state: State to search in
            limit: Maximum results
            
        Returns:
            List of HBOT-relevant providers
        """
        providers = []
        
        # Search for specific wound care and hyperbaric medicine specialties
        hbot_searches = [
            "hyperbaric",
            "wound care",
            "wound management",
            "diabetic foot",
            "pressure ulcer"
        ]
        
        for search_term in hbot_searches:
            try:
                search_providers = await self.search_providers(
                    taxonomy_description=search_term,
                    state=state,
                    limit=limit // len(hbot_searches) if limit else None
                )
                providers.extend(search_providers)
                
                # Add delay between searches to respect rate limits
                await asyncio.sleep(0.5)
                
            except Exception as e:
                self.logger.warning(f"Failed to search for {search_term}: {str(e)}")
        
        # Remove duplicates based on NPI
        unique_providers = {}
        for provider in providers:
            if provider.npi not in unique_providers:
                unique_providers[provider.npi] = provider
        
        return list(unique_providers.values())
    
    async def download_csv_file(self, date_string: Optional[str] = None) -> Path:
        """
        Download NPPES CSV data file.
        
        Args:
            date_string: Date string for file (format: YYYYMMDD), defaults to current month
            
        Returns:
            Path to downloaded file
        """
        if not date_string:
            # Use first day of current month
            now = datetime.now()
            date_string = f"{now.year}{now.month:02d}01"
        
        # NPPES files are released monthly
        file_url = f"{self.config.csv_url}{date_string}.zip"
        file_name = f"NPPES_Data_Dissemination_{date_string}.zip"
        file_path = self.download_dir / file_name
        
        if file_path.exists():
            self.logger.info(f"NPPES file already exists: {file_path}")
            return file_path
        
        self.logger.info(f"Downloading NPPES CSV file: {file_url}")
        
        try:
            async with httpx.AsyncClient(timeout=300.0) as client:
                async with client.stream("GET", file_url) as response:
                    response.raise_for_status()
                    
                    total_size = int(response.headers.get("content-length", 0))
                    downloaded = 0
                    
                    with open(file_path, "wb") as f:
                        async for chunk in response.aiter_bytes(chunk_size=8192):
                            f.write(chunk)
                            downloaded += len(chunk)
                            
                            # Log progress every 100MB
                            if downloaded % (100 * 1024 * 1024) == 0:
                                progress = (downloaded / total_size * 100) if total_size > 0 else 0
                                self.logger.info(f"Download progress: {progress:.1f}%")
            
            self.logger.info(f"NPPES file downloaded successfully: {file_path}")
            return file_path
            
        except Exception as e:
            if file_path.exists():
                file_path.unlink()  # Remove partial file
            raise DataConnectorError(f"Failed to download NPPES file: {str(e)}")
    
    async def process_csv_file(
        self, 
        file_path: Union[str, Path],
        chunk_size: Optional[int] = None,
        filter_hbot: bool = True
    ) -> Dict[str, Any]:
        """
        Process NPPES CSV file with incremental processing.
        
        Args:
            file_path: Path to CSV file (can be .zip or .csv)
            chunk_size: Records per processing chunk
            filter_hbot: Whether to filter for HBOT-relevant providers
            
        Returns:
            Processing statistics
        """
        file_path = Path(file_path)
        chunk_size = chunk_size or self.config.batch_size
        
        if not file_path.exists():
            raise DataConnectorError(f"NPPES file not found: {file_path}")
        
        self.logger.info(f"Processing NPPES file: {file_path}")
        
        # Handle ZIP files
        if file_path.suffix.lower() == '.zip':
            csv_file_path = await self._extract_csv_from_zip(file_path)
        else:
            csv_file_path = file_path
        
        stats = {
            "file_path": str(file_path),
            "csv_file_path": str(csv_file_path),
            "file_size": csv_file_path.stat().st_size,
            "total_records": 0,
            "processed_records": 0,
            "hbot_relevant_records": 0,
            "successful_records": 0,
            "failed_records": 0,
            "validation_errors": [],
            "processing_errors": [],
            "started_at": datetime.utcnow()
        }
        
        try:
            # Process CSV in chunks
            chunk_num = 0
            
            for chunk_df in pd.read_csv(csv_file_path, chunksize=chunk_size, low_memory=False):
                chunk_num += 1
                chunk_records = chunk_df.to_dict('records')
                stats["total_records"] += len(chunk_records)
                
                self.logger.info(f"Processing chunk {chunk_num} with {len(chunk_records)} records")
                
                # Process chunk
                chunk_stats = await self._process_csv_chunk(chunk_records, filter_hbot)
                
                # Update stats
                stats["processed_records"] += chunk_stats["processed"]
                stats["hbot_relevant_records"] += chunk_stats["hbot_relevant"]
                stats["successful_records"] += chunk_stats["successful"]
                stats["failed_records"] += chunk_stats["failed"]
                stats["validation_errors"].extend(chunk_stats["validation_errors"])
                stats["processing_errors"].extend(chunk_stats["processing_errors"])
                
                # Progress logging
                if chunk_num % 100 == 0:
                    self.logger.info(
                        f"Processed {stats['processed_records']} records "
                        f"({stats['hbot_relevant_records']} HBOT-relevant, "
                        f"{stats['successful_records']} successful)"
                    )
            
            stats["completed_at"] = datetime.utcnow()
            stats["duration_seconds"] = (stats["completed_at"] - stats["started_at"]).total_seconds()
            
            # Calculate rates
            if stats["processed_records"] > 0:
                stats["success_rate"] = (stats["successful_records"] / stats["processed_records"]) * 100
                stats["hbot_relevance_rate"] = (stats["hbot_relevant_records"] / stats["processed_records"]) * 100
            else:
                stats["success_rate"] = 0.0
                stats["hbot_relevance_rate"] = 0.0
            
            self.logger.info(
                f"NPPES CSV processing completed: {stats['successful_records']}/{stats['processed_records']} "
                f"records processed successfully ({stats['success_rate']:.1f}%), "
                f"{stats['hbot_relevant_records']} HBOT-relevant ({stats['hbot_relevance_rate']:.1f}%)"
            )
            
        except Exception as e:
            stats["error"] = str(e)
            self.logger.error(f"NPPES CSV processing failed: {str(e)}")
            raise DataConnectorError(f"NPPES CSV processing failed: {str(e)}")
        
        finally:
            # Clean up temporary CSV file if extracted from ZIP
            if file_path.suffix.lower() == '.zip' and csv_file_path != file_path:
                try:
                    csv_file_path.unlink()
                except:
                    pass
        
        return stats
    
    async def _extract_csv_from_zip(self, zip_path: Path) -> Path:
        """Extract CSV file from NPPES ZIP archive."""
        extract_dir = self.download_dir / "extracted"
        extract_dir.mkdir(exist_ok=True)
        
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            # Find the main CSV file (usually the largest one)
            csv_files = [name for name in zip_ref.namelist() if name.endswith('.csv')]
            
            if not csv_files:
                raise DataConnectorError("No CSV files found in NPPES ZIP archive")
            
            # Use the first CSV file (NPPES typically has one main file)
            csv_filename = csv_files[0]
            
            # Extract to temporary directory
            zip_ref.extract(csv_filename, extract_dir)
            
            return extract_dir / csv_filename
    
    async def _process_csv_chunk(
        self, 
        records: List[Dict[str, Any]], 
        filter_hbot: bool = True
    ) -> Dict[str, Any]:
        """Process a chunk of CSV records."""
        from app.db.session import async_session_maker
        from sqlalchemy import select
        
        chunk_stats = {
            "processed": 0,
            "hbot_relevant": 0,
            "successful": 0,
            "failed": 0,
            "validation_errors": [],
            "processing_errors": []
        }
        
        async with async_session_maker() as session:
            for record in records:
                try:
                    # Convert CSV record to NPPESProvider
                    provider = self._csv_record_to_provider(record)
                    if not provider:
                        continue
                    
                    chunk_stats["processed"] += 1
                    
                    # Check HBOT relevance if filtering enabled
                    if filter_hbot:
                        hbot_score = calculate_hbot_score(provider.dict())
                        if hbot_score < 10:  # Skip low-scoring providers
                            continue
                    
                    chunk_stats["hbot_relevant"] += 1
                    
                    # Process the provider record
                    clinic = await self.process_record(provider.dict())
                    if clinic:
                        # Check if clinic already exists
                        existing = await session.execute(
                            select(Clinic).where(Clinic.npi == clinic.npi)
                        )
                        existing_clinic = existing.scalar_one_or_none()
                        
                        if existing_clinic:
                            # Update existing clinic
                            for key, value in clinic.__dict__.items():
                                if not key.startswith('_') and value is not None:
                                    setattr(existing_clinic, key, value)
                        else:
                            # Add new clinic
                            session.add(clinic)
                        
                        chunk_stats["successful"] += 1
                    
                except Exception as e:
                    chunk_stats["failed"] += 1
                    chunk_stats["processing_errors"].append(f"Record processing failed: {str(e)}")
                    self.logger.debug(f"Failed to process CSV record: {str(e)}")
            
            # Commit chunk
            await session.commit()
        
        return chunk_stats
    
    def _csv_record_to_provider(self, record: Dict[str, Any]) -> Optional[NPPESProvider]:
        """Convert CSV record to NPPESProvider model."""
        try:
            # Map CSV fields to provider model fields
            # Note: Actual NPPES CSV field names may vary - adjust as needed
            provider_data = {
                "npi": record.get("NPI"),
                "entity_type_code": int(record.get("Entity Type Code", 0)),
                "provider_organization_name": record.get("Provider Organization Name (Legal Business Name)"),
                "provider_last_name": record.get("Provider Last Name (Legal Name)"),
                "provider_first_name": record.get("Provider First Name"),
                "provider_middle_name": record.get("Provider Middle Name"),
                "provider_name_prefix": record.get("Provider Name Prefix Text"),
                "provider_name_suffix": record.get("Provider Name Suffix Text"),
                "provider_credential": record.get("Provider Credential Text"),
                "npi_status": record.get("NPI Status"),
                "provider_enumeration_date": self._parse_date(record.get("Provider Enumeration Date")),
                "last_update_date": self._parse_date(record.get("Last Update Date")),
            }
            
            # Add address information
            business_address = {
                "address_1": record.get("Provider Business Mailing Address Line 1"),
                "address_2": record.get("Provider Business Mailing Address Line 2"), 
                "city": record.get("Provider Business Mailing Address City Name"),
                "state": record.get("Provider Business Mailing Address State Name"),
                "postal_code": record.get("Provider Business Mailing Address Postal Code"),
                "telephone_number": record.get("Provider Business Mailing Address Telephone Number"),
            }
            
            practice_address = {
                "address_1": record.get("Provider Business Practice Location Address Line 1"),
                "address_2": record.get("Provider Business Practice Location Address Line 2"),
                "city": record.get("Provider Business Practice Location Address City Name"), 
                "state": record.get("Provider Business Practice Location Address State Name"),
                "postal_code": record.get("Provider Business Practice Location Address Postal Code"),
                "telephone_number": record.get("Provider Business Practice Location Address Telephone Number"),
            }
            
            # Only include addresses if they have data
            if any(business_address.values()):
                from .models import NPPESAddress
                provider_data["provider_business_mailing_address"] = NPPESAddress(**business_address)
            
            if any(practice_address.values()):
                from .models import NPPESAddress
                provider_data["provider_business_practice_location_address"] = NPPESAddress(**practice_address)
            
            # Add taxonomy information (simplified - real CSV has multiple taxonomy fields)
            taxonomies = []
            for i in range(1, 16):  # NPPES supports up to 15 taxonomies
                taxonomy_code = record.get(f"Healthcare Provider Taxonomy Code_{i}")
                if taxonomy_code:
                    from .models import NPPESTaxonomy
                    taxonomies.append(NPPESTaxonomy(
                        code=taxonomy_code,
                        desc=record.get(f"Healthcare Provider Taxonomy Description_{i}"),
                        primary=(i == 1)  # First taxonomy is typically primary
                    ))
            
            provider_data["taxonomies"] = taxonomies
            
            return NPPESProvider(**provider_data)
            
        except Exception as e:
            self.logger.debug(f"Failed to convert CSV record to provider: {str(e)}")
            return None
    
    def _parse_date(self, date_str: str) -> Optional[datetime]:
        """Parse date string from NPPES CSV."""
        if not date_str:
            return None
        
        try:
            # NPPES typically uses MM/DD/YYYY format
            return datetime.strptime(date_str, "%m/%d/%Y")
        except:
            try:
                # Try YYYY-MM-DD format
                return datetime.strptime(date_str, "%Y-%m-%d")
            except:
                return None
    
    def validate_record(self, record: Dict[str, Any]) -> ValidationResult:
        """Validate NPPES provider record."""
        result = NPPESValidationResult()
        
        # Validate NPI
        npi = record.get("npi")
        if not npi:
            result.add_error("NPI is required")
            result.npi_valid = False
        else:
            formatted_npi = format_npi(npi)
            if not formatted_npi:
                result.add_error("Invalid NPI format")
                result.npi_valid = False
            elif self.config.verify_checksum and not validate_npi_checksum(formatted_npi):
                result.add_error("Invalid NPI checksum")
                result.npi_valid = False
        
        # Validate entity type
        entity_type = record.get("entity_type_code")
        if entity_type not in [1, 2]:
            result.add_error("Invalid entity type code")
        
        # Validate required fields based on entity type
        if entity_type == 1:  # Individual
            if not record.get("provider_last_name"):
                result.add_error("Last name is required for individual providers")
                result.required_fields_present = False
        elif entity_type == 2:  # Organization
            if not record.get("provider_organization_name"):
                result.add_error("Organization name is required for organization providers")
                result.required_fields_present = False
        
        # Validate taxonomies
        taxonomies = record.get("taxonomies", [])
        if not taxonomies:
            result.add_error("At least one taxonomy is required")
            result.taxonomy_valid = False
        
        # Validate addresses
        business_address = record.get("provider_business_mailing_address")
        practice_address = record.get("provider_business_practice_location_address")
        
        if not business_address and not practice_address:
            result.add_error("At least one address is required")
            result.address_valid = False
        
        # Convert to base ValidationResult
        base_result = ValidationResult(
            is_valid=result.is_valid,
            record_count=1,
            error_count=len(result.errors),
            errors=result.errors
        )
        
        return base_result
    
    async def process_record(self, record: Dict[str, Any]) -> Optional[Clinic]:
        """Process NPPES provider record and convert to Clinic model."""
        try:
            # Create NPPESProvider from record
            if isinstance(record, dict):
                provider = NPPESProvider(**record)
            else:
                provider = record
            
            # Skip inactive providers
            if not provider.is_active():
                return None
            
            # Get primary address
            address = provider.get_primary_address()
            if not address:
                return None
            
            # Calculate HBOT score
            hbot_score = calculate_hbot_score(provider.dict())
            
            # Create Clinic model
            clinic = Clinic(
                npi=provider.npi,
                name=provider.get_provider_name(),
                address=address.get_full_address() if address else None,
                city=address.city if address else None,
                state=extract_state_from_address(address.dict()) if address else None,
                zip=extract_zip_code(address.postal_code) if address and address.postal_code else None,
                phone=normalize_phone_number(address.telephone_number) if address and address.telephone_number else None,
                taxonomy=[t.code for t in provider.taxonomies] if provider.taxonomies else [],
                hbot_score=hbot_score
            )
            
            # Add source ID
            clinic.add_source_id("nppes", provider.npi)
            
            return clinic
            
        except Exception as e:
            self.logger.warning(f"Failed to process NPPES record: {str(e)}")
            return None
    
    def get_source_name(self) -> str:
        """Get the data source name."""
        return "nppes"