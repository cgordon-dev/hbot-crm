"""
State Portal Data Ingestion Tasks

Tasks for ingesting data from various state healthcare licensing portals and
professional licensing boards across different states.
"""

import asyncio
import re
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from urllib.parse import urljoin

import aiohttp
from bs4 import BeautifulSoup
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import BaseETLTask, ETLConnectionError, ETLProcessingError

logger = get_logger(__name__)

# State portal configurations
STATE_PORTALS = {
    'CA': {
        'name': 'California Medical Board',
        'base_url': 'https://www.mbc.ca.gov',
        'search_endpoint': '/breeze/license-lookup/',
        'license_types': ['MD', 'DO'],
        'rate_limit': 2.0,  # seconds between requests
    },
    'FL': {
        'name': 'Florida Department of Health',
        'base_url': 'https://appsmqa.doh.state.fl.us',
        'search_endpoint': '/MQASearchServices/HealthcareProviders',
        'license_types': ['MD', 'DO', 'PA', 'NP'],
        'rate_limit': 1.5,
    },
    'TX': {
        'name': 'Texas Medical Board',
        'base_url': 'https://vo.tmb.state.tx.us',
        'search_endpoint': '/publicfilesearch/PhysicianDetails.aspx',
        'license_types': ['MD', 'DO'],
        'rate_limit': 2.5,
    },
    'NY': {
        'name': 'New York State Education Department',
        'base_url': 'http://www.op.nysed.gov',
        'search_endpoint': '/prof/med/medsearch.htm',
        'license_types': ['MD', 'DO', 'PA', 'NP'],
        'rate_limit': 3.0,
    },
    'IL': {
        'name': 'Illinois Department of Financial and Professional Regulation',
        'base_url': 'https://www.idfpr.com',
        'search_endpoint': '/LicenseLookup/LicenseLookup.asp',
        'license_types': ['MD', 'DO'],
        'rate_limit': 2.0,
    },
}


class StatePortalProcessor:
    """Handles state portal data scraping and processing."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
        self.client_session: Optional[aiohttp.ClientSession] = None
    
    async def __aenter__(self):
        """Async context manager entry."""
        self.client_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30),
            headers={
                'User-Agent': 'ClinicLead CRM Data Collector 1.0',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            }
        )
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.client_session:
            await self.client_session.close()
    
    async def search_provider_by_npi(self, state: str, npi: str) -> Optional[Dict[str, Any]]:
        """
        Search for provider information by NPI in state portal.
        
        Args:
            state: State code (e.g., 'CA', 'FL')
            npi: National Provider Identifier
            
        Returns:
            Provider information from state portal or None if not found
        """
        if state not in STATE_PORTALS:
            logger.warning(f"State portal not configured for: {state}")
            return None
        
        portal_config = STATE_PORTALS[state]
        
        try:
            # Get clinic info to use for search
            result = await self.session.execute(
                select(Clinic).where(Clinic.npi == npi)
            )
            clinic = result.scalar_one_or_none()
            
            if not clinic:
                logger.warning(f"Clinic not found for NPI: {npi}")
                return None
            
            # Search by provider name (since most portals don't search by NPI)
            search_result = await self._search_by_name(
                state, clinic.name, portal_config
            )
            
            if search_result:
                # Validate match using additional criteria
                if self._validate_provider_match(clinic, search_result):
                    return search_result
            
            return None
            
        except Exception as e:
            logger.error(f"Error searching state portal {state} for NPI {npi}: {str(e)}")
            return None
    
    async def _search_by_name(
        self, 
        state: str, 
        provider_name: str, 
        portal_config: Dict
    ) -> Optional[Dict[str, Any]]:
        """Search state portal by provider name."""
        
        # State-specific search implementations
        if state == 'CA':
            return await self._search_california(provider_name, portal_config)
        elif state == 'FL':
            return await self._search_florida(provider_name, portal_config)
        elif state == 'TX':
            return await self._search_texas(provider_name, portal_config)
        elif state == 'NY':
            return await self._search_new_york(provider_name, portal_config)
        elif state == 'IL':
            return await self._search_illinois(provider_name, portal_config)
        else:
            logger.warning(f"Search not implemented for state: {state}")
            return None
    
    async def _search_california(self, provider_name: str, config: Dict) -> Optional[Dict]:
        """Search California Medical Board portal."""
        try:
            search_url = urljoin(config['base_url'], config['search_endpoint'])
            
            # Parse provider name
            name_parts = provider_name.split()
            if len(name_parts) < 2:
                return None
            
            last_name = name_parts[-1]
            first_name = name_parts[0]
            
            # Prepare search parameters
            params = {
                'lastName': last_name,
                'firstName': first_name,
                'licenseType': 'MD',  # Search for MD first
            }
            
            async with self.client_session.get(search_url, params=params) as response:
                if response.status != 200:
                    return None
                
                html = await response.text()
                soup = BeautifulSoup(html, 'html.parser')
                
                # Parse search results
                return self._parse_california_results(soup, provider_name)
                
        except Exception as e:
            logger.error(f"California portal search error: {str(e)}")
            return None
    
    async def _search_florida(self, provider_name: str, config: Dict) -> Optional[Dict]:
        """Search Florida Department of Health portal."""
        try:
            # Florida portal implementation would go here
            # This is a placeholder for the actual implementation
            logger.info(f"Florida portal search for: {provider_name}")
            return None
            
        except Exception as e:
            logger.error(f"Florida portal search error: {str(e)}")
            return None
    
    async def _search_texas(self, provider_name: str, config: Dict) -> Optional[Dict]:
        """Search Texas Medical Board portal."""
        try:
            # Texas portal implementation would go here
            logger.info(f"Texas portal search for: {provider_name}")
            return None
            
        except Exception as e:
            logger.error(f"Texas portal search error: {str(e)}")
            return None
    
    async def _search_new_york(self, provider_name: str, config: Dict) -> Optional[Dict]:
        """Search New York State Education Department portal."""
        try:
            # New York portal implementation would go here
            logger.info(f"New York portal search for: {provider_name}")
            return None
            
        except Exception as e:
            logger.error(f"New York portal search error: {str(e)}")
            return None
    
    async def _search_illinois(self, provider_name: str, config: Dict) -> Optional[Dict]:
        """Search Illinois IDFPR portal."""
        try:
            # Illinois portal implementation would go here
            logger.info(f"Illinois portal search for: {provider_name}")
            return None
            
        except Exception as e:
            logger.error(f"Illinois portal search error: {str(e)}")
            return None
    
    def _parse_california_results(self, soup: BeautifulSoup, provider_name: str) -> Optional[Dict]:
        """Parse California Medical Board search results."""
        try:
            # Look for results table
            results_table = soup.find('table', {'class': 'search-results'})
            if not results_table:
                return None
            
            # Parse first result (assuming best match)
            first_row = results_table.find('tr', {'class': 'result-row'})
            if not first_row:
                return None
            
            # Extract license information
            cells = first_row.find_all('td')
            if len(cells) < 4:
                return None
            
            license_info = {
                'name': cells[0].get_text(strip=True),
                'license_number': cells[1].get_text(strip=True),
                'license_type': cells[2].get_text(strip=True),
                'status': cells[3].get_text(strip=True),
                'state': 'CA',
                'portal_source': 'California Medical Board',
                'last_verified': datetime.utcnow(),
            }
            
            # Extract additional details if available
            if len(cells) > 4:
                license_info['expiration_date'] = cells[4].get_text(strip=True)
            
            return license_info
            
        except Exception as e:
            logger.error(f"Error parsing California results: {str(e)}")
            return None
    
    def _validate_provider_match(self, clinic: Clinic, search_result: Dict) -> bool:
        """
        Validate that search result matches the clinic record.
        
        Args:
            clinic: Clinic database record
            search_result: Search result from state portal
            
        Returns:
            True if results match, False otherwise
        """
        # Compare names (allowing for variations)
        clinic_name = clinic.name.lower().strip()
        result_name = search_result.get('name', '').lower().strip()
        
        # Simple name matching - could be enhanced with fuzzy matching
        name_similarity = self._calculate_name_similarity(clinic_name, result_name)
        
        # Must have reasonable name similarity
        if name_similarity < 0.7:
            return False
        
        # Check state match
        if clinic.state and search_result.get('state'):
            if clinic.state.upper() != search_result.get('state').upper():
                return False
        
        return True
    
    def _calculate_name_similarity(self, name1: str, name2: str) -> float:
        """Calculate similarity between two names."""
        # Simple implementation - could use Levenshtein distance or other algorithms
        name1_words = set(name1.split())
        name2_words = set(name2.split())
        
        if not name1_words or not name2_words:
            return 0.0
        
        intersection = name1_words.intersection(name2_words)
        union = name1_words.union(name2_words)
        
        return len(intersection) / len(union) if union else 0.0
    
    async def update_clinic_with_state_data(
        self, 
        clinic_id: int, 
        state_data: Dict[str, Any]
    ) -> bool:
        """
        Update clinic record with state portal data.
        
        Args:
            clinic_id: Clinic database ID
            state_data: Data from state portal
            
        Returns:
            True if updated successfully
        """
        try:
            # Prepare update data
            update_data = {
                'state_license_number': state_data.get('license_number'),
                'state_license_type': state_data.get('license_type'),
                'state_license_status': state_data.get('status'),
                'state_license_verified': datetime.utcnow(),
            }
            
            # Parse expiration date if available
            if state_data.get('expiration_date'):
                try:
                    exp_date = datetime.strptime(
                        state_data['expiration_date'], '%m/%d/%Y'
                    ).date()
                    update_data['state_license_expiration'] = exp_date
                except ValueError:
                    pass  # Skip if date format is unexpected
            
            # Add state data to metadata
            state_metadata = {
                'portal_source': state_data.get('portal_source'),
                'last_portal_check': datetime.utcnow().isoformat(),
                'state_verification': state_data
            }
            
            await self.session.execute(
                update(Clinic)
                .where(Clinic.id == clinic_id)
                .values(
                    state_metadata=state_metadata,
                    **update_data
                )
            )
            
            return True
            
        except Exception as e:
            logger.error(f"Error updating clinic {clinic_id} with state data: {str(e)}")
            return False


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.sync_state_licensing_data",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def sync_state_licensing_data(
    self, 
    state: str, 
    limit: Optional[int] = None,
    force_update: bool = False
) -> Dict[str, Any]:
    """
    Sync licensing data from state portal for clinics in a specific state.
    
    Args:
        state: State code to sync (e.g., 'CA', 'FL')
        limit: Maximum number of clinics to process
        force_update: Force update even if recently checked
        
    Returns:
        Sync operation results
    """
    async def _sync():
        async with async_session_maker() as session:
            async with StatePortalProcessor(session) as processor:
                
                logger.info(f"Starting state licensing data sync for: {state}")
                
                if state not in STATE_PORTALS:
                    raise ETLProcessingError(f"State portal not configured for: {state}")
                
                # Get clinics in the state that need license verification
                cutoff_date = datetime.utcnow() - timedelta(days=90)  # Check quarterly
                
                query = select(Clinic).where(
                    Clinic.state == state.upper(),
                    (Clinic.state_license_verified.is_(None)) |
                    (Clinic.state_license_verified < cutoff_date) |
                    (force_update == True)
                )
                
                if limit:
                    query = query.limit(limit)
                
                result = await session.execute(query)
                clinics = result.scalars().all()
                
                if not clinics:
                    logger.info(f"No clinics need license verification in {state}")
                    return {"status": "no_updates_needed", "state": state}
                
                logger.info(f"Verifying licenses for {len(clinics)} clinics in {state}")
                
                stats = {
                    'state': state,
                    'clinics_checked': 0,
                    'licenses_found': 0,
                    'licenses_updated': 0,
                    'errors': 0,
                    'rate_limited': 0
                }
                
                portal_config = STATE_PORTALS[state]
                rate_limit = portal_config.get('rate_limit', 2.0)
                
                for i, clinic in enumerate(clinics):
                    try:
                        # Rate limiting
                        if i > 0:
                            await asyncio.sleep(rate_limit)
                        
                        # Search state portal
                        state_data = await processor.search_provider_by_npi(state, clinic.npi)
                        
                        stats['clinics_checked'] += 1
                        
                        if state_data:
                            stats['licenses_found'] += 1
                            
                            # Update clinic with state data
                            if await processor.update_clinic_with_state_data(clinic.id, state_data):
                                stats['licenses_updated'] += 1
                        else:
                            # Mark as checked even if no data found
                            await session.execute(
                                update(Clinic)
                                .where(Clinic.id == clinic.id)
                                .values(state_license_verified=datetime.utcnow())
                            )
                        
                        # Update progress
                        self.update_progress(
                            i + 1,
                            len(clinics),
                            f"Processed {i + 1} clinics in {state}"
                        )
                        
                        # Commit periodically
                        if (i + 1) % 10 == 0:
                            await session.commit()
                        
                    except aiohttp.ClientResponseError as e:
                        if e.status == 429:  # Rate limited
                            stats['rate_limited'] += 1
                            logger.warning(f"Rate limited by {state} portal, waiting longer")
                            await asyncio.sleep(rate_limit * 3)
                        else:
                            stats['errors'] += 1
                            self.record_error(f"HTTP error for clinic {clinic.npi}: {str(e)}")
                    
                    except Exception as e:
                        stats['errors'] += 1
                        logger.error(f"Error processing clinic {clinic.npi}: {str(e)}")
                        self.record_error(f"Clinic processing failed: {str(e)}")
                
                # Final commit
                await session.commit()
                
                logger.info(f"State licensing sync completed for {state}: {stats}")
                return stats
    
    return asyncio.run(_sync())


@celery_app.task(
    bind=True,
    base=BaseETLTask,
    name="app.tasks.ingestion.process_state_portal_batch",
    max_retries=1,
    default_retry_delay=900,  # 15 minutes
)
def process_state_portal_batch(self, npi_list: List[str], state: str) -> Dict[str, Any]:
    """
    Process a batch of NPIs for state portal licensing verification.
    
    Args:
        npi_list: List of NPI numbers to verify
        state: State code
        
    Returns:
        Processing results
    """
    async def _process():
        async with async_session_maker() as session:
            async with StatePortalProcessor(session) as processor:
                
                logger.info(f"Processing state portal batch: {len(npi_list)} NPIs in {state}")
                
                stats = {
                    'npis_processed': 0,
                    'licenses_found': 0,
                    'licenses_updated': 0,
                    'errors': 0
                }
                
                portal_config = STATE_PORTALS.get(state, {})
                rate_limit = portal_config.get('rate_limit', 2.0)
                
                for i, npi in enumerate(npi_list):
                    try:
                        # Rate limiting
                        if i > 0:
                            await asyncio.sleep(rate_limit)
                        
                        # Search state portal
                        state_data = await processor.search_provider_by_npi(state, npi)
                        
                        stats['npis_processed'] += 1
                        
                        if state_data:
                            stats['licenses_found'] += 1
                            
                            # Get clinic ID
                            result = await session.execute(
                                select(Clinic.id).where(Clinic.npi == npi)
                            )
                            clinic_id = result.scalar_one_or_none()
                            
                            if clinic_id and await processor.update_clinic_with_state_data(clinic_id, state_data):
                                stats['licenses_updated'] += 1
                        
                        # Update progress
                        self.update_progress(
                            i + 1,
                            len(npi_list),
                            f"Processed {i + 1} NPIs"
                        )
                        
                    except Exception as e:
                        stats['errors'] += 1
                        logger.error(f"Error processing NPI {npi}: {str(e)}")
                        self.record_error(f"NPI processing failed: {str(e)}")
                
                await session.commit()
                
                logger.info(f"State portal batch processing completed: {stats}")
                return stats
    
    return asyncio.run(_process())