"""
Geocoding Processing Tasks

Tasks for geocoding clinic addresses using various geocoding services
including Google Maps API, OpenStreetMap/Nominatim, and batch processing.
"""

import asyncio
import aiohttp
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from urllib.parse import quote

from sqlalchemy import select, update, or_
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import BatchETLTask, ETLConnectionError, ETLProcessingError

logger = get_logger(__name__)


class GeocodingProcessor:
    """Handles geocoding of clinic addresses using multiple services."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
        self.client_session: Optional[aiohttp.ClientSession] = None
    
    async def __aenter__(self):
        """Async context manager entry."""
        self.client_session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30),
            headers={'User-Agent': 'ClinicLead CRM Geocoding Service 1.0'}
        )
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.client_session:
            await self.client_session.close()
    
    def format_address(self, clinic: Clinic) -> str:
        """Format clinic address for geocoding."""
        address_parts = []
        
        if clinic.address_line1:
            address_parts.append(clinic.address_line1.strip())
        
        if clinic.address_line2:
            address_parts.append(clinic.address_line2.strip())
        
        if clinic.city:
            address_parts.append(clinic.city.strip())
        
        if clinic.state:
            address_parts.append(clinic.state.strip())
        
        if clinic.zip_code:
            address_parts.append(clinic.zip_code.strip())
        
        return ', '.join(address_parts)
    
    async def geocode_with_google(self, address: str) -> Optional[Dict[str, Any]]:
        """
        Geocode address using Google Maps Geocoding API.
        
        Args:
            address: Address string to geocode
            
        Returns:
            Geocoding result or None if failed
        """
        if not self.settings.GOOGLE_PLACES_API_KEY:
            logger.warning("Google Places API key not configured")
            return None
        
        try:
            url = "https://maps.googleapis.com/maps/api/geocode/json"
            params = {
                'address': address,
                'key': self.settings.GOOGLE_PLACES_API_KEY,
                'region': 'us'  # Bias towards US results
            }
            
            async with self.client_session.get(url, params=params) as response:
                if response.status != 200:
                    logger.error(f"Google Geocoding API error: HTTP {response.status}")
                    return None
                
                data = await response.json()
                
                if data['status'] != 'OK' or not data.get('results'):
                    logger.warning(f"Google geocoding failed for address: {address}")
                    return None
                
                # Get first result
                result = data['results'][0]
                location = result['geometry']['location']
                
                return {
                    'latitude': location['lat'],
                    'longitude': location['lng'],
                    'formatted_address': result['formatted_address'],
                    'accuracy': self._get_google_accuracy(result),
                    'service': 'google',
                    'place_id': result.get('place_id'),
                    'address_components': result.get('address_components', [])
                }
                
        except Exception as e:
            logger.error(f"Google geocoding error for '{address}': {str(e)}")
            return None
    
    def _get_google_accuracy(self, result: Dict) -> str:
        """Determine accuracy level from Google geocoding result."""
        location_type = result.get('geometry', {}).get('location_type', 'UNKNOWN')
        
        if location_type == 'ROOFTOP':
            return 'high'
        elif location_type == 'RANGE_INTERPOLATED':
            return 'medium'
        elif location_type == 'GEOMETRIC_CENTER':
            return 'low'
        else:
            return 'unknown'
    
    async def geocode_with_nominatim(self, address: str) -> Optional[Dict[str, Any]]:
        """
        Geocode address using OpenStreetMap Nominatim service.
        
        Args:
            address: Address string to geocode
            
        Returns:
            Geocoding result or None if failed
        """
        try:
            # Add delay to respect Nominatim usage policy
            await asyncio.sleep(1.0)
            
            url = "https://nominatim.openstreetmap.org/search"
            params = {
                'q': address,
                'format': 'json',
                'limit': 1,
                'countrycodes': 'us',
                'addressdetails': 1
            }
            
            async with self.client_session.get(url, params=params) as response:
                if response.status != 200:
                    logger.error(f"Nominatim API error: HTTP {response.status}")
                    return None
                
                data = await response.json()
                
                if not data:
                    logger.warning(f"Nominatim geocoding failed for address: {address}")
                    return None
                
                # Get first result
                result = data[0]
                
                return {
                    'latitude': float(result['lat']),
                    'longitude': float(result['lon']),
                    'formatted_address': result['display_name'],
                    'accuracy': self._get_nominatim_accuracy(result),
                    'service': 'nominatim',
                    'osm_id': result.get('osm_id'),
                    'place_id': result.get('place_id'),
                    'address_components': result.get('address', {})
                }
                
        except Exception as e:
            logger.error(f"Nominatim geocoding error for '{address}': {str(e)}")
            return None
    
    def _get_nominatim_accuracy(self, result: Dict) -> str:
        """Determine accuracy level from Nominatim result."""
        osm_type = result.get('osm_type', '')
        category = result.get('category', '')
        
        if osm_type == 'way' and category in ['building', 'place']:
            return 'high'
        elif osm_type == 'relation' and category == 'place':
            return 'medium'
        else:
            return 'low'
    
    async def geocode_address(self, address: str) -> Optional[Dict[str, Any]]:
        """
        Geocode address using available services with fallback.
        
        Args:
            address: Address string to geocode
            
        Returns:
            Best geocoding result or None if all failed
        """
        if not address or not address.strip():
            return None
        
        results = []
        
        # Try Google first if available
        if self.settings.GOOGLE_PLACES_API_KEY:
            google_result = await self.geocode_with_google(address)
            if google_result:
                results.append(google_result)
        
        # Try Nominatim as fallback
        nominatim_result = await self.geocode_with_nominatim(address)
        if nominatim_result:
            results.append(nominatim_result)
        
        if not results:
            return None
        
        # Prefer Google results for accuracy, otherwise use first available
        google_results = [r for r in results if r['service'] == 'google']
        if google_results:
            return google_results[0]
        
        return results[0]
    
    def validate_coordinates(self, latitude: float, longitude: float) -> bool:
        """
        Validate latitude/longitude coordinates.
        
        Args:
            latitude: Latitude value
            longitude: Longitude value
            
        Returns:
            True if coordinates are valid
        """
        # Basic coordinate validation
        if not (-90 <= latitude <= 90):
            return False
        
        if not (-180 <= longitude <= 180):
            return False
        
        # Check for obviously invalid coordinates (0,0 or similar)
        if abs(latitude) < 0.001 and abs(longitude) < 0.001:
            return False
        
        # For US-focused application, check if coordinates are roughly in North America
        if not (15 <= latitude <= 75 and -175 <= longitude <= -50):
            logger.warning(f"Coordinates outside expected US range: {latitude}, {longitude}")
        
        return True
    
    async def update_clinic_coordinates(
        self, 
        clinic_id: int, 
        geocoding_result: Dict[str, Any]
    ) -> bool:
        """
        Update clinic record with geocoding results.
        
        Args:
            clinic_id: Clinic database ID
            geocoding_result: Geocoding result data
            
        Returns:
            True if updated successfully
        """
        try:
            # Validate coordinates
            lat = geocoding_result['latitude']
            lng = geocoding_result['longitude']
            
            if not self.validate_coordinates(lat, lng):
                logger.warning(f"Invalid coordinates for clinic {clinic_id}: {lat}, {lng}")
                return False
            
            # Prepare update data
            update_data = {
                'latitude': lat,
                'longitude': lng,
                'geocoded_address': geocoding_result['formatted_address'],
                'geocoding_accuracy': geocoding_result['accuracy'],
                'geocoding_service': geocoding_result['service'],
                'geocoded_at': datetime.utcnow(),
            }
            
            # Add geocoding metadata
            geocoding_metadata = {
                'geocoding_result': geocoding_result,
                'geocoded_timestamp': datetime.utcnow().isoformat()
            }
            
            await self.session.execute(
                update(Clinic)
                .where(Clinic.id == clinic_id)
                .values(
                    geocoding_metadata=geocoding_metadata,
                    **update_data
                )
            )
            
            return True
            
        except Exception as e:
            logger.error(f"Error updating clinic {clinic_id} with coordinates: {str(e)}")
            return False


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.geocode_clinic_addresses",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def geocode_clinic_addresses(
    self,
    clinic_ids: Optional[List[int]] = None,
    force_update: bool = False,
    batch_size: int = 100
) -> Dict[str, Any]:
    """
    Geocode clinic addresses using available geocoding services.
    
    Args:
        clinic_ids: Specific clinic IDs to geocode (None for all)
        force_update: Force geocoding even if already geocoded
        batch_size: Number of addresses to process per batch
        
    Returns:
        Geocoding operation results
    """
    async def _geocode():
        async with async_session_maker() as session:
            async with GeocodingProcessor(session) as processor:
                
                logger.info("Starting clinic address geocoding")
                
                # Build query for clinics needing geocoding
                query = select(Clinic).where(
                    Clinic.is_active == True,
                    Clinic.address_line1.is_not(None),
                    Clinic.city.is_not(None),
                    Clinic.state.is_not(None)
                )
                
                if not force_update:
                    # Only geocode clinics without coordinates or old geocoding
                    cutoff_date = datetime.utcnow() - timedelta(days=90)
                    query = query.where(
                        or_(
                            Clinic.latitude.is_(None),
                            Clinic.longitude.is_(None),
                            Clinic.geocoded_at.is_(None),
                            Clinic.geocoded_at < cutoff_date
                        )
                    )
                
                if clinic_ids:
                    query = query.where(Clinic.id.in_(clinic_ids))
                
                result = await session.execute(query)
                clinics = result.scalars().all()
                
                if not clinics:
                    logger.info("No clinics need geocoding")
                    return {"status": "no_geocoding_needed", "clinics_processed": 0}
                
                logger.info(f"Geocoding addresses for {len(clinics)} clinics")
                
                stats = {
                    'total_clinics': len(clinics),
                    'successfully_geocoded': 0,
                    'geocoding_failed': 0,
                    'invalid_coordinates': 0,
                    'google_geocoded': 0,
                    'nominatim_geocoded': 0,
                    'geocoding_results': []
                }
                
                # Process clinics with rate limiting
                for i, clinic in enumerate(clinics):
                    try:
                        # Format address for geocoding
                        address = processor.format_address(clinic)
                        
                        if not address:
                            stats['geocoding_failed'] += 1
                            logger.warning(f"No address to geocode for clinic {clinic.id}")
                            continue
                        
                        # Geocode address
                        geocoding_result = await processor.geocode_address(address)
                        
                        if geocoding_result:
                            # Update clinic with coordinates
                            if await processor.update_clinic_coordinates(clinic.id, geocoding_result):
                                stats['successfully_geocoded'] += 1
                                
                                # Track service usage
                                if geocoding_result['service'] == 'google':
                                    stats['google_geocoded'] += 1
                                elif geocoding_result['service'] == 'nominatim':
                                    stats['nominatim_geocoded'] += 1
                                
                                stats['geocoding_results'].append({
                                    'clinic_id': clinic.id,
                                    'npi': clinic.npi,
                                    'address': address,
                                    'latitude': geocoding_result['latitude'],
                                    'longitude': geocoding_result['longitude'],
                                    'service': geocoding_result['service'],
                                    'accuracy': geocoding_result['accuracy']
                                })
                            else:
                                stats['invalid_coordinates'] += 1
                        else:
                            stats['geocoding_failed'] += 1
                            logger.warning(f"Geocoding failed for clinic {clinic.id}: {address}")
                        
                        # Update progress
                        self.update_progress(
                            i + 1,
                            len(clinics),
                            f"Geocoded {stats['successfully_geocoded']} addresses"
                        )
                        
                        # Commit periodically
                        if (i + 1) % 10 == 0:
                            await session.commit()
                        
                        # Rate limiting - especially important for Nominatim
                        if (i + 1) % batch_size == 0:
                            await asyncio.sleep(2.0)
                        
                    except Exception as e:
                        stats['geocoding_failed'] += 1
                        logger.error(f"Error geocoding clinic {clinic.id}: {str(e)}")
                        self.record_error(f"Geocoding failed for clinic {clinic.id}: {str(e)}")
                
                # Final commit
                await session.commit()
                
                logger.info(f"Geocoding completed: {stats}")
                return stats
    
    return asyncio.run(_geocode())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.batch_geocode_addresses",
    max_retries=1,
    default_retry_delay=3600,  # 1 hour
)
def batch_geocode_addresses(
    self,
    addresses: List[Dict[str, Any]],
    service: str = 'auto'
) -> Dict[str, Any]:
    """
    Batch geocode a list of addresses.
    
    Args:
        addresses: List of address dictionaries with 'clinic_id' and 'address'
        service: Geocoding service to use ('google', 'nominatim', 'auto')
        
    Returns:
        Batch geocoding results
    """
    async def _batch_geocode():
        async with async_session_maker() as session:
            async with GeocodingProcessor(session) as processor:
                
                logger.info(f"Starting batch geocoding of {len(addresses)} addresses")
                
                stats = {
                    'total_addresses': len(addresses),
                    'successfully_geocoded': 0,
                    'geocoding_failed': 0,
                    'results': []
                }
                
                for i, addr_info in enumerate(addresses):
                    try:
                        clinic_id = addr_info['clinic_id']
                        address = addr_info['address']
                        
                        # Choose geocoding method
                        if service == 'google':
                            result = await processor.geocode_with_google(address)
                        elif service == 'nominatim':
                            result = await processor.geocode_with_nominatim(address)
                        else:  # auto
                            result = await processor.geocode_address(address)
                        
                        if result:
                            # Update clinic
                            if await processor.update_clinic_coordinates(clinic_id, result):
                                stats['successfully_geocoded'] += 1
                                stats['results'].append({
                                    'clinic_id': clinic_id,
                                    'success': True,
                                    'latitude': result['latitude'],
                                    'longitude': result['longitude'],
                                    'service': result['service']
                                })
                            else:
                                stats['geocoding_failed'] += 1
                                stats['results'].append({
                                    'clinic_id': clinic_id,
                                    'success': False,
                                    'error': 'Invalid coordinates'
                                })
                        else:
                            stats['geocoding_failed'] += 1
                            stats['results'].append({
                                'clinic_id': clinic_id,
                                'success': False,
                                'error': 'Geocoding service failed'
                            })
                        
                        # Update progress
                        self.update_progress(
                            i + 1,
                            len(addresses),
                            f"Processed {i + 1} addresses"
                        )
                        
                        # Rate limiting
                        if service == 'nominatim':
                            await asyncio.sleep(1.0)
                        elif service == 'google':
                            await asyncio.sleep(0.1)
                        
                    except Exception as e:
                        stats['geocoding_failed'] += 1
                        logger.error(f"Batch geocoding error for address {addr_info}: {str(e)}")
                        stats['results'].append({
                            'clinic_id': addr_info.get('clinic_id'),
                            'success': False,
                            'error': str(e)
                        })
                
                await session.commit()
                
                logger.info(f"Batch geocoding completed: {stats}")
                return stats
    
    return asyncio.run(_batch_geocode())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.validate_coordinates",
    max_retries=1,
    default_retry_delay=600,  # 10 minutes
)
def validate_coordinates(
    self,
    clinic_ids: Optional[List[int]] = None,
    fix_invalid: bool = True
) -> Dict[str, Any]:
    """
    Validate existing coordinates and optionally fix invalid ones.
    
    Args:
        clinic_ids: Specific clinic IDs to validate
        fix_invalid: Whether to attempt re-geocoding invalid coordinates
        
    Returns:
        Coordinate validation results
    """
    async def _validate():
        async with async_session_maker() as session:
            processor = GeocodingProcessor(session)
            
            logger.info("Starting coordinate validation")
            
            # Build query for clinics with coordinates
            query = select(Clinic).where(
                Clinic.is_active == True,
                Clinic.latitude.is_not(None),
                Clinic.longitude.is_not(None)
            )
            
            if clinic_ids:
                query = query.where(Clinic.id.in_(clinic_ids))
            
            result = await session.execute(query)
            clinics = result.scalars().all()
            
            logger.info(f"Validating coordinates for {len(clinics)} clinics")
            
            stats = {
                'total_clinics': len(clinics),
                'valid_coordinates': 0,
                'invalid_coordinates': 0,
                'fixed_coordinates': 0,
                'validation_results': []
            }
            
            invalid_clinics = []
            
            for clinic in clinics:
                is_valid = processor.validate_coordinates(clinic.latitude, clinic.longitude)
                
                if is_valid:
                    stats['valid_coordinates'] += 1
                else:
                    stats['invalid_coordinates'] += 1
                    invalid_clinics.append(clinic)
                    
                    stats['validation_results'].append({
                        'clinic_id': clinic.id,
                        'npi': clinic.npi,
                        'latitude': clinic.latitude,
                        'longitude': clinic.longitude,
                        'valid': is_valid
                    })
            
            # Attempt to fix invalid coordinates if requested
            if fix_invalid and invalid_clinics:
                logger.info(f"Attempting to fix {len(invalid_clinics)} invalid coordinates")
                
                async with GeocodingProcessor(session) as geocoding_processor:
                    for clinic in invalid_clinics:
                        try:
                            address = geocoding_processor.format_address(clinic)
                            if address:
                                geocoding_result = await geocoding_processor.geocode_address(address)
                                if geocoding_result:
                                    if await geocoding_processor.update_clinic_coordinates(clinic.id, geocoding_result):
                                        stats['fixed_coordinates'] += 1
                        except Exception as e:
                            logger.error(f"Error fixing coordinates for clinic {clinic.id}: {str(e)}")
                
                await session.commit()
            
            logger.info(f"Coordinate validation completed: {stats}")
            return stats
    
    return asyncio.run(_validate())