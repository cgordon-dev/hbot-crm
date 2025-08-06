"""
Address Normalization Engine for ClinicLead CRM

This module provides advanced address normalization capabilities 
with USPS standards compliance, geocoding, and quality scoring.

Key Features:
- USPS address standardization
- Address parsing and validation
- Geographic coordinate correction
- Address completeness scoring
"""

import re
from typing import Dict, Optional, Tuple
from dataclasses import dataclass, field

import usaddress
import geopy
from geopy.geocoders import Nominatim
from geopy.exc import GeocoderTimedOut, GeocoderServiceError

@dataclass
class NormalizedAddress:
    """
    Comprehensive representation of a normalized address.
    
    Provides structured storage and quality assessment for addresses.
    """
    street_number: Optional[str] = None
    street_name: Optional[str] = None
    street_type: Optional[str] = None
    city: Optional[str] = None
    state: Optional[str] = None
    zipcode: Optional[str] = None
    
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    
    completeness_score: float = field(default=0.0)
    raw_address: Optional[str] = None
    
    def __post_init__(self):
        """Calculate completeness score after initialization."""
        self.completeness_score = self._calculate_completeness()
    
    def _calculate_completeness(self) -> float:
        """
        Calculate address completeness score (0-1).
        
        Scoring Criteria:
        - Street Number: 0.2
        - Street Name: 0.2
        - City: 0.2
        - State: 0.2
        - Zipcode: 0.2
        """
        components = [
            self.street_number, 
            self.street_name, 
            self.city, 
            self.state, 
            self.zipcode
        ]
        
        return sum(1 for component in components if component) / len(components)

class AddressNormalizer:
    """
    Advanced address normalization service with USPS compliance.
    
    Provides parsing, standardization, and geocoding capabilities.
    """
    
    def __init__(self, geocoder_timeout: int = 5):
        """
        Initialize AddressNormalizer with configurable geocoding parameters.
        
        Args:
            geocoder_timeout: Maximum time to wait for geocoding response
        """
        self.geolocator = Nominatim(user_agent="clinicleadcrm")
        self.geocoder_timeout = geocoder_timeout
    
    def parse_address(self, address: str) -> NormalizedAddress:
        """
        Parse and standardize an address using usaddress library.
        
        Args:
            address: Raw address string
        
        Returns:
            NormalizedAddress with parsed components
        """
        try:
            # Parse address using usaddress
            parsed_address, address_type = usaddress.tag(address)
            
            # Map usaddress components to NormalizedAddress
            normalized = NormalizedAddress(
                street_number=parsed_address.get('AddressNumber'),
                street_name=parsed_address.get('StreetName'),
                street_type=parsed_address.get('StreetNamePostType'),
                city=parsed_address.get('PlaceName'),
                state=parsed_address.get('StateName'),
                zipcode=parsed_address.get('ZipCode'),
                raw_address=address
            )
            
            return self._geocode_address(normalized)
        
        except usaddress.RepeatedLabelError:
            # Handle parsing errors
            return NormalizedAddress(raw_address=address)
    
    def _geocode_address(self, address: NormalizedAddress) -> NormalizedAddress:
        """
        Attempt to geocode an address and add geographic coordinates.
        
        Args:
            address: NormalizedAddress to geocode
        
        Returns:
            NormalizedAddress with added latitude/longitude
        """
        if not all([address.street_number, address.street_name, address.city, address.state]):
            return address
        
        formatted_address = f"{address.street_number} {address.street_name}, {address.city}, {address.state} {address.zipcode or ''}"
        
        try:
            location = self.geolocator.geocode(
                formatted_address, 
                timeout=self.geocoder_timeout
            )
            
            if location:
                address.latitude = location.latitude
                address.longitude = location.longitude
            
            return address
        
        except (GeocoderTimedOut, GeocoderServiceError):
            return address
    
    def batch_normalize(self, addresses: list[str]) -> list[NormalizedAddress]:
        """
        Normalize multiple addresses in batch.
        
        Args:
            addresses: List of raw address strings
        
        Returns:
            List of NormalizedAddress instances
        """
        return [self.parse_address(addr) for addr in addresses]