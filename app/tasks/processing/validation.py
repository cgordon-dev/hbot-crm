"""
Data Validation Processing Tasks

Tasks for validating clinic data quality including address validation,
contact information verification, and overall data quality scoring.
"""

import asyncio
import re
from datetime import datetime
from typing import Dict, List, Optional, Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import BatchETLTask, ETLProcessingError

logger = get_logger(__name__)


class DataValidator:
    """Handles validation of clinic data quality."""
    
    # US state codes for validation
    US_STATES = {
        'AL', 'AK', 'AZ', 'AR', 'CA', 'CO', 'CT', 'DE', 'FL', 'GA',
        'HI', 'ID', 'IL', 'IN', 'IA', 'KS', 'KY', 'LA', 'ME', 'MD',
        'MA', 'MI', 'MN', 'MS', 'MO', 'MT', 'NE', 'NV', 'NH', 'NJ',
        'NM', 'NY', 'NC', 'ND', 'OH', 'OK', 'OR', 'PA', 'RI', 'SC',
        'SD', 'TN', 'TX', 'UT', 'VT', 'VA', 'WA', 'WV', 'WI', 'WY'
    }
    
    # Quality scoring weights
    QUALITY_WEIGHTS = {
        'name_quality': 0.20,
        'address_quality': 0.25,
        'contact_quality': 0.20,
        'npi_valid': 0.15,
        'taxonomy_quality': 0.10,
        'completeness': 0.10
    }
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
    
    def validate_npi(self, npi: str) -> Dict[str, Any]:
        """
        Validate NPI (National Provider Identifier) format and checksum.
        
        Args:
            npi: NPI string to validate
            
        Returns:
            Validation result with score and details
        """
        validation = {
            'is_valid': False,
            'score': 0.0,
            'issues': []
        }
        
        if not npi:
            validation['issues'].append('NPI is missing')
            return validation
        
        # Remove any non-digit characters
        npi_digits = re.sub(r'\D', '', str(npi))
        
        # Check length
        if len(npi_digits) != 10:
            validation['issues'].append(f'NPI must be 10 digits, got {len(npi_digits)}')
            return validation
        
        # Validate checksum using Luhn algorithm
        if self._validate_npi_checksum(npi_digits):
            validation['is_valid'] = True
            validation['score'] = 1.0
        else:
            validation['issues'].append('Invalid NPI checksum')
        
        return validation
    
    def _validate_npi_checksum(self, npi: str) -> bool:
        """Validate NPI checksum using Luhn algorithm."""
        # NPI uses a modified Luhn algorithm
        # Add prefix "80840" to the 9-digit identifier
        full_number = "80840" + npi[:9]
        
        # Calculate checksum
        total = 0
        for i, digit in enumerate(reversed(full_number)):
            n = int(digit)
            if i % 2 == 0:  # Even position (from right, 0-indexed)
                n *= 2
                if n > 9:
                    n = n // 10 + n % 10
            total += n
        
        # Check digit calculation
        check_digit = (10 - (total % 10)) % 10
        
        return str(check_digit) == npi[9]
    
    def validate_name(self, name: str) -> Dict[str, Any]:
        """
        Validate clinic/provider name quality.
        
        Args:
            name: Name to validate
            
        Returns:
            Validation result with score and issues
        """
        validation = {
            'score': 0.0,
            'issues': []
        }
        
        if not name or not name.strip():
            validation['issues'].append('Name is missing')
            return validation
        
        name = name.strip()
        score = 1.0
        
        # Check minimum length
        if len(name) < 3:
            validation['issues'].append('Name is too short')
            score -= 0.3
        
        # Check for obvious placeholder text
        placeholders = ['test', 'unknown', 'n/a', 'tbd', 'pending', 'temp']
        if name.lower() in placeholders:
            validation['issues'].append('Name appears to be placeholder text')
            score -= 0.5
        
        # Check for excessive punctuation or special characters
        special_char_ratio = len(re.findall(r'[^a-zA-Z0-9\s\-\.,&]', name)) / len(name)
        if special_char_ratio > 0.2:
            validation['issues'].append('Name contains excessive special characters')
            score -= 0.2
        
        # Check for reasonable character composition
        alpha_ratio = len(re.findall(r'[a-zA-Z]', name)) / len(name)
        if alpha_ratio < 0.5:
            validation['issues'].append('Name lacks sufficient alphabetic characters')
            score -= 0.2
        
        validation['score'] = max(0.0, score)
        return validation
    
    def validate_address(self, address: str, city: str, state: str, zip_code: str) -> Dict[str, Any]:
        """
        Validate address components.
        
        Args:
            address: Street address
            city: City name
            state: State code
            zip_code: ZIP code
            
        Returns:
            Validation result with score and issues
        """
        validation = {
            'score': 0.0,
            'issues': []
        }
        
        component_scores = []
        
        # Validate street address
        if not address or not address.strip():
            validation['issues'].append('Street address is missing')
            component_scores.append(0.0)
        else:
            addr_score = 1.0
            address = address.strip()
            
            # Check minimum length
            if len(address) < 5:
                validation['issues'].append('Street address is too short')
                addr_score -= 0.3
            
            # Check for reasonable structure (number + street)
            if not re.search(r'\d', address):
                validation['issues'].append('Street address missing street number')
                addr_score -= 0.2
            
            component_scores.append(max(0.0, addr_score))
        
        # Validate city
        if not city or not city.strip():
            validation['issues'].append('City is missing')
            component_scores.append(0.0)
        else:
            city_score = 1.0
            city = city.strip()
            
            if len(city) < 2:
                validation['issues'].append('City name is too short')
                city_score -= 0.5
            
            # Check for reasonable alphabetic content
            alpha_ratio = len(re.findall(r'[a-zA-Z]', city)) / len(city)
            if alpha_ratio < 0.7:
                validation['issues'].append('City name has insufficient alphabetic characters')
                city_score -= 0.3
            
            component_scores.append(max(0.0, city_score))
        
        # Validate state
        if not state or not state.strip():
            validation['issues'].append('State is missing')
            component_scores.append(0.0)
        else:
            state = state.strip().upper()
            if state in self.US_STATES:
                component_scores.append(1.0)
            else:
                validation['issues'].append(f'Invalid state code: {state}')
                component_scores.append(0.0)
        
        # Validate ZIP code
        if not zip_code or not zip_code.strip():
            validation['issues'].append('ZIP code is missing')
            component_scores.append(0.0)
        else:
            zip_score = self._validate_zip_code(zip_code.strip())
            if zip_score < 1.0:
                validation['issues'].append('Invalid ZIP code format')
            component_scores.append(zip_score)
        
        # Overall address score is average of components
        validation['score'] = sum(component_scores) / len(component_scores) if component_scores else 0.0
        
        return validation
    
    def _validate_zip_code(self, zip_code: str) -> float:
        """Validate ZIP code format."""
        # Remove any non-alphanumeric characters
        clean_zip = re.sub(r'[^0-9]', '', zip_code)
        
        # US ZIP codes: 5 digits or 5+4 format
        if len(clean_zip) == 5 and clean_zip.isdigit():
            return 1.0
        elif len(clean_zip) == 9 and clean_zip.isdigit():
            return 1.0
        else:
            return 0.0
    
    def validate_phone(self, phone: str) -> Dict[str, Any]:
        """
        Validate phone number format.
        
        Args:
            phone: Phone number to validate
            
        Returns:
            Validation result with score and issues
        """
        validation = {
            'score': 0.0,
            'issues': []
        }
        
        if not phone or not phone.strip():
            validation['issues'].append('Phone number is missing')
            return validation
        
        # Extract digits
        digits = re.sub(r'\D', '', phone)
        
        # US phone number validation
        if len(digits) == 10:
            validation['score'] = 1.0
        elif len(digits) == 11 and digits.startswith('1'):
            validation['score'] = 1.0
        else:
            validation['issues'].append(f'Invalid phone number format: {phone}')
            validation['score'] = 0.0
        
        return validation
    
    def validate_email(self, email: str) -> Dict[str, Any]:
        """
        Validate email address format.
        
        Args:
            email: Email address to validate
            
        Returns:
            Validation result with score and issues
        """
        validation = {
            'score': 0.0,
            'issues': []
        }
        
        if not email or not email.strip():
            # Email is optional, so no penalty for missing
            validation['score'] = 1.0
            return validation
        
        email = email.strip()
        
        # Basic email validation
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        if re.match(email_pattern, email):
            validation['score'] = 1.0
        else:
            validation['issues'].append(f'Invalid email format: {email}')
            validation['score'] = 0.0
        
        return validation
    
    def validate_taxonomy(self, taxonomy: str) -> Dict[str, Any]:
        """
        Validate healthcare taxonomy code.
        
        Args:
            taxonomy: Taxonomy code to validate
            
        Returns:
            Validation result with score and issues
        """
        validation = {
            'score': 0.0,
            'issues': []
        }
        
        if not taxonomy or not taxonomy.strip():
            validation['issues'].append('Taxonomy code is missing')
            return validation
        
        taxonomy = taxonomy.strip()
        
        # Basic taxonomy format validation (10 characters, alphanumeric + X)
        if len(taxonomy) == 10 and re.match(r'^[0-9A-Z]{10}$', taxonomy):
            validation['score'] = 1.0
        else:
            validation['issues'].append(f'Invalid taxonomy format: {taxonomy}')
            validation['score'] = 0.3  # Partial credit for having something
        
        return validation
    
    def calculate_completeness_score(self, clinic: Clinic) -> float:
        """
        Calculate data completeness score based on filled fields.
        
        Args:
            clinic: Clinic record to evaluate
            
        Returns:
            Completeness score (0.0 to 1.0)
        """
        required_fields = ['name', 'npi', 'address_line1', 'city', 'state', 'zip_code']
        optional_fields = ['phone', 'fax', 'email', 'website', 'primary_taxonomy', 'description']
        
        required_score = sum(1 for field in required_fields if getattr(clinic, field))
        required_score = required_score / len(required_fields)
        
        optional_score = sum(1 for field in optional_fields if getattr(clinic, field))
        optional_score = optional_score / len(optional_fields)
        
        # Weight required fields more heavily
        return required_score * 0.7 + optional_score * 0.3
    
    def calculate_quality_score(self, clinic: Clinic) -> Dict[str, Any]:
        """
        Calculate overall data quality score for a clinic.
        
        Args:
            clinic: Clinic record to evaluate
            
        Returns:
            Quality assessment with scores and issues
        """
        assessment = {
            'overall_score': 0.0,
            'component_scores': {},
            'issues': [],
            'grade': 'F'
        }
        
        # Validate individual components
        npi_validation = self.validate_npi(clinic.npi)
        name_validation = self.validate_name(clinic.name)
        address_validation = self.validate_address(
            clinic.address_line1, clinic.city, clinic.state, clinic.zip_code
        )
        phone_validation = self.validate_phone(clinic.phone)
        email_validation = self.validate_email(clinic.email)
        taxonomy_validation = self.validate_taxonomy(clinic.primary_taxonomy)
        
        # Calculate component scores
        assessment['component_scores'] = {
            'npi_valid': npi_validation['score'],
            'name_quality': name_validation['score'],
            'address_quality': address_validation['score'],
            'contact_quality': (phone_validation['score'] + email_validation['score']) / 2,
            'taxonomy_quality': taxonomy_validation['score'],
            'completeness': self.calculate_completeness_score(clinic)
        }
        
        # Collect all issues
        for validation in [npi_validation, name_validation, address_validation, 
                          phone_validation, email_validation, taxonomy_validation]:
            assessment['issues'].extend(validation.get('issues', []))
        
        # Calculate weighted overall score
        overall_score = sum(
            assessment['component_scores'][component] * weight
            for component, weight in self.QUALITY_WEIGHTS.items()
        )
        
        assessment['overall_score'] = overall_score
        
        # Assign letter grade
        if overall_score >= 0.9:
            assessment['grade'] = 'A'
        elif overall_score >= 0.8:
            assessment['grade'] = 'B'
        elif overall_score >= 0.7:
            assessment['grade'] = 'C'
        elif overall_score >= 0.6:
            assessment['grade'] = 'D'
        else:
            assessment['grade'] = 'F'
        
        return assessment


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.validate_clinic_data",
    max_retries=2,
    default_retry_delay=600,  # 10 minutes
)
def validate_clinic_data(
    self,
    clinic_ids: Optional[List[int]] = None,
    batch_size: int = 500,
    update_scores: bool = True
) -> Dict[str, Any]:
    """
    Validate clinic data quality and optionally update quality scores.
    
    Args:
        clinic_ids: Specific clinic IDs to validate (None for all)
        batch_size: Number of clinics to process per batch
        update_scores: Whether to update quality scores in database
        
    Returns:
        Validation results and statistics
    """
    async def _validate():
        async with async_session_maker() as session:
            validator = DataValidator(session)
            
            logger.info("Starting clinic data validation")
            
            # Build query
            query = select(Clinic).where(Clinic.is_active == True)
            if clinic_ids:
                query = query.where(Clinic.id.in_(clinic_ids))
            
            result = await session.execute(query)
            clinics = result.scalars().all()
            
            logger.info(f"Validating {len(clinics)} clinics")
            
            stats = {
                'total_clinics': len(clinics),
                'processed_clinics': 0,
                'grade_distribution': {'A': 0, 'B': 0, 'C': 0, 'D': 0, 'F': 0},
                'average_score': 0.0,
                'common_issues': {},
                'validation_results': []
            }
            
            total_score = 0.0
            
            # Process clinics in batches
            for i in range(0, len(clinics), batch_size):
                batch = clinics[i:i + batch_size]
                
                for clinic in batch:
                    try:
                        # Validate clinic
                        quality_assessment = validator.calculate_quality_score(clinic)
                        
                        # Update statistics
                        grade = quality_assessment['grade']
                        stats['grade_distribution'][grade] += 1
                        total_score += quality_assessment['overall_score']
                        
                        # Track common issues
                        for issue in quality_assessment['issues']:
                            stats['common_issues'][issue] = stats['common_issues'].get(issue, 0) + 1
                        
                        # Store validation result
                        validation_result = {
                            'clinic_id': clinic.id,
                            'npi': clinic.npi,
                            'name': clinic.name,
                            'overall_score': quality_assessment['overall_score'],
                            'grade': grade,
                            'component_scores': quality_assessment['component_scores'],
                            'issues_count': len(quality_assessment['issues']),
                        }
                        
                        stats['validation_results'].append(validation_result)
                        
                        # Update clinic quality score if requested
                        if update_scores:
                            await session.execute(
                                update(Clinic)
                                .where(Clinic.id == clinic.id)
                                .values(
                                    quality_score=quality_assessment['overall_score'],
                                    quality_grade=grade,
                                    quality_issues=quality_assessment['issues'],
                                    last_quality_check=datetime.utcnow(),
                                    metadata={
                                        **(clinic.metadata or {}),
                                        'quality_assessment': {
                                            'component_scores': quality_assessment['component_scores'],
                                            'assessment_date': datetime.utcnow().isoformat()
                                        }
                                    }
                                )
                            )
                        
                        stats['processed_clinics'] += 1
                        
                    except Exception as e:
                        logger.error(f"Error validating clinic {clinic.id}: {str(e)}")
                        self.record_error(f"Validation failed for clinic {clinic.id}: {str(e)}")
                
                # Update progress
                self.update_progress(
                    min(i + batch_size, len(clinics)),
                    len(clinics),
                    f"Validated {stats['processed_clinics']} clinics"
                )
                
                # Commit batch
                if update_scores:
                    await session.commit()
            
            # Calculate final statistics
            if stats['processed_clinics'] > 0:
                stats['average_score'] = total_score / stats['processed_clinics']
            
            # Sort common issues by frequency
            stats['common_issues'] = dict(
                sorted(stats['common_issues'].items(), key=lambda x: x[1], reverse=True)
            )
            
            logger.info(f"Clinic validation completed: {stats}")
            return stats
    
    return asyncio.run(_validate())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.validate_addresses",
    max_retries=2,
    default_retry_delay=900,  # 15 minutes
)
def validate_addresses(
    self,
    clinic_ids: Optional[List[int]] = None,
    batch_size: int = 1000
) -> Dict[str, Any]:
    """
    Focused address validation for clinic records.
    
    Args:
        clinic_ids: Specific clinic IDs to validate
        batch_size: Number of addresses to process per batch
        
    Returns:
        Address validation results
    """
    async def _validate_addresses():
        async with async_session_maker() as session:
            validator = DataValidator(session)
            
            logger.info("Starting address validation")
            
            # Build query for clinics with addresses
            query = select(Clinic).where(
                Clinic.is_active == True,
                Clinic.address_line1.is_not(None)
            )
            if clinic_ids:
                query = query.where(Clinic.id.in_(clinic_ids))
            
            result = await session.execute(query)
            clinics = result.scalars().all()
            
            logger.info(f"Validating addresses for {len(clinics)} clinics")
            
            stats = {
                'total_addresses': len(clinics),
                'valid_addresses': 0,
                'invalid_addresses': 0,
                'average_address_score': 0.0,
                'address_issues': {},
                'validation_results': []
            }
            
            total_score = 0.0
            
            for i, clinic in enumerate(clinics):
                try:
                    # Validate address
                    address_validation = validator.validate_address(
                        clinic.address_line1,
                        clinic.city,
                        clinic.state,
                        clinic.zip_code
                    )
                    
                    # Update statistics
                    if address_validation['score'] >= 0.8:
                        stats['valid_addresses'] += 1
                    else:
                        stats['invalid_addresses'] += 1
                    
                    total_score += address_validation['score']
                    
                    # Track address issues
                    for issue in address_validation['issues']:
                        stats['address_issues'][issue] = stats['address_issues'].get(issue, 0) + 1
                    
                    # Store result
                    stats['validation_results'].append({
                        'clinic_id': clinic.id,
                        'npi': clinic.npi,
                        'address_score': address_validation['score'],
                        'issues': address_validation['issues']
                    })
                    
                    # Update progress
                    if (i + 1) % 100 == 0:
                        self.update_progress(
                            i + 1,
                            len(clinics),
                            f"Validated {i + 1} addresses"
                        )
                
                except Exception as e:
                    logger.error(f"Error validating address for clinic {clinic.id}: {str(e)}")
                    stats['invalid_addresses'] += 1
            
            # Calculate final statistics
            if len(clinics) > 0:
                stats['average_address_score'] = total_score / len(clinics)
            
            logger.info(f"Address validation completed: {stats}")
            return stats
    
    return asyncio.run(_validate_addresses())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.quality_score_clinics",
    max_retries=1,
    default_retry_delay=1800,  # 30 minutes
)
def quality_score_clinics(
    self,
    min_score_threshold: float = 0.0,
    batch_size: int = 1000
) -> Dict[str, Any]:
    """
    Calculate and update quality scores for all clinics above threshold.
    
    Args:
        min_score_threshold: Minimum score threshold for updates
        batch_size: Number of clinics to process per batch
        
    Returns:
        Quality scoring results
    """
    async def _quality_score():
        logger.info("Starting comprehensive quality scoring")
        
        # Run validation with score updates
        validation_result = validate_clinic_data.apply_async(
            kwargs={
                'batch_size': batch_size,
                'update_scores': True
            },
            priority=6
        ).get()
        
        # Filter results by threshold
        high_quality_clinics = [
            result for result in validation_result['validation_results']
            if result['overall_score'] >= min_score_threshold
        ]
        
        final_results = {
            'total_clinics_scored': validation_result['processed_clinics'],
            'high_quality_clinics': len(high_quality_clinics),
            'average_quality_score': validation_result['average_score'],
            'quality_distribution': validation_result['grade_distribution'],
            'common_quality_issues': list(validation_result['common_issues'].keys())[:10],
            'timestamp': datetime.utcnow()
        }
        
        logger.info(f"Quality scoring completed: {final_results}")
        return final_results
    
    return asyncio.run(_quality_score())