"""
Manual Upload Processing Tasks

Tasks for processing manually uploaded data files including CSV, Excel,
and JSON formats with validation, normalization, and error handling.
"""

import asyncio
import json
import csv
import io
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Any, Union

import pandas as pd
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import FileETLTask, ETLValidationError, ETLProcessingError

logger = get_logger(__name__)


class ManualUploadProcessor:
    """Handles processing of manually uploaded data files."""
    
    # Required columns for clinic data uploads
    REQUIRED_COLUMNS = ['name', 'npi']
    
    # Optional columns with mapping to clinic model
    COLUMN_MAPPING = {
        'name': 'name',
        'npi': 'npi',
        'address': 'address_line1',
        'address_line1': 'address_line1',
        'address_line2': 'address_line2',
        'street_address': 'address_line1',
        'city': 'city',
        'state': 'state',
        'zip': 'zip_code',
        'zip_code': 'zip_code',
        'postal_code': 'zip_code',
        'phone': 'phone',
        'phone_number': 'phone',
        'telephone': 'phone',
        'fax': 'fax',
        'fax_number': 'fax',
        'email': 'email',
        'website': 'website',
        'url': 'website',
        'specialty': 'primary_taxonomy',
        'specialties': 'specialties',
        'taxonomy': 'primary_taxonomy',
        'taxonomy_code': 'primary_taxonomy',
        'description': 'description',
        'notes': 'notes',
        'entity_type': 'entity_type',
        'provider_type': 'entity_type',
    }
    
    # Data type conversions
    TYPE_CONVERSIONS = {
        'npi': str,
        'zip_code': str,
        'phone': str,
        'fax': str,
        'entity_type': str,
    }
    
    def __init__(self, session: AsyncSession):
        self.session = session
        self.settings = get_settings()
    
    def validate_file_format(self, file_path: str) -> Dict[str, Any]:
        """
        Validate uploaded file format and basic structure.
        
        Args:
            file_path: Path to uploaded file
            
        Returns:
            Validation results
        """
        file_path_obj = Path(file_path)
        
        if not file_path_obj.exists():
            raise ETLValidationError(f"File not found: {file_path}")
        
        file_ext = file_path_obj.suffix.lower()
        
        validation_result = {
            'file_path': file_path,
            'file_size': file_path_obj.stat().st_size,
            'file_extension': file_ext,
            'format_supported': file_ext in ['.csv', '.xlsx', '.xls', '.json'],
            'estimated_records': 0,
            'columns_found': [],
            'required_columns_present': False,
            'validation_errors': []
        }
        
        try:
            if file_ext == '.csv':
                validation_result.update(self._validate_csv(file_path))
            elif file_ext in ['.xlsx', '.xls']:
                validation_result.update(self._validate_excel(file_path))
            elif file_ext == '.json':
                validation_result.update(self._validate_json(file_path))
            else:
                validation_result['validation_errors'].append(
                    f"Unsupported file format: {file_ext}"
                )
                
        except Exception as e:
            validation_result['validation_errors'].append(f"Validation error: {str(e)}")
        
        return validation_result
    
    def _validate_csv(self, file_path: str) -> Dict[str, Any]:
        """Validate CSV file format."""
        validation_data = {}
        
        try:
            # Read first few rows to check structure
            with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
                # Try to detect dialect
                sample = f.read(1024)
                f.seek(0)
                
                dialect = csv.Sniffer().sniff(sample)
                reader = csv.reader(f, dialect)
                
                # Get header
                header = next(reader)
                validation_data['columns_found'] = header
                
                # Count rows (estimate)
                row_count = sum(1 for _ in reader)
                validation_data['estimated_records'] = row_count
                
                # Check required columns
                header_lower = [col.lower().strip() for col in header]
                required_present = all(
                    any(req.lower() in h for h in header_lower) 
                    for req in self.REQUIRED_COLUMNS
                )
                validation_data['required_columns_present'] = required_present
                
                if not required_present:
                    missing_cols = []
                    for req in self.REQUIRED_COLUMNS:
                        if not any(req.lower() in h for h in header_lower):
                            missing_cols.append(req)
                    validation_data['validation_errors'] = [
                        f"Missing required columns: {missing_cols}"
                    ]
                
        except Exception as e:
            validation_data['validation_errors'] = [f"CSV validation error: {str(e)}"]
        
        return validation_data
    
    def _validate_excel(self, file_path: str) -> Dict[str, Any]:
        """Validate Excel file format."""
        validation_data = {}
        
        try:
            # Read Excel file
            df = pd.read_excel(file_path, nrows=0)  # Just get headers
            
            validation_data['columns_found'] = df.columns.tolist()
            
            # Get full dataframe to count rows
            df_full = pd.read_excel(file_path)
            validation_data['estimated_records'] = len(df_full)
            
            # Check required columns
            header_lower = [col.lower().strip() for col in df.columns]
            required_present = all(
                any(req.lower() in h for h in header_lower) 
                for req in self.REQUIRED_COLUMNS
            )
            validation_data['required_columns_present'] = required_present
            
            if not required_present:
                missing_cols = []
                for req in self.REQUIRED_COLUMNS:
                    if not any(req.lower() in h for h in header_lower):
                        missing_cols.append(req)
                validation_data['validation_errors'] = [
                    f"Missing required columns: {missing_cols}"
                ]
                
        except Exception as e:
            validation_data['validation_errors'] = [f"Excel validation error: {str(e)}"]
        
        return validation_data
    
    def _validate_json(self, file_path: str) -> Dict[str, Any]:
        """Validate JSON file format."""
        validation_data = {}
        
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            if isinstance(data, list):
                if len(data) > 0 and isinstance(data[0], dict):
                    validation_data['columns_found'] = list(data[0].keys())
                    validation_data['estimated_records'] = len(data)
                    
                    # Check required columns
                    header_lower = [col.lower().strip() for col in data[0].keys()]
                    required_present = all(
                        any(req.lower() in h for h in header_lower) 
                        for req in self.REQUIRED_COLUMNS
                    )
                    validation_data['required_columns_present'] = required_present
                    
                    if not required_present:
                        missing_cols = []
                        for req in self.REQUIRED_COLUMNS:
                            if not any(req.lower() in h for h in header_lower):
                                missing_cols.append(req)
                        validation_data['validation_errors'] = [
                            f"Missing required columns: {missing_cols}"
                        ]
                else:
                    validation_data['validation_errors'] = [
                        "JSON must contain array of objects"
                    ]
            else:
                validation_data['validation_errors'] = [
                    "JSON must be an array of objects"
                ]
                
        except json.JSONDecodeError as e:
            validation_data['validation_errors'] = [f"Invalid JSON format: {str(e)}"]
        except Exception as e:
            validation_data['validation_errors'] = [f"JSON validation error: {str(e)}"]
        
        return validation_data
    
    def load_data_from_file(self, file_path: str) -> List[Dict[str, Any]]:
        """
        Load data from file into list of dictionaries.
        
        Args:
            file_path: Path to data file
            
        Returns:
            List of record dictionaries
        """
        file_ext = Path(file_path).suffix.lower()
        
        if file_ext == '.csv':
            return self._load_csv_data(file_path)
        elif file_ext in ['.xlsx', '.xls']:
            return self._load_excel_data(file_path)
        elif file_ext == '.json':
            return self._load_json_data(file_path)
        else:
            raise ETLValidationError(f"Unsupported file format: {file_ext}")
    
    def _load_csv_data(self, file_path: str) -> List[Dict[str, Any]]:
        """Load data from CSV file."""
        data = []
        
        with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
            # Detect dialect
            sample = f.read(1024)
            f.seek(0)
            dialect = csv.Sniffer().sniff(sample)
            
            reader = csv.DictReader(f, dialect=dialect)
            for row in reader:
                # Clean up row data
                clean_row = {k.strip(): v.strip() if v else None for k, v in row.items()}
                data.append(clean_row)
        
        return data
    
    def _load_excel_data(self, file_path: str) -> List[Dict[str, Any]]:
        """Load data from Excel file."""
        df = pd.read_excel(file_path)
        
        # Convert to list of dictionaries
        data = df.to_dict('records')
        
        # Clean up data
        for row in data:
            for key, value in row.items():
                if pd.isna(value):
                    row[key] = None
                elif isinstance(value, str):
                    row[key] = value.strip()
        
        return data
    
    def _load_json_data(self, file_path: str) -> List[Dict[str, Any]]:
        """Load data from JSON file."""
        with open(file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        
        if not isinstance(data, list):
            raise ETLValidationError("JSON must contain an array of objects")
        
        return data
    
    def normalize_record(self, raw_record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Normalize raw record to clinic model format.
        
        Args:
            raw_record: Raw data record from file
            
        Returns:
            Normalized clinic data or None if invalid
        """
        try:
            normalized = {}
            
            # Map columns using case-insensitive matching
            for raw_key, raw_value in raw_record.items():
                if raw_value is None or (isinstance(raw_value, str) and not raw_value.strip()):
                    continue
                
                # Find matching column
                raw_key_lower = raw_key.lower().strip()
                mapped_key = None
                
                for map_key, model_field in self.COLUMN_MAPPING.items():
                    if map_key.lower() == raw_key_lower:
                        mapped_key = model_field
                        break
                
                if mapped_key:
                    # Apply type conversion if needed
                    if mapped_key in self.TYPE_CONVERSIONS:
                        try:
                            normalized[mapped_key] = self.TYPE_CONVERSIONS[mapped_key](raw_value)
                        except (ValueError, TypeError):
                            logger.warning(f"Type conversion failed for {mapped_key}: {raw_value}")
                            normalized[mapped_key] = str(raw_value) if raw_value else None
                    else:
                        normalized[mapped_key] = raw_value
            
            # Validate required fields
            if not normalized.get('npi') or not normalized.get('name'):
                return None
            
            # Clean and validate NPI
            npi = str(normalized['npi']).strip()
            if len(npi) != 10 or not npi.isdigit():
                logger.warning(f"Invalid NPI format: {npi}")
                return None
            
            normalized['npi'] = npi
            
            # Ensure name is not empty
            name = str(normalized['name']).strip()
            if not name:
                return None
            
            normalized['name'] = name[:255]  # Truncate to fit DB field
            
            # Set defaults
            normalized['data_source'] = 'manual_upload'
            normalized['last_verified'] = datetime.utcnow()
            normalized['is_active'] = True
            
            # Parse specialties if provided as string
            if normalized.get('specialties') and isinstance(normalized['specialties'], str):
                specialties_str = normalized['specialties']
                if ',' in specialties_str:
                    normalized['specialties'] = [s.strip() for s in specialties_str.split(',')]
                else:
                    normalized['specialties'] = [specialties_str.strip()]
            
            # Normalize phone numbers
            if normalized.get('phone'):
                normalized['phone'] = self._normalize_phone(normalized['phone'])
            if normalized.get('fax'):
                normalized['fax'] = self._normalize_phone(normalized['fax'])
            
            # Normalize state code
            if normalized.get('state'):
                state = str(normalized['state']).strip().upper()
                if len(state) == 2:
                    normalized['state'] = state
                else:
                    # Try to convert state name to code (simplified)
                    state_codes = {
                        'CALIFORNIA': 'CA', 'FLORIDA': 'FL', 'TEXAS': 'TX',
                        'NEW YORK': 'NY', 'ILLINOIS': 'IL', # Add more as needed
                    }
                    normalized['state'] = state_codes.get(state, state[:2])
            
            return normalized
            
        except Exception as e:
            logger.warning(f"Error normalizing record: {str(e)}")
            return None
    
    def _normalize_phone(self, phone: str) -> Optional[str]:
        """Normalize phone number format."""
        if not phone:
            return None
        
        # Remove all non-digit characters
        digits = ''.join(c for c in str(phone) if c.isdigit())
        
        # US phone number should be 10 digits
        if len(digits) == 10:
            return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"
        elif len(digits) == 11 and digits[0] == '1':
            return f"({digits[1:4]}) {digits[4:7]}-{digits[7:]}"
        
        return str(phone)[:20]  # Return original if can't normalize, truncated
    
    async def process_records_batch(
        self, 
        records: List[Dict[str, Any]], 
        batch_size: int = 100
    ) -> Dict[str, int]:
        """
        Process batch of normalized records.
        
        Args:
            records: List of normalized clinic records
            batch_size: Number of records to process at once
            
        Returns:
            Processing statistics
        """
        from sqlalchemy.dialects.postgresql import insert
        
        stats = {
            'total_records': len(records),
            'processed': 0,
            'created': 0,
            'updated': 0,
            'errors': 0
        }
        
        # Process in batches
        for i in range(0, len(records), batch_size):
            batch = records[i:i + batch_size]
            
            try:
                # Bulk upsert using PostgreSQL ON CONFLICT
                stmt = insert(Clinic).values(batch)
                stmt = stmt.on_conflict_do_update(
                    index_elements=['npi'],
                    set_={
                        'name': stmt.excluded.name,
                        'address_line1': stmt.excluded.address_line1,
                        'address_line2': stmt.excluded.address_line2,
                        'city': stmt.excluded.city,
                        'state': stmt.excluded.state,
                        'zip_code': stmt.excluded.zip_code,
                        'phone': stmt.excluded.phone,
                        'fax': stmt.excluded.fax,
                        'email': stmt.excluded.email,
                        'website': stmt.excluded.website,
                        'primary_taxonomy': stmt.excluded.primary_taxonomy,
                        'specialties': stmt.excluded.specialties,
                        'description': stmt.excluded.description,
                        'last_verified': stmt.excluded.last_verified,
                        'updated_at': datetime.utcnow(),
                    }
                )
                
                result = await self.session.execute(stmt)
                
                # All records in batch are considered processed
                stats['processed'] += len(batch)
                stats['created'] += len(batch)  # Simplified - would need to track actual inserts vs updates
                
            except Exception as e:
                logger.error(f"Batch processing error: {str(e)}")
                stats['errors'] += len(batch)
        
        return stats


@celery_app.task(
    bind=True,
    base=FileETLTask,
    name="app.tasks.ingestion.validate_manual_upload",
    max_retries=1,
)
def validate_manual_upload(self, file_path: str) -> Dict[str, Any]:
    """
    Validate manually uploaded file.
    
    Args:
        file_path: Path to uploaded file
        
    Returns:
        Validation results
    """
    async def _validate():
        async with async_session_maker() as session:
            processor = ManualUploadProcessor(session)
            
            logger.info(f"Validating manual upload: {file_path}")
            
            # Basic file validation
            file_validation = self.validate_file(file_path)
            
            # Format-specific validation
            format_validation = processor.validate_file_format(file_path)
            
            # Combine validation results
            validation_result = {
                **file_validation,
                **format_validation,
                'validation_passed': (
                    format_validation.get('format_supported', False) and
                    format_validation.get('required_columns_present', False) and
                    len(format_validation.get('validation_errors', [])) == 0
                )
            }
            
            logger.info(f"Manual upload validation completed: {validation_result}")
            return validation_result
    
    return asyncio.run(_validate())


@celery_app.task(
    bind=True,
    base=FileETLTask,
    name="app.tasks.ingestion.process_manual_csv_upload",
    max_retries=2,
    default_retry_delay=300,  # 5 minutes
)
def process_manual_csv_upload(
    self, 
    file_path: str, 
    batch_size: int = 500,
    validate_first: bool = True
) -> Dict[str, Any]:
    """
    Process manually uploaded CSV file.
    
    Args:
        file_path: Path to CSV file
        batch_size: Number of records to process per batch
        validate_first: Whether to validate before processing
        
    Returns:
        Processing results
    """
    async def _process():
        async with async_session_maker() as session:
            processor = ManualUploadProcessor(session)
            
            logger.info(f"Processing manual CSV upload: {file_path}")
            
            # Validate file if requested
            if validate_first:
                validation_result = processor.validate_file_format(file_path)
                if not validation_result.get('format_supported') or \
                   not validation_result.get('required_columns_present'):
                    raise ETLValidationError(
                        f"File validation failed: {validation_result.get('validation_errors')}"
                    )
            
            # Load data from file
            raw_data = processor.load_data_from_file(file_path)
            
            logger.info(f"Loaded {len(raw_data)} records from CSV")
            
            # Normalize records
            normalized_records = []
            normalization_errors = []
            
            for i, raw_record in enumerate(raw_data):
                normalized = processor.normalize_record(raw_record)
                if normalized:
                    normalized_records.append(normalized)
                else:
                    error_msg = f"Row {i + 1}: Failed to normalize record"
                    normalization_errors.append(error_msg)
                    self.record_error(error_msg)
                
                # Update progress during normalization
                if (i + 1) % 100 == 0:
                    self.update_progress(
                        i + 1,
                        len(raw_data),
                        f"Normalized {i + 1} records"
                    )
            
            logger.info(f"Normalized {len(normalized_records)} records")
            
            # Process normalized records
            processing_stats = await processor.process_records_batch(
                normalized_records, batch_size
            )
            
            # Combine statistics
            final_stats = {
                'file_path': file_path,
                'raw_records': len(raw_data),
                'normalized_records': len(normalized_records),
                'normalization_errors': len(normalization_errors),
                'processing_stats': processing_stats,
                'sample_errors': normalization_errors[:10]  # First 10 errors
            }
            
            await session.commit()
            
            logger.info(f"Manual CSV upload processing completed: {final_stats}")
            return final_stats
    
    return asyncio.run(_process())


@celery_app.task(
    bind=True,
    base=FileETLTask,
    name="app.tasks.ingestion.process_excel_upload",
    max_retries=2,
    default_retry_delay=300,  # 5 minutes
)
def process_excel_upload(
    self, 
    file_path: str, 
    sheet_name: Optional[str] = None,
    batch_size: int = 500,
    validate_first: bool = True
) -> Dict[str, Any]:
    """
    Process manually uploaded Excel file.
    
    Args:
        file_path: Path to Excel file
        sheet_name: Specific sheet to process (None for first sheet)
        batch_size: Number of records to process per batch
        validate_first: Whether to validate before processing
        
    Returns:
        Processing results
    """
    async def _process():
        async with async_session_maker() as session:
            processor = ManualUploadProcessor(session)
            
            logger.info(f"Processing manual Excel upload: {file_path}")
            
            # Validate file if requested
            if validate_first:
                validation_result = processor.validate_file_format(file_path)
                if not validation_result.get('format_supported') or \
                   not validation_result.get('required_columns_present'):
                    raise ETLValidationError(
                        f"File validation failed: {validation_result.get('validation_errors')}"
                    )
            
            # Load data from Excel file
            try:
                if sheet_name:
                    df = pd.read_excel(file_path, sheet_name=sheet_name)
                else:
                    df = pd.read_excel(file_path)
                
                # Convert to list of dictionaries
                raw_data = df.to_dict('records')
                
                # Clean up NaN values
                for row in raw_data:
                    for key, value in row.items():
                        if pd.isna(value):
                            row[key] = None
                        elif isinstance(value, str):
                            row[key] = value.strip()
                
            except Exception as e:
                raise ETLProcessingError(f"Failed to read Excel file: {str(e)}")
            
            logger.info(f"Loaded {len(raw_data)} records from Excel")
            
            # Process similar to CSV
            normalized_records = []
            normalization_errors = []
            
            for i, raw_record in enumerate(raw_data):
                normalized = processor.normalize_record(raw_record)
                if normalized:
                    normalized_records.append(normalized)
                else:
                    error_msg = f"Row {i + 1}: Failed to normalize record"
                    normalization_errors.append(error_msg)
                    self.record_error(error_msg)
                
                # Update progress
                if (i + 1) % 100 == 0:
                    self.update_progress(
                        i + 1,
                        len(raw_data),
                        f"Normalized {i + 1} records"
                    )
            
            logger.info(f"Normalized {len(normalized_records)} records")
            
            # Process normalized records
            processing_stats = await processor.process_records_batch(
                normalized_records, batch_size
            )
            
            # Combine statistics
            final_stats = {
                'file_path': file_path,
                'sheet_name': sheet_name,
                'raw_records': len(raw_data),
                'normalized_records': len(normalized_records),
                'normalization_errors': len(normalization_errors),
                'processing_stats': processing_stats,
                'sample_errors': normalization_errors[:10]
            }
            
            await session.commit()
            
            logger.info(f"Manual Excel upload processing completed: {final_stats}")
            return final_stats
    
    return asyncio.run(_process())