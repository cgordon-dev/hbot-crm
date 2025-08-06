"""
SuiteCRM Configuration Management

Manages SuiteCRM connection settings, authentication credentials,
field mappings, and synchronization rules with validation and testing.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Union
from urllib.parse import urljoin

import structlog
from pydantic import BaseModel, Field, field_validator

from app.core.config import get_settings

logger = structlog.get_logger(__name__)


class SuiteCRMAuthConfig(BaseModel):
    """SuiteCRM authentication configuration."""
    
    base_url: str = Field(..., description="SuiteCRM base URL")
    client_id: str = Field(..., description="OAuth 2.0 client ID")
    client_secret: str = Field(..., description="OAuth 2.0 client secret")
    username: Optional[str] = Field(None, description="Username for password grant")
    password: Optional[str] = Field(None, description="Password for password grant")
    
    @field_validator("base_url")
    @classmethod
    def validate_base_url(cls, v: str) -> str:
        """Validate and normalize base URL."""
        if not v.startswith(("http://", "https://")):
            raise ValueError("Base URL must include protocol (http:// or https://)")
        return v.rstrip("/")


class SuiteCRMSyncConfig(BaseModel):
    """SuiteCRM synchronization configuration."""
    
    enabled: bool = Field(default=False, description="Enable synchronization")
    interval_minutes: int = Field(default=30, description="Sync interval in minutes")
    batch_size: int = Field(default=100, description="Records per batch")
    max_retries: int = Field(default=3, description="Maximum retry attempts")
    retry_delay_seconds: int = Field(default=300, description="Delay between retries")
    
    # Conflict resolution strategy
    conflict_resolution: str = Field(
        default="last_writer_wins",
        description="Conflict resolution strategy"
    )
    
    # Sync direction
    bidirectional: bool = Field(default=True, description="Enable bidirectional sync")
    push_to_suitecrm: bool = Field(default=True, description="Push changes to SuiteCRM")
    pull_from_suitecrm: bool = Field(default=True, description="Pull changes from SuiteCRM")
    
    @field_validator("conflict_resolution")
    @classmethod
    def validate_conflict_resolution(cls, v: str) -> str:
        """Validate conflict resolution strategy."""
        valid_strategies = [
            "last_writer_wins",
            "suitecrm_wins", 
            "cliniclead_wins",
            "manual_resolution"
        ]
        if v not in valid_strategies:
            raise ValueError(f"Invalid conflict resolution strategy: {v}")
        return v


class SuiteCRMRateLimitConfig(BaseModel):
    """SuiteCRM rate limiting configuration."""
    
    requests_per_minute: int = Field(default=60, description="Requests per minute limit")
    concurrent_requests: int = Field(default=5, description="Concurrent request limit") 
    burst_limit: int = Field(default=10, description="Burst request limit")
    
    # Backoff configuration
    backoff_factor: float = Field(default=2.0, description="Exponential backoff factor")
    max_backoff_seconds: int = Field(default=300, description="Maximum backoff delay")


class SuiteCRMFieldMapping(BaseModel):
    """Field mapping between ClinicLead and SuiteCRM."""
    
    # Standard fields
    clinic_to_suitecrm: Dict[str, str] = Field(
        default={
            "name": "name",
            "phone": "phone_office",
            "email": "email1",
            "address_line1": "billing_address_street",
            "address_city": "billing_address_city", 
            "address_state": "billing_address_state",
            "address_postal_code": "billing_address_postalcode",
            "website": "website",
            "description": "description",
            "created_at": "date_entered",
            "updated_at": "date_modified"
        },
        description="Mapping from ClinicLead fields to SuiteCRM fields"
    )
    
    # Custom fields for HBOT scoring
    custom_fields: Dict[str, str] = Field(
        default={
            "hbot_score": "hbot_score_c",
            "lead_tier": "lead_tier_c",
            "conversion_probability": "conversion_probability_c", 
            "data_source": "data_source_c",
            "last_sync": "last_sync_c",
            "lead_quality": "lead_quality_c",
            "specialization_match": "specialization_match_c",
            "location_score": "location_score_c"
        },
        description="Custom field mappings for HBOT-specific data"
    )
    
    # Lead status mapping
    lead_status_mapping: Dict[str, str] = Field(
        default={
            "new": "New",
            "contacted": "Contacted", 
            "qualified": "Qualified",
            "proposal": "In Process",
            "won": "Converted",
            "lost": "Dead",
            "nurture": "Assigned"
        },
        description="Lead status mapping between systems"
    )
    
    # Lead source mapping
    lead_source_mapping: Dict[str, str] = Field(
        default={
            "nppes": "Web Site",
            "cms": "Web Site",
            "manual": "Direct Mail", 
            "api": "Other",
            "import": "Other"
        },
        description="Lead source mapping between systems"
    )


class SuiteCRMConfig:
    """
    Centralized SuiteCRM configuration manager.
    
    Handles all SuiteCRM integration settings including authentication,
    synchronization rules, field mappings, and rate limiting.
    """
    
    def __init__(self):
        self.settings = get_settings()
        self._auth_config: Optional[SuiteCRMAuthConfig] = None
        self._sync_config: Optional[SuiteCRMSyncConfig] = None
        self._rate_limit_config: Optional[SuiteCRMRateLimitConfig] = None
        self._field_mapping: Optional[SuiteCRMFieldMapping] = None
    
    @property
    def auth_config(self) -> SuiteCRMAuthConfig:
        """Get authentication configuration."""
        if self._auth_config is None:
            self._auth_config = SuiteCRMAuthConfig(
                base_url=self.settings.SUITECRM_BASE_URL,
                client_id=self.settings.SUITECRM_CLIENT_ID,
                client_secret=self.settings.SUITECRM_CLIENT_SECRET,
                username=self.settings.SUITECRM_USERNAME,
                password=self.settings.SUITECRM_PASSWORD
            )
        return self._auth_config
    
    @property
    def sync_config(self) -> SuiteCRMSyncConfig:
        """Get synchronization configuration."""
        if self._sync_config is None:
            self._sync_config = SuiteCRMSyncConfig(
                enabled=self.settings.SUITECRM_SYNC_ENABLED,
                interval_minutes=self.settings.SUITECRM_SYNC_INTERVAL_MINUTES,
                batch_size=self.settings.SUITECRM_BATCH_SIZE,
                max_retries=self.settings.SUITECRM_MAX_RETRIES,
                retry_delay_seconds=self.settings.SUITECRM_RETRY_DELAY
            )
        return self._sync_config
    
    @property
    def rate_limit_config(self) -> SuiteCRMRateLimitConfig:
        """Get rate limiting configuration."""
        if self._rate_limit_config is None:
            self._rate_limit_config = SuiteCRMRateLimitConfig(
                requests_per_minute=self.settings.SUITECRM_REQUESTS_PER_MINUTE,
                concurrent_requests=self.settings.SUITECRM_CONCURRENT_REQUESTS
            )
        return self._rate_limit_config
    
    @property
    def field_mapping(self) -> SuiteCRMFieldMapping:
        """Get field mapping configuration."""
        if self._field_mapping is None:
            self._field_mapping = SuiteCRMFieldMapping(
                custom_fields=self.settings.SUITECRM_CUSTOM_FIELDS
            )
        return self._field_mapping
    
    def is_configured(self) -> bool:
        """Check if SuiteCRM is properly configured."""
        try:
            auth = self.auth_config
            return all([
                auth.base_url,
                auth.client_id, 
                auth.client_secret
            ])
        except Exception as e:
            logger.warning("SuiteCRM configuration validation failed", error=str(e))
            return False
    
    def get_api_endpoint(self, path: str) -> str:
        """Build full API endpoint URL."""
        base_url = self.auth_config.base_url
        api_path = "api/v8"
        return urljoin(f"{base_url}/", f"{api_path}/{path.lstrip('/')}")
    
    def get_oauth_endpoint(self, path: str) -> str:
        """Build OAuth endpoint URL."""
        base_url = self.auth_config.base_url
        oauth_path = "Api/access_token"
        return urljoin(f"{base_url}/", f"{oauth_path}")
    
    def get_sync_settings(self) -> Dict:
        """Get sync settings for task scheduling."""
        return {
            "enabled": self.sync_config.enabled,
            "interval_seconds": self.sync_config.interval_minutes * 60,
            "batch_size": self.sync_config.batch_size,
            "max_retries": self.sync_config.max_retries,
            "retry_delay": self.sync_config.retry_delay_seconds
        }
    
    def get_field_mapping_for_module(self, module: str) -> Dict[str, str]:
        """Get field mapping for specific SuiteCRM module."""
        mapping = self.field_mapping.clinic_to_suitecrm.copy()
        
        # Add custom fields for all modules
        mapping.update(self.field_mapping.custom_fields)
        
        # Module-specific mappings
        if module.lower() == "leads":
            mapping.update({
                "status": "status",
                "lead_source": "lead_source",
                "assigned_user_id": "assigned_user_id"
            })
        elif module.lower() == "accounts":
            mapping.update({
                "account_type": "account_type",
                "industry": "industry",
                "annual_revenue": "annual_revenue"
            })
        elif module.lower() == "contacts":
            mapping.update({
                "first_name": "first_name",
                "last_name": "last_name",
                "title": "title",
                "department": "department"
            })
        
        return mapping
    
    def validate_configuration(self) -> Dict[str, Union[bool, str]]:
        """
        Validate complete SuiteCRM configuration.
        
        Returns:
            Dictionary with validation results
        """
        results = {
            "valid": True,
            "errors": [],
            "warnings": []
        }
        
        try:
            # Validate authentication config
            auth = self.auth_config
            if not auth.base_url:
                results["errors"].append("SuiteCRM base URL not configured")
            if not auth.client_id:
                results["errors"].append("SuiteCRM client ID not configured")
            if not auth.client_secret:
                results["errors"].append("SuiteCRM client secret not configured")
            
            # Validate sync config
            sync = self.sync_config
            if sync.enabled and not all([auth.base_url, auth.client_id, auth.client_secret]):
                results["errors"].append("Sync enabled but authentication not configured")
            
            if sync.batch_size < 1 or sync.batch_size > 1000:
                results["warnings"].append("Batch size should be between 1 and 1000")
            
            # Validate rate limiting
            rate = self.rate_limit_config  
            if rate.requests_per_minute > 300:
                results["warnings"].append("High request rate may exceed SuiteCRM limits")
            
            # Set overall validity
            results["valid"] = len(results["errors"]) == 0
            
        except Exception as e:
            results["valid"] = False
            results["errors"].append(f"Configuration validation error: {str(e)}")
        
        return results
    
    async def test_connection(self) -> Dict[str, Union[bool, str]]:
        """
        Test connection to SuiteCRM API.
        
        Returns:
            Dictionary with connection test results
        """
        if not self.is_configured():
            return {
                "connected": False,
                "error": "SuiteCRM not properly configured"
            }
        
        try:
            from .client import SuiteCRMClient
            
            async with SuiteCRMClient(self) as client:
                # Test authentication
                await client.authenticate()
                
                # Test basic API call
                response = await client.get_modules()
                
                return {
                    "connected": True,
                    "message": "Connection successful",
                    "modules_available": len(response.get("data", [])),
                    "api_version": response.get("meta", {}).get("version", "unknown")
                }
                
        except Exception as e:
            logger.error("SuiteCRM connection test failed", error=str(e))
            return {
                "connected": False,
                "error": str(e)
            }
    
    def to_dict(self) -> Dict:
        """Convert configuration to dictionary for serialization."""
        return {
            "auth_configured": self.is_configured(),
            "sync_enabled": self.sync_config.enabled,
            "sync_interval_minutes": self.sync_config.interval_minutes,
            "batch_size": self.sync_config.batch_size,
            "rate_limit_rpm": self.rate_limit_config.requests_per_minute,
            "bidirectional_sync": self.sync_config.bidirectional,
            "conflict_resolution": self.sync_config.conflict_resolution
        }


# Global configuration instance
suitecrm_config = SuiteCRMConfig()