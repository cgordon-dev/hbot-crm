"""
Application Configuration

Centralized configuration management with environment-based settings,
validation, and type safety using Pydantic Settings.
"""

import os
from functools import lru_cache
from typing import Any, List, Optional, Union

from pydantic import Field, PostgresDsn, RedisDsn, field_validator
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings with environment variable support."""
    
    # Application
    APP_NAME: str = "ClinicLead CRM"
    APP_VERSION: str = "0.1.0"
    DEBUG: bool = Field(default=False, env="DEBUG")
    ENVIRONMENT: str = Field(default="development", env="ENVIRONMENT")
    
    # Security
    SECRET_KEY: str = Field(..., env="SECRET_KEY")
    ACCESS_TOKEN_EXPIRE_MINUTES: int = Field(default=30, env="ACCESS_TOKEN_EXPIRE_MINUTES")
    REFRESH_TOKEN_EXPIRE_MINUTES: int = Field(default=10080, env="REFRESH_TOKEN_EXPIRE_MINUTES")  # 7 days
    ALGORITHM: str = Field(default="HS256", env="ALGORITHM")
    
    # CORS & Security
    ALLOWED_HOSTS: List[str] = Field(default=["*"], env="ALLOWED_HOSTS")
    CORS_ORIGINS: List[str] = Field(default=["*"], env="CORS_ORIGINS")
    
    # Database Configuration
    POSTGRES_SERVER: str = Field(..., env="POSTGRES_SERVER")
    POSTGRES_USER: str = Field(..., env="POSTGRES_USER")
    POSTGRES_PASSWORD: str = Field(..., env="POSTGRES_PASSWORD")
    POSTGRES_DB: str = Field(..., env="POSTGRES_DB")
    POSTGRES_PORT: int = Field(default=5432, env="POSTGRES_PORT")
    DATABASE_URL: Optional[PostgresDsn] = None
    
    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def assemble_db_connection(cls, v: Optional[str], info) -> Any:
        """Build database URL from components."""
        if isinstance(v, str):
            return v
        data = info.data if info else {}
        return PostgresDsn.build(
            scheme="postgresql+asyncpg",
            user=data.get("POSTGRES_USER"),
            password=data.get("POSTGRES_PASSWORD"),
            host=data.get("POSTGRES_SERVER"),
            port=str(data.get("POSTGRES_PORT")),
            path=f"/{data.get('POSTGRES_DB') or ''}",
        )
    
    # Redis Configuration
    REDIS_HOST: str = Field(default="localhost", env="REDIS_HOST")
    REDIS_PORT: int = Field(default=6379, env="REDIS_PORT")
    REDIS_PASSWORD: Optional[str] = Field(default=None, env="REDIS_PASSWORD")
    REDIS_DB: int = Field(default=0, env="REDIS_DB")
    REDIS_URL: Optional[RedisDsn] = None
    
    @field_validator("REDIS_URL", mode="before")
    @classmethod
    def assemble_redis_connection(cls, v: Optional[str], info) -> Any:
        """Build Redis URL from components."""
        if isinstance(v, str):
            return v
        data = info.data if info else {}
        return RedisDsn.build(
            scheme="redis",
            password=data.get("REDIS_PASSWORD"),
            host=data.get("REDIS_HOST"),
            port=str(data.get("REDIS_PORT")),
            path=f"/{data.get('REDIS_DB') or 0}",
        )
    
    # Celery Configuration
    CELERY_BROKER_URL: Optional[str] = None
    CELERY_RESULT_BACKEND: Optional[str] = None
    
    @field_validator("CELERY_BROKER_URL", mode="before")
    @classmethod
    def set_celery_broker(cls, v: Optional[str], info) -> str:
        """Set Celery broker URL to Redis."""
        if v:
            return v
        data = info.data if info else {}
        return str(data.get("REDIS_URL"))
    
    @field_validator("CELERY_RESULT_BACKEND", mode="before")
    @classmethod
    def set_celery_backend(cls, v: Optional[str], info) -> str:
        """Set Celery result backend to Redis."""
        if v:
            return v
        data = info.data if info else {}
        return str(data.get("REDIS_URL"))
    
    # Logging Configuration
    LOG_LEVEL: str = Field(default="INFO", env="LOG_LEVEL")
    LOG_FORMAT: str = Field(default="json", env="LOG_FORMAT")  # json or text
    
    # External API Configuration
    NPPES_API_BASE_URL: str = Field(
        default="https://npiregistry.cms.hhs.gov/api/",
        env="NPPES_API_BASE_URL"
    )
    
    # Geocoding APIs
    GOOGLE_PLACES_API_KEY: Optional[str] = Field(default=None, env="GOOGLE_PLACES_API_KEY")
    GOOGLE_PLACES_PRICING_TIER: str = Field(default="basic", env="GOOGLE_PLACES_PRICING_TIER")
    
    # Business Information APIs
    YELP_API_KEY: Optional[str] = Field(default=None, env="YELP_API_KEY")
    
    # OpenStreetMap/Nominatim (no API key required)
    OSM_API_BASE_URL: str = Field(
        default="https://nominatim.openstreetmap.org",
        env="OSM_API_BASE_URL"
    )
    
    # API Client Configuration
    API_REQUEST_TIMEOUT: int = Field(default=30, env="API_REQUEST_TIMEOUT")
    API_MAX_RETRIES: int = Field(default=3, env="API_MAX_RETRIES")
    API_RETRY_DELAY: float = Field(default=1.0, env="API_RETRY_DELAY")
    
    # Rate Limiting Configuration
    ENABLE_API_RATE_LIMITING: bool = Field(default=True, env="ENABLE_API_RATE_LIMITING")
    GOOGLE_PLACES_QPS: int = Field(default=50, env="GOOGLE_PLACES_QPS")
    YELP_DAILY_LIMIT: int = Field(default=5000, env="YELP_DAILY_LIMIT")
    OSM_REQUESTS_PER_SECOND: float = Field(default=1.0, env="OSM_REQUESTS_PER_SECOND")
    
    # Circuit Breaker Configuration
    CIRCUIT_BREAKER_FAILURE_THRESHOLD: int = Field(default=5, env="CIRCUIT_BREAKER_FAILURE_THRESHOLD")
    CIRCUIT_BREAKER_RECOVERY_TIMEOUT: int = Field(default=30, env="CIRCUIT_BREAKER_RECOVERY_TIMEOUT")
    
    # API Health Monitoring
    ENABLE_API_HEALTH_CHECKS: bool = Field(default=True, env="ENABLE_API_HEALTH_CHECKS")
    API_HEALTH_CHECK_INTERVAL: int = Field(default=300, env="API_HEALTH_CHECK_INTERVAL")  # 5 minutes
    
    # Data Processing Configuration
    ETL_BATCH_SIZE: int = Field(default=1000, env="ETL_BATCH_SIZE")
    MAX_NPPES_FILE_SIZE_GB: int = Field(default=10, env="MAX_NPPES_FILE_SIZE_GB")
    DATA_PROCESSING_WORKERS: int = Field(default=4, env="DATA_PROCESSING_WORKERS")
    
    # File Storage Configuration
    UPLOAD_DIR: str = Field(default="./data/uploads", env="UPLOAD_DIR")
    MAX_UPLOAD_SIZE_MB: int = Field(default=100, env="MAX_UPLOAD_SIZE_MB")
    ALLOWED_FILE_TYPES: List[str] = Field(
        default=[".csv", ".xlsx", ".json"],
        env="ALLOWED_FILE_TYPES"
    )
    
    @field_validator("ALLOWED_HOSTS", "CORS_ORIGINS", "ALLOWED_FILE_TYPES", mode="before")
    @classmethod
    def parse_comma_separated_list(cls, v):
        """Parse comma-separated string into list."""
        if isinstance(v, str):
            return [item.strip() for item in v.split(",") if item.strip()]
        return v
    
    # Cache Configuration
    CACHE_TTL_SECONDS: int = Field(default=3600, env="CACHE_TTL_SECONDS")  # 1 hour
    ENABLE_CACHING: bool = Field(default=True, env="ENABLE_CACHING")
    
    # Monitoring & Observability
    ENABLE_TRACING: bool = Field(default=False, env="ENABLE_TRACING")
    JAEGER_AGENT_HOST: str = Field(default="localhost", env="JAEGER_AGENT_HOST")
    JAEGER_AGENT_PORT: int = Field(default=14268, env="JAEGER_AGENT_PORT")
    PROMETHEUS_METRICS_PORT: int = Field(default=8001, env="PROMETHEUS_METRICS_PORT")
    
    # Rate Limiting
    RATE_LIMIT_PER_MINUTE: int = Field(default=60, env="RATE_LIMIT_PER_MINUTE")
    RATE_LIMIT_BURST: int = Field(default=10, env="RATE_LIMIT_BURST")
    
    # Email Configuration (for notifications)
    SMTP_HOST: Optional[str] = Field(default=None, env="SMTP_HOST")
    SMTP_PORT: int = Field(default=587, env="SMTP_PORT")
    SMTP_USER: Optional[str] = Field(default=None, env="SMTP_USER")
    SMTP_PASSWORD: Optional[str] = Field(default=None, env="SMTP_PASSWORD")
    SMTP_TLS: bool = Field(default=True, env="SMTP_TLS")
    
    # Lead Scoring Configuration
    LEAD_SCORE_WEIGHTS: dict[str, float] = Field(
        default={
            "location_match": 0.3,
            "specialization_match": 0.4,
            "review_sentiment": 0.2,
            "recency": 0.1,
        },
        env="LEAD_SCORE_WEIGHTS"
    )
    
    # SuiteCRM Integration Configuration
    SUITECRM_BASE_URL: Optional[str] = Field(default=None, env="SUITECRM_BASE_URL")
    SUITECRM_CLIENT_ID: Optional[str] = Field(default=None, env="SUITECRM_CLIENT_ID")
    SUITECRM_CLIENT_SECRET: Optional[str] = Field(default=None, env="SUITECRM_CLIENT_SECRET")
    SUITECRM_USERNAME: Optional[str] = Field(default=None, env="SUITECRM_USERNAME")
    SUITECRM_PASSWORD: Optional[str] = Field(default=None, env="SUITECRM_PASSWORD")
    
    # SuiteCRM Sync Configuration
    SUITECRM_SYNC_ENABLED: bool = Field(default=False, env="SUITECRM_SYNC_ENABLED")
    SUITECRM_SYNC_INTERVAL_MINUTES: int = Field(default=30, env="SUITECRM_SYNC_INTERVAL_MINUTES")
    SUITECRM_BATCH_SIZE: int = Field(default=100, env="SUITECRM_BATCH_SIZE")
    SUITECRM_MAX_RETRIES: int = Field(default=3, env="SUITECRM_MAX_RETRIES")
    SUITECRM_RETRY_DELAY: int = Field(default=300, env="SUITECRM_RETRY_DELAY")  # 5 minutes
    
    # SuiteCRM Rate Limiting
    SUITECRM_REQUESTS_PER_MINUTE: int = Field(default=60, env="SUITECRM_REQUESTS_PER_MINUTE")
    SUITECRM_CONCURRENT_REQUESTS: int = Field(default=5, env="SUITECRM_CONCURRENT_REQUESTS")
    
    # SuiteCRM Field Mapping
    SUITECRM_CUSTOM_FIELDS: dict[str, str] = Field(
        default={
            "hbot_score": "hbot_score_c",
            "lead_tier": "lead_tier_c", 
            "conversion_probability": "conversion_probability_c",
            "data_source": "data_source_c",
            "last_sync": "last_sync_c"
        },
        env="SUITECRM_CUSTOM_FIELDS"
    )
    
    # Server-Sent Events Configuration
    SSE_ENABLED: bool = Field(default=True, env="SSE_ENABLED")
    SSE_MAX_CONNECTIONS_PER_USER: int = Field(default=5, env="SSE_MAX_CONNECTIONS_PER_USER")
    SSE_MAX_TOTAL_CONNECTIONS: int = Field(default=1000, env="SSE_MAX_TOTAL_CONNECTIONS")
    SSE_CONNECTION_TIMEOUT: int = Field(default=300, env="SSE_CONNECTION_TIMEOUT")  # 5 minutes
    SSE_PING_INTERVAL: int = Field(default=30, env="SSE_PING_INTERVAL")  # 30 seconds
    SSE_RATE_LIMIT_PER_MINUTE: int = Field(default=100, env="SSE_RATE_LIMIT_PER_MINUTE")
    SSE_CLEANUP_INTERVAL: int = Field(default=60, env="SSE_CLEANUP_INTERVAL")  # 1 minute
    
    # SSE Redis Configuration
    SSE_ENABLE_REDIS: bool = Field(default=True, env="SSE_ENABLE_REDIS")
    SSE_REDIS_CHANNEL_PREFIX: str = Field(default="sse_events", env="SSE_REDIS_CHANNEL_PREFIX")
    SSE_REDIS_PERSISTENCE_PREFIX: str = Field(default="sse_persist", env="SSE_REDIS_PERSISTENCE_PREFIX")
    SSE_REDIS_MAX_MESSAGE_SIZE: int = Field(default=65536, env="SSE_REDIS_MAX_MESSAGE_SIZE")  # 64KB
    SSE_REDIS_MAX_RETRY_ATTEMPTS: int = Field(default=5, env="SSE_REDIS_MAX_RETRY_ATTEMPTS")
    SSE_REDIS_RETRY_DELAY: float = Field(default=1.0, env="SSE_REDIS_RETRY_DELAY")
    SSE_REDIS_PERSISTENCE_TTL: int = Field(default=3600, env="SSE_REDIS_PERSISTENCE_TTL")  # 1 hour
    SSE_REDIS_CLEANUP_INTERVAL: int = Field(default=300, env="SSE_REDIS_CLEANUP_INTERVAL")  # 5 minutes
    SSE_REDIS_MAX_BUFFER_SIZE: int = Field(default=10000, env="SSE_REDIS_MAX_BUFFER_SIZE")
    
    # SSE Event System Configuration
    SSE_EVENT_HISTORY_SIZE: int = Field(default=10000, env="SSE_EVENT_HISTORY_SIZE")
    SSE_EVENT_PERSISTENCE_TTL: int = Field(default=3600, env="SSE_EVENT_PERSISTENCE_TTL")  # 1 hour
    SSE_BATCH_SIZE: int = Field(default=100, env="SSE_BATCH_SIZE")
    SSE_FLUSH_INTERVAL: float = Field(default=1.0, env="SSE_FLUSH_INTERVAL")  # 1 second
    SSE_DATABASE_EVENTS_ENABLED: bool = Field(default=True, env="SSE_DATABASE_EVENTS_ENABLED")
    
    @field_validator("LEAD_SCORE_WEIGHTS", "SUITECRM_CUSTOM_FIELDS", mode="before")
    @classmethod
    def parse_json_field(cls, v):
        """Parse JSON string into dict."""
        if isinstance(v, str):
            import json
            return json.loads(v)
        return v
    
    model_config = {
        "case_sensitive": True,
    }


@lru_cache()
def get_settings() -> Settings:
    """
    Get cached application settings.
    
    Returns:
        Settings: Application configuration instance
    """
    return Settings()


# Environment-specific configurations
def get_database_url() -> str:
    """Get database URL for current environment."""
    settings = get_settings()
    return str(settings.DATABASE_URL)


def get_redis_url() -> str:
    """Get Redis URL for current environment."""
    settings = get_settings()
    return str(settings.REDIS_URL)


def is_production() -> bool:
    """Check if running in production environment."""
    return get_settings().ENVIRONMENT.lower() == "production"


def is_development() -> bool:
    """Check if running in development environment."""
    return get_settings().ENVIRONMENT.lower() == "development"


# Global settings instance
settings = get_settings()