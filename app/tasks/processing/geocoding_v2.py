"""
Enhanced Geocoding Processing Tasks

Updated tasks for geocoding clinic addresses using the new external API client
system with comprehensive rate limiting, provider fallback, and quality assessment.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from sqlalchemy import select, or_

from app.celery import celery_app
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.tasks.base import BatchETLTask
from app.services.geocoding import GeocodingService
from app.services.enrichment import EnrichmentService
from app.external_apis.manager import APIClientManager, ProviderConfig

logger = get_logger(__name__)


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.geocode_clinics_v2",
    max_retries=2,
    default_retry_delay=1800,  # 30 minutes
)
def geocode_clinics_v2(
    self,
    clinic_ids: Optional[List[int]] = None,
    force_update: bool = False,
    batch_size: int = 10,
    quality_threshold: float = 0.6,
    preferred_provider: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Geocode clinic addresses using the enhanced API client system.
    
    Args:
        clinic_ids: Specific clinic IDs to geocode (None for all)
        force_update: Force geocoding even if already geocoded
        batch_size: Number of addresses to process per batch
        quality_threshold: Minimum quality threshold for results
        preferred_provider: Preferred geocoding provider (google, osm)
        
    Returns:
        Geocoding operation results with detailed statistics
    """
    async def _geocode():
        async with async_session_maker() as session:
            # Initialize API client manager and geocoding service
            config = ProviderConfig(
                timeout=30,
                max_retries=3,
                health_check_interval=300,
            )
            
            async with APIClientManager(config=config) as api_manager:
                async with GeocodingService(session, api_manager, config) as geocoding_service:
                    
                    logger.info("Starting enhanced clinic address geocoding")
                    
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
                    
                    # Use the enhanced batch geocoding method
                    stats = await geocoding_service.batch_geocode_clinics(
                        clinic_ids=[c.id for c in clinics] if clinic_ids else None,
                        force_update=force_update,
                        batch_size=batch_size,
                        quality_threshold=quality_threshold,
                        delay_between_batches=2.0,
                    )
                    
                    # Add API manager metrics to stats
                    api_metrics = api_manager.get_aggregated_metrics()
                    stats["api_metrics"] = api_metrics
                    
                    # Update progress
                    self.update_progress(
                        stats["successfully_geocoded"],
                        stats["total_clinics"],
                        f"Geocoded {stats['successfully_geocoded']} addresses"
                    )
                    
                    logger.info(f"Enhanced geocoding completed: {stats}")
                    return stats
    
    return asyncio.run(_geocode())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.enrich_clinic_data_v2",
    max_retries=2,
    default_retry_delay=3600,  # 1 hour
)
def enrich_clinic_data_v2(
    self,
    clinic_ids: Optional[List[int]] = None,
    force_update: bool = False,
    include_reviews: bool = True,
    include_competitor_analysis: bool = False,
    batch_size: int = 5,
) -> Dict[str, Any]:
    """
    Enrich clinic data with business information from external APIs.
    
    Args:
        clinic_ids: Specific clinic IDs to enrich (None for all)
        force_update: Force enrichment even if recently updated
        include_reviews: Whether to fetch and store reviews
        include_competitor_analysis: Whether to perform competitor analysis
        batch_size: Number of clinics per batch
        
    Returns:
        Enrichment operation results with detailed statistics
    """
    async def _enrich():
        async with async_session_maker() as session:
            # Initialize API client manager and services
            config = ProviderConfig(
                timeout=30,
                max_retries=3,
                health_check_interval=300,
                yelp_medical_only=True,
            )
            
            async with APIClientManager(config=config) as api_manager:
                async with EnrichmentService(session, api_manager, config=config) as enrichment_service:
                    
                    logger.info("Starting clinic data enrichment")
                    
                    # Use the enhanced batch enrichment method
                    stats = await enrichment_service.batch_enrich_clinics(
                        clinic_ids=clinic_ids,
                        force_update=force_update,
                        include_reviews=include_reviews,
                        include_competitor_analysis=include_competitor_analysis,
                        batch_size=batch_size,
                        delay_between_batches=3.0,
                    )
                    
                    # Add API manager metrics to stats
                    api_metrics = api_manager.get_aggregated_metrics()
                    stats["api_metrics"] = api_metrics
                    
                    # Update progress
                    self.update_progress(
                        stats["successfully_enriched"],
                        stats["total_clinics"],
                        f"Enriched {stats['successfully_enriched']} clinics"
                    )
                    
                    logger.info(f"Clinic enrichment completed: {stats}")
                    return stats
    
    return asyncio.run(_enrich())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.analyze_competitors_v2",
    max_retries=1,
    default_retry_delay=3600,  # 1 hour
)
def analyze_competitors_v2(
    self,
    clinic_ids: Optional[List[int]] = None,
    radius: int = 10000,  # 10km
    max_competitors: int = 20,
) -> Dict[str, Any]:
    """
    Analyze competitors for clinics using enhanced business search.
    
    Args:
        clinic_ids: Specific clinic IDs to analyze (None for all)
        radius: Search radius in meters
        max_competitors: Maximum number of competitors per clinic
        
    Returns:
        Competitor analysis results
    """
    async def _analyze():
        async with async_session_maker() as session:
            config = ProviderConfig(
                timeout=30,
                max_retries=3,
                yelp_medical_only=True,
            )
            
            async with APIClientManager(config=config) as api_manager:
                async with EnrichmentService(session, api_manager, config=config) as enrichment_service:
                    
                    logger.info("Starting competitor analysis")
                    
                    # Build query for clinics needing analysis
                    query = select(Clinic).where(
                        Clinic.is_active == True,
                        Clinic.latitude.is_not(None),
                        Clinic.longitude.is_not(None),
                    )
                    
                    if clinic_ids:
                        query = query.where(Clinic.id.in_(clinic_ids))
                    
                    result = await session.execute(query)
                    clinics = result.scalars().all()
                    
                    if not clinics:
                        logger.info("No clinics available for competitor analysis")
                        return {"status": "no_clinics_available", "clinics_processed": 0}
                    
                    logger.info(f"Analyzing competitors for {len(clinics)} clinics")
                    
                    stats = {
                        "total_clinics": len(clinics),
                        "successful_analyses": 0,
                        "failed_analyses": 0,
                        "total_competitors_found": 0,
                        "processing_time": 0,
                        "analysis_results": [],
                    }
                    
                    start_time = datetime.utcnow()
                    
                    # Process clinics one by one to respect rate limits
                    for i, clinic in enumerate(clinics):
                        try:
                            logger.info(f"Analyzing competitors for clinic {clinic.id}: {clinic.name}")
                            
                            analysis = await enrichment_service.analyze_competitors(
                                clinic=clinic,
                                radius=radius,
                                max_competitors=max_competitors,
                            )
                            
                            if analysis:
                                stats["successful_analyses"] += 1
                                stats["total_competitors_found"] += analysis.competitor_count
                                
                                stats["analysis_results"].append({
                                    "clinic_id": clinic.id,
                                    "clinic_name": clinic.name,
                                    "competitor_count": analysis.competitor_count,
                                    "average_competitor_rating": analysis.average_competitor_rating,
                                    "market_density": analysis.market_analysis.get("market_density", 0),
                                })
                            else:
                                stats["failed_analyses"] += 1
                                logger.warning(f"No competitor analysis results for clinic {clinic.id}")
                            
                            # Update progress
                            self.update_progress(
                                i + 1,
                                len(clinics),
                                f"Analyzed {stats['successful_analyses']} clinics"
                            )
                            
                            # Rate limiting delay
                            if i < len(clinics) - 1:
                                await asyncio.sleep(5.0)  # 5 second delay between clinics
                        
                        except Exception as e:
                            stats["failed_analyses"] += 1
                            logger.error(f"Error analyzing competitors for clinic {clinic.id}: {str(e)}")
                            self.record_error(f"Competitor analysis failed for clinic {clinic.id}: {str(e)}")
                    
                    stats["processing_time"] = (datetime.utcnow() - start_time).total_seconds()
                    
                    # Add API manager metrics
                    api_metrics = api_manager.get_aggregated_metrics()
                    stats["api_metrics"] = api_metrics
                    
                    logger.info(f"Competitor analysis completed: {stats}")
                    return stats
    
    return asyncio.run(_analyze())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.validate_api_configuration",
    max_retries=1,
    default_retry_delay=300,  # 5 minutes
)
def validate_api_configuration(self) -> Dict[str, Any]:
    """
    Validate external API configuration and connectivity.
    
    Returns:
        Configuration validation results
    """
    async def _validate():
        config = ProviderConfig(
            timeout=15,
            max_retries=1,
            health_check_interval=60,
        )
        
        async with APIClientManager(config=config, health_check_enabled=True) as api_manager:
            logger.info("Validating API configuration")
            
            # Perform configuration validation
            validation_results = await api_manager.validate_configuration()
            
            # Get current service health
            service_health = api_manager.get_service_health()
            
            # Get aggregated metrics
            metrics = api_manager.get_aggregated_metrics()
            
            results = {
                "validation": validation_results,
                "service_health": {
                    service: {
                        "status": health.status.value,
                        "is_available": health.is_available,
                        "success_rate": health.success_rate,
                        "last_check": health.last_check.isoformat(),
                        "last_error": health.last_error,
                    }
                    for service, health in service_health.items()
                },
                "metrics": metrics,
                "validation_timestamp": datetime.utcnow().isoformat(),
            }
            
            logger.info(f"API configuration validation completed: {validation_results['overall_status']}")
            return results
    
    return asyncio.run(_validate())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.get_geocoding_statistics",
    max_retries=1,
    default_retry_delay=300,  # 5 minutes
)
def get_geocoding_statistics(self) -> Dict[str, Any]:
    """
    Get comprehensive geocoding statistics.
    
    Returns:
        Geocoding statistics and metrics
    """
    async def _get_stats():
        async with async_session_maker() as session:
            config = ProviderConfig(health_check_interval=60)
            
            async with APIClientManager(config=config, health_check_enabled=False) as api_manager:
                async with GeocodingService(session, api_manager, config) as geocoding_service:
                    
                    logger.info("Collecting geocoding statistics")
                    
                    stats = await geocoding_service.get_geocoding_statistics()
                    
                    logger.info(f"Geocoding statistics collected: {stats['geocoded_clinics']}/{stats['total_clinics']} clinics geocoded")
                    return stats
    
    return asyncio.run(_get_stats())