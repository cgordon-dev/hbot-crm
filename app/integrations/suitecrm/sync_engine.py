"""
SuiteCRM Synchronization Engine

Bidirectional sync engine with change detection, conflict resolution,
incremental processing, batch operations, and transaction management.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple, Union
from enum import Enum

import structlog
from sqlalchemy import select, update, and_, or_
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import SQLAlchemyError

from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.models.sync import CRMSyncLog, SyncStatus, SyncType, LeadScore
from .client import SuiteCRMClient, SuiteCRMAuthError, SuiteCRMValidationError
from .config import SuiteCRMConfig
from .mappings import (
    ClinicToSuiteCRMMapper,
    SuiteCRMToClinicMapper,
    ConflictResolver,
    DataValidator,
    ConflictResolutionStrategy,
    MappingValidationError
)

logger = structlog.get_logger(__name__)


class SyncDirection(str, Enum):
    """Synchronization direction."""
    PUSH = "push"  # ClinicLead -> SuiteCRM
    PULL = "pull"  # SuiteCRM -> ClinicLead
    BIDIRECTIONAL = "bidirectional"


class SyncMode(str, Enum):
    """Synchronization mode."""
    FULL = "full"  # Sync all records
    INCREMENTAL = "incremental"  # Sync only changed records
    SELECTIVE = "selective"  # Sync specific records


class SyncResult:
    """Container for synchronization results."""
    
    def __init__(self):
        self.success: bool = False
        self.total_processed: int = 0
        self.total_success: int = 0
        self.total_failed: int = 0
        self.total_skipped: int = 0
        self.created_records: int = 0
        self.updated_records: int = 0
        self.deleted_records: int = 0
        self.conflicts_detected: int = 0
        self.errors: List[str] = []
        self.warnings: List[str] = []
        self.sync_logs: List[int] = []  # CRMSyncLog IDs
        self.duration_seconds: float = 0.0
        self.metadata: Dict[str, Any] = {}
    
    def add_error(self, error: str) -> None:
        """Add an error message."""
        self.errors.append(error)
        logger.error("Sync error", error=error)
    
    def add_warning(self, warning: str) -> None:
        """Add a warning message."""
        self.warnings.append(warning)
        logger.warning("Sync warning", warning=warning)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert to dictionary for serialization."""
        return {
            "success": self.success,
            "total_processed": self.total_processed,
            "total_success": self.total_success,
            "total_failed": self.total_failed,
            "total_skipped": self.total_skipped,
            "created_records": self.created_records,
            "updated_records": self.updated_records,
            "deleted_records": self.deleted_records,
            "conflicts_detected": self.conflicts_detected,
            "errors": self.errors,
            "warnings": self.warnings,
            "sync_logs": self.sync_logs,
            "duration_seconds": self.duration_seconds,
            "metadata": self.metadata
        }


class SuiteCRMSyncEngine:
    """
    Main synchronization engine for SuiteCRM integration.
    
    Features:
    - Bidirectional synchronization
    - Change detection and incremental sync
    - Conflict resolution with multiple strategies
    - Batch processing for large datasets
    - Transaction management with rollback
    - Comprehensive error handling and retry logic
    - Sync status tracking and monitoring
    """
    
    def __init__(self, config: SuiteCRMConfig):
        self.config = config
        self.client: Optional[SuiteCRMClient] = None
        self.clinic_to_suitecrm_mapper = ClinicToSuiteCRMMapper(config)
        self.suitecrm_to_clinic_mapper = SuiteCRMToClinicMapper(config)
        self.conflict_resolver = ConflictResolver(config.sync_config.conflict_resolution)
        self.data_validator = DataValidator()
        
    async def __aenter__(self):
        """Async context manager entry."""
        self.client = SuiteCRMClient(self.config)
        await self.client.__aenter__()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit."""
        if self.client:
            await self.client.__aexit__(exc_type, exc_val, exc_tb)
    
    # Main Synchronization Methods
    
    async def sync_all(
        self,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        mode: SyncMode = SyncMode.INCREMENTAL,
        batch_size: Optional[int] = None,
        dry_run: bool = False
    ) -> SyncResult:
        """
        Perform complete synchronization between systems.
        
        Args:
            direction: Sync direction
            mode: Sync mode (full, incremental, selective)
            batch_size: Records to process per batch
            dry_run: If True, don't make actual changes
            
        Returns:
            Synchronization results
        """
        start_time = datetime.utcnow()
        result = SyncResult()
        
        try:
            logger.info(
                "Starting SuiteCRM synchronization",
                direction=direction.value,
                mode=mode.value,
                dry_run=dry_run
            )
            
            # Validate configuration
            if not self.config.is_configured():
                result.add_error("SuiteCRM not properly configured")
                return result
            
            if not self.config.sync_config.enabled:
                result.add_error("SuiteCRM synchronization is disabled")
                return result
            
            # Test connection
            if not await self.client.ping():
                result.add_error("Cannot connect to SuiteCRM API")
                return result
            
            # Perform sync based on direction
            if direction in [SyncDirection.PUSH, SyncDirection.BIDIRECTIONAL]:
                push_result = await self._sync_push(mode, batch_size, dry_run)
                result = self._merge_sync_results(result, push_result)
            
            if direction in [SyncDirection.PULL, SyncDirection.BIDIRECTIONAL]:
                pull_result = await self._sync_pull(mode, batch_size, dry_run)
                result = self._merge_sync_results(result, pull_result)
            
            result.success = len(result.errors) == 0
            result.duration_seconds = (datetime.utcnow() - start_time).total_seconds()
            
            logger.info(
                "SuiteCRM synchronization completed",
                success=result.success,
                processed=result.total_processed,
                duration=result.duration_seconds
            )
            
        except Exception as e:
            result.add_error(f"Synchronization failed: {str(e)}")
            logger.error("SuiteCRM synchronization failed", error=str(e))
        
        return result
    
    async def sync_clinic(
        self,
        clinic_id: int,
        direction: SyncDirection = SyncDirection.BIDIRECTIONAL,
        dry_run: bool = False
    ) -> SyncResult:
        """
        Synchronize a specific clinic.
        
        Args:
            clinic_id: ClinicLead clinic ID
            direction: Sync direction
            dry_run: If True, don't make actual changes
            
        Returns:
            Synchronization results
        """
        result = SyncResult()
        
        try:
            async with async_session_maker() as session:
                # Get clinic with lead score
                clinic = await session.get(Clinic, clinic_id)
                if not clinic:
                    result.add_error(f"Clinic {clinic_id} not found")
                    return result
                
                # Get latest lead score
                lead_score_result = await session.execute(
                    select(LeadScore)
                    .where(LeadScore.clinic_id == clinic_id)
                    .order_by(LeadScore.calculated_at.desc())
                    .limit(1)
                )
                lead_score = lead_score_result.scalar_one_or_none()
                
                # Perform sync
                if direction in [SyncDirection.PUSH, SyncDirection.BIDIRECTIONAL]:
                    await self._sync_clinic_to_suitecrm(clinic, lead_score, session, result, dry_run)
                
                if direction in [SyncDirection.PULL, SyncDirection.BIDIRECTIONAL]:
                    await self._sync_suitecrm_to_clinic(clinic, session, result, dry_run)
                
                result.success = len(result.errors) == 0
                
        except Exception as e:
            result.add_error(f"Clinic sync failed: {str(e)}")
            logger.error("Clinic sync failed", clinic_id=clinic_id, error=str(e))
        
        return result
    
    # Push Sync (ClinicLead -> SuiteCRM)
    
    async def _sync_push(
        self,
        mode: SyncMode,
        batch_size: Optional[int],
        dry_run: bool
    ) -> SyncResult:
        """Push ClinicLead data to SuiteCRM."""
        result = SyncResult()
        batch_size = batch_size or self.config.sync_config.batch_size
        
        try:
            async with async_session_maker() as session:
                # Get clinics to sync based on mode
                clinics_query = self._build_clinics_query(mode, session)
                clinics_result = await session.execute(clinics_query)
                clinics = clinics_result.scalars().all()
                
                if not clinics:
                    result.add_warning("No clinics found to sync")
                    return result
                
                logger.info(f"Found {len(clinics)} clinics to push to SuiteCRM")
                
                # Process in batches
                for i in range(0, len(clinics), batch_size):
                    batch = clinics[i:i + batch_size]
                    batch_result = await self._process_push_batch(batch, session, dry_run)
                    result = self._merge_sync_results(result, batch_result)
                    
                    # Add delay between batches to respect rate limits
                    if i + batch_size < len(clinics):
                        await asyncio.sleep(1)
                
        except Exception as e:
            result.add_error(f"Push sync failed: {str(e)}")
        
        return result
    
    async def _process_push_batch(
        self,
        clinics: List[Clinic],
        session: AsyncSession,
        dry_run: bool
    ) -> SyncResult:
        """Process a batch of clinics for push sync."""
        result = SyncResult()
        
        for clinic in clinics:
            try:
                # Get latest lead score
                lead_score_result = await session.execute(
                    select(LeadScore)
                    .where(LeadScore.clinic_id == clinic.id)
                    .order_by(LeadScore.calculated_at.desc())
                    .limit(1)
                )
                lead_score = lead_score_result.scalar_one_or_none()
                
                # Sync clinic to SuiteCRM
                clinic_result = SyncResult()
                await self._sync_clinic_to_suitecrm(clinic, lead_score, session, clinic_result, dry_run)
                result = self._merge_sync_results(result, clinic_result)
                
            except Exception as e:
                result.add_error(f"Failed to sync clinic {clinic.id}: {str(e)}")
                await self._create_sync_log(
                    clinic.id, SyncType.UPDATE, SyncStatus.FAILED,
                    error_message=str(e), session=session
                )
        
        return result
    
    async def _sync_clinic_to_suitecrm(
        self,
        clinic: Clinic,
        lead_score: Optional[LeadScore],
        session: AsyncSession,
        result: SyncResult,
        dry_run: bool
    ) -> None:
        """Sync a single clinic to SuiteCRM."""
        sync_log = None
        
        try:
            # Check if clinic already exists in SuiteCRM
            existing_lead = await self._find_existing_lead(clinic)
            
            if existing_lead:
                # Update existing lead
                sync_log = await self._create_sync_log(
                    clinic.id, SyncType.UPDATE, SyncStatus.IN_PROGRESS, session=session
                )
                
                if not dry_run:
                    await self._update_suitecrm_lead(clinic, lead_score, existing_lead, result)
                    sync_log.mark_success(existing_lead.get("id"))
                    result.updated_records += 1
                else:
                    result.add_warning(f"DRY RUN: Would update lead for clinic {clinic.id}")
                    sync_log.mark_success()
                
            else:
                # Create new lead
                sync_log = await self._create_sync_log(
                    clinic.id, SyncType.CREATE, SyncStatus.IN_PROGRESS, session=session
                )
                
                if not dry_run:
                    new_lead = await self._create_suitecrm_lead(clinic, lead_score, result)
                    sync_log.mark_success(new_lead.get("data", {}).get("id"))
                    result.created_records += 1
                else:
                    result.add_warning(f"DRY RUN: Would create lead for clinic {clinic.id}")
                    sync_log.mark_success()
            
            result.total_success += 1
            result.sync_logs.append(sync_log.id)
            
        except Exception as e:
            result.add_error(f"Failed to sync clinic {clinic.id}: {str(e)}")
            if sync_log:
                sync_log.mark_failed(str(e))
            result.total_failed += 1
        
        finally:
            result.total_processed += 1
            if sync_log:
                await session.merge(sync_log)
    
    async def _find_existing_lead(self, clinic: Clinic) -> Optional[Dict[str, Any]]:
        """Find existing SuiteCRM lead for clinic."""
        try:
            # Search by email first (most reliable)
            if clinic.email:
                response = await self.client.get_records_by_field(
                    "Leads", "email1", clinic.email
                )
                if response.get("data"):
                    return response["data"][0]
            
            # Search by phone
            if clinic.phone:
                response = await self.client.get_records_by_field(
                    "Leads", "phone_work", clinic.phone
                )
                if response.get("data"):
                    return response["data"][0]
            
            # Search by name
            if clinic.name:
                response = await self.client.search_records(
                    "Leads", clinic.name, max_results=5
                )
                # Look for exact name matches
                for lead in response.get("data", []):
                    lead_name = f"{lead.get('first_name', '')} {lead.get('last_name', '')}".strip()
                    if lead_name.lower() == clinic.name.lower():
                        return lead
            
            return None
            
        except Exception as e:
            logger.warning(f"Error finding existing lead for clinic {clinic.id}: {str(e)}")
            return None
    
    async def _create_suitecrm_lead(
        self,
        clinic: Clinic,
        lead_score: Optional[LeadScore],
        result: SyncResult
    ) -> Dict[str, Any]:
        """Create new lead in SuiteCRM."""
        # Map clinic data to SuiteCRM lead format
        lead_data = self.clinic_to_suitecrm_mapper.map_clinic_to_lead(clinic, lead_score)
        
        # Validate data
        validation_errors = self.data_validator.validate_lead_data(lead_data)
        if validation_errors:
            raise MappingValidationError(f"Lead validation failed: {'; '.join(validation_errors)}")
        
        # Create lead in SuiteCRM
        response = await self.client.create_record("Leads", lead_data)
        
        logger.info(f"Created SuiteCRM lead for clinic {clinic.id}")
        return response
    
    async def _update_suitecrm_lead(
        self,
        clinic: Clinic,
        lead_score: Optional[LeadScore],
        existing_lead: Dict[str, Any],
        result: SyncResult
    ) -> Dict[str, Any]:
        """Update existing lead in SuiteCRM."""
        # Map clinic data to SuiteCRM lead format
        lead_data = self.clinic_to_suitecrm_mapper.map_clinic_to_lead(clinic, lead_score)
        
        # Check for conflicts if conflict resolution is enabled
        if self.config.sync_config.conflict_resolution != ConflictResolutionStrategy.CLINICLEAD_WINS:
            conflicts = self.conflict_resolver.detect_conflicts(
                lead_data, existing_lead.get("attributes", {}),
                ignore_fields={"date_modified", "date_entered"}
            )
            
            if conflicts:
                result.conflicts_detected += len(conflicts)
                logger.warning(f"Detected {len(conflicts)} conflicts for clinic {clinic.id}")
                
                # Resolve conflicts based on strategy
                clinic_modified = clinic.updated_at or clinic.created_at
                suitecrm_modified = self._parse_suitecrm_date(
                    existing_lead.get("attributes", {}).get("date_modified")
                )
                
                if suitecrm_modified:
                    resolved_data = self.conflict_resolver.resolve_conflicts(
                        lead_data, existing_lead.get("attributes", {}),
                        clinic_modified, suitecrm_modified
                    )
                    lead_data = resolved_data
        
        # Validate data
        validation_errors = self.data_validator.validate_lead_data(lead_data)
        if validation_errors:
            raise MappingValidationError(f"Lead validation failed: {'; '.join(validation_errors)}")
        
        # Update lead in SuiteCRM
        lead_id = existing_lead.get("id")
        response = await self.client.update_record("Leads", lead_id, lead_data)
        
        logger.info(f"Updated SuiteCRM lead {lead_id} for clinic {clinic.id}")
        return response
    
    # Pull Sync (SuiteCRM -> ClinicLead)
    
    async def _sync_pull(
        self,
        mode: SyncMode,
        batch_size: Optional[int],
        dry_run: bool
    ) -> SyncResult:
        """Pull SuiteCRM data to ClinicLead."""
        result = SyncResult()
        batch_size = batch_size or self.config.sync_config.batch_size
        
        try:
            # Get modified leads from SuiteCRM
            filters = {}
            if mode == SyncMode.INCREMENTAL:
                last_sync = await self._get_last_pull_sync_time()
                if last_sync:
                    filters["date_modified"] = last_sync.isoformat()
            
            # Get leads with our custom fields
            custom_fields = list(self.config.field_mapping.custom_fields.values())
            fields = ["id", "first_name", "last_name", "email1", "phone_work", 
                     "primary_address_street", "primary_address_city", 
                     "primary_address_state", "date_modified"] + custom_fields
            
            response = await self.client.get_records(
                "Leads", 
                filters=filters,
                fields=fields,
                page_size=batch_size
            )
            
            leads = response.get("data", [])
            if not leads:
                result.add_warning("No leads found to pull from SuiteCRM")
                return result
            
            logger.info(f"Found {len(leads)} leads to pull from SuiteCRM")
            
            # Process leads
            async with async_session_maker() as session:
                for lead in leads:
                    try:
                        await self._sync_suitecrm_lead_to_clinic(lead, session, result, dry_run)
                    except Exception as e:
                        result.add_error(f"Failed to sync lead {lead.get('id')}: {str(e)}")
                
                if not dry_run:
                    await session.commit()
            
        except Exception as e:
            result.add_error(f"Pull sync failed: {str(e)}")
        
        return result
    
    async def _sync_suitecrm_lead_to_clinic(
        self,
        lead_data: Dict[str, Any],
        session: AsyncSession,
        result: SyncResult,
        dry_run: bool
    ) -> None:
        """Sync a SuiteCRM lead to ClinicLead clinic."""
        try:
            # Check if we have a custom field indicating this came from ClinicLead
            custom_fields = self.config.field_mapping.custom_fields
            data_source = lead_data.get("attributes", {}).get(custom_fields["data_source"], "")
            
            if "ClinicLead" in data_source:
                # Skip leads that originated from ClinicLead to avoid circular sync
                result.total_skipped += 1
                return
            
            # Map SuiteCRM data to clinic format
            clinic_data = self.suitecrm_to_clinic_mapper.map_lead_to_clinic_data(
                lead_data.get("attributes", {})
            )
            
            # Find existing clinic by email or phone
            existing_clinic = await self._find_existing_clinic(clinic_data, session)
            
            if existing_clinic:
                # Update existing clinic
                if not dry_run:
                    await self._update_clinic_from_suitecrm(
                        existing_clinic, clinic_data, lead_data, session, result
                    )
                    result.updated_records += 1
                else:
                    result.add_warning(f"DRY RUN: Would update clinic {existing_clinic.id}")
                
            else:
                # Create new clinic
                if not dry_run:
                    await self._create_clinic_from_suitecrm(
                        clinic_data, lead_data, session, result
                    )
                    result.created_records += 1
                else:
                    result.add_warning("DRY RUN: Would create new clinic")
            
            result.total_success += 1
            
        except Exception as e:
            result.add_error(f"Failed to sync SuiteCRM lead: {str(e)}")
            result.total_failed += 1
        
        finally:
            result.total_processed += 1
    
    async def _find_existing_clinic(
        self,
        clinic_data: Dict[str, Any],
        session: AsyncSession
    ) -> Optional[Clinic]:
        """Find existing clinic that matches SuiteCRM data."""
        conditions = []
        
        # Search by email
        if clinic_data.get("email"):
            conditions.append(Clinic.email == clinic_data["email"])
        
        # Search by phone
        if clinic_data.get("phone"):
            conditions.append(Clinic.phone == clinic_data["phone"])
        
        # Search by name and address
        if clinic_data.get("name") and clinic_data.get("address_city"):
            conditions.append(
                and_(
                    Clinic.name == clinic_data["name"],
                    Clinic.address_city == clinic_data["address_city"]
                )
            )
        
        if not conditions:
            return None
        
        result = await session.execute(
            select(Clinic).where(or_(*conditions))
        )
        
        return result.scalar_one_or_none()
    
    # Utility Methods
    
    def _build_clinics_query(self, mode: SyncMode, session: AsyncSession):
        """Build query for clinics to sync based on mode."""
        query = select(Clinic)
        
        if mode == SyncMode.INCREMENTAL:
            # Get clinics modified since last sync
            last_sync = None  # Would get from sync log
            if last_sync:
                query = query.where(Clinic.updated_at > last_sync)
        
        return query.order_by(Clinic.updated_at.desc())
    
    async def _get_last_pull_sync_time(self) -> Optional[datetime]:
        """Get timestamp of last successful pull sync."""
        async with async_session_maker() as session:
            result = await session.execute(
                select(CRMSyncLog.synced_at)
                .where(
                    and_(
                        CRMSyncLog.sync_type == SyncType.UPDATE.value,
                        CRMSyncLog.sync_status == SyncStatus.SUCCESS.value
                    )
                )
                .order_by(CRMSyncLog.synced_at.desc())
                .limit(1)
            )
            return result.scalar_one_or_none()
    
    async def _create_sync_log(
        self,
        clinic_id: int,
        sync_type: SyncType,
        status: SyncStatus,
        crm_id: Optional[str] = None,
        error_message: Optional[str] = None,
        sync_data: Optional[Dict] = None,
        session: Optional[AsyncSession] = None
    ) -> CRMSyncLog:
        """Create sync log entry."""
        sync_log = CRMSyncLog(
            clinic_id=clinic_id,
            sync_type=sync_type.value,
            sync_status=status.value,
            crm_id=crm_id,
            error_message=error_message,
            sync_data=sync_data or {}
        )
        
        if session:
            session.add(sync_log)
            await session.flush()
            await session.refresh(sync_log)
        else:
            async with async_session_maker() as new_session:
                new_session.add(sync_log)
                await new_session.commit()
                await new_session.refresh(sync_log)
        
        return sync_log
    
    def _merge_sync_results(self, result1: SyncResult, result2: SyncResult) -> SyncResult:
        """Merge two sync results."""
        merged = SyncResult()
        
        merged.total_processed = result1.total_processed + result2.total_processed
        merged.total_success = result1.total_success + result2.total_success
        merged.total_failed = result1.total_failed + result2.total_failed
        merged.total_skipped = result1.total_skipped + result2.total_skipped
        merged.created_records = result1.created_records + result2.created_records
        merged.updated_records = result1.updated_records + result2.updated_records
        merged.deleted_records = result1.deleted_records + result2.deleted_records
        merged.conflicts_detected = result1.conflicts_detected + result2.conflicts_detected
        
        merged.errors = result1.errors + result2.errors
        merged.warnings = result1.warnings + result2.warnings
        merged.sync_logs = result1.sync_logs + result2.sync_logs
        
        merged.success = len(merged.errors) == 0
        merged.duration_seconds = max(result1.duration_seconds, result2.duration_seconds)
        
        # Merge metadata
        merged.metadata.update(result1.metadata)
        merged.metadata.update(result2.metadata)
        
        return merged
    
    def _parse_suitecrm_date(self, date_string: Optional[str]) -> Optional[datetime]:
        """Parse SuiteCRM date string to datetime."""
        if not date_string:
            return None
        
        try:
            # SuiteCRM typically uses 'Y-m-d H:i:s' format
            return datetime.strptime(date_string, '%Y-%m-%d %H:%M:%S')
        except ValueError:
            try:
                # Try ISO format
                return datetime.fromisoformat(date_string.replace('Z', '+00:00'))
            except ValueError:
                logger.warning(f"Could not parse SuiteCRM date: {date_string}")
                return None
    
    # Health and Monitoring
    
    async def get_sync_status(self) -> Dict[str, Any]:
        """Get current synchronization status."""
        try:
            async with async_session_maker() as session:
                # Get recent sync statistics
                recent_logs = await session.execute(
                    select(CRMSyncLog)
                    .where(CRMSyncLog.created_at >= datetime.utcnow() - timedelta(hours=24))
                    .order_by(CRMSyncLog.created_at.desc())
                )
                
                logs = recent_logs.scalars().all()
                
                stats = {
                    "total_syncs_24h": len(logs),
                    "successful_syncs_24h": len([l for l in logs if l.is_successful()]),
                    "failed_syncs_24h": len([l for l in logs if l.is_failed()]),
                    "pending_syncs": len([l for l in logs if l.is_pending()]),
                    "last_sync_time": logs[0].created_at if logs else None,
                    "configuration_valid": self.config.is_configured(),
                    "sync_enabled": self.config.sync_config.enabled
                }
                
                return stats
                
        except Exception as e:
            logger.error("Failed to get sync status", error=str(e))
            return {"error": str(e)}
    
    async def cleanup_old_sync_logs(self, days_to_keep: int = 30) -> int:
        """Clean up old sync logs."""
        try:
            cutoff_date = datetime.utcnow() - timedelta(days=days_to_keep)
            
            async with async_session_maker() as session:
                result = await session.execute(
                    select(CRMSyncLog)
                    .where(CRMSyncLog.created_at < cutoff_date)
                )
                
                old_logs = result.scalars().all()
                count = len(old_logs)
                
                for log in old_logs:
                    await session.delete(log)
                
                await session.commit()
                
                logger.info(f"Cleaned up {count} old sync logs")
                return count
                
        except Exception as e:
            logger.error("Failed to cleanup sync logs", error=str(e))
            return 0