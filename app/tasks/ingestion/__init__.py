"""
Data Ingestion Tasks

This module contains Celery tasks for ingesting data from various external sources
including NPPES, CMS, state portals, and other healthcare provider data sources.
"""

from .nppes import *
from .cms import *
from .state_portals import *
from .manual_uploads import *

__all__ = [
    # NPPES tasks
    "download_nppes_data",
    "process_nppes_file",
    "update_nppes_data",
    "validate_nppes_file",
    
    # CMS tasks
    "sync_cms_data",
    "process_cms_provider_data",
    "update_cms_quality_metrics",
    
    # State portal tasks
    "sync_state_licensing_data",
    "process_state_portal_batch",
    
    # Manual upload tasks
    "process_manual_csv_upload",
    "validate_manual_upload",
    "process_excel_upload",
]