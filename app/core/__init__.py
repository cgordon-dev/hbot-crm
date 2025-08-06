"""Core configuration package for ClinicLead CRM"""

from .database import engine, get_database_url

__all__ = ["engine", "get_database_url"]