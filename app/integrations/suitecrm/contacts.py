"""
SuiteCRM Contact & Account Management

Contact and account synchronization with deduplication, relationship
management, address standardization, and activity tracking.
"""

from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple
from dataclasses import dataclass
from enum import Enum

import structlog
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.clinic import Clinic
from .client import SuiteCRMClient
from .config import SuiteCRMConfig
from .mappings import ClinicToSuiteCRMMapper, DataTransformationRules

logger = structlog.get_logger(__name__)


class AccountType(str, Enum):
    """SuiteCRM account types."""
    PROSPECT = "Prospect"
    CUSTOMER = "Customer"  
    PARTNER = "Partner"
    COMPETITOR = "Competitor"
    OTHER = "Other"


class ContactRole(str, Enum):
    """Contact roles within accounts."""
    PRIMARY_CONTACT = "Primary Contact"
    DECISION_MAKER = "Decision Maker"
    INFLUENCER = "Influencer"
    ADMINISTRATOR = "Administrator"
    TECHNICAL_CONTACT = "Technical Contact"


@dataclass
class DeduplicationMatch:
    """Represents a potential duplicate match."""
    record_id: str
    match_type: str
    confidence: float
    matching_fields: List[str]
    record_data: Dict[str, Any]


class SuiteCRMContactManager:
    """
    Contact and account management for SuiteCRM integration.
    
    Features:
    - Contact synchronization with deduplication
    - Account hierarchy management  
    - Relationship mapping and management
    - Address standardization and geocoding sync
    - Contact activity and interaction history
    - Privacy compliance and data protection
    """
    
    def __init__(self, config: SuiteCRMConfig, client: SuiteCRMClient):
        self.config = config
        self.client = client
        self.mapper = ClinicToSuiteCRMMapper(config)
        self.transform = DataTransformationRules()
    
    # Account Management
    
    async def create_account_from_clinic(
        self,
        clinic: Clinic,
        account_type: AccountType = AccountType.PROSPECT
    ) -> Dict[str, Any]:
        """
        Create SuiteCRM account from ClinicLead clinic.
        
        Args:
            clinic: ClinicLead clinic instance
            account_type: Type of account to create
            
        Returns:
            Created account data
        """
        try:
            # Check for existing account first
            existing_account = await self._find_existing_account(clinic)
            if existing_account:
                logger.info(
                    "Account already exists for clinic",
                    clinic_id=clinic.id,
                    account_id=existing_account.get("id")
                )
                return existing_account
            
            # Map clinic to account data
            account_data = self.mapper.map_clinic_to_account(clinic)
            
            # Set account type
            account_data["account_type"] = account_type.value
            
            # Add healthcare-specific fields
            self._enhance_account_with_healthcare_data(account_data, clinic)
            
            # Create account in SuiteCRM
            response = await self.client.create_record("Accounts", account_data)
            
            if response.get("data"):
                account_id = response["data"]["id"]
                
                # Create primary contact
                await self._create_primary_contact(account_id, clinic)
                
                # Create initial account activity
                await self._create_account_activity(account_id, clinic)
                
                logger.info(
                    "Created SuiteCRM account",
                    clinic_id=clinic.id,
                    account_id=account_id
                )
            
            return response
            
        except Exception as e:
            logger.error(
                "Failed to create SuiteCRM account",
                clinic_id=clinic.id,
                error=str(e)
            )
            raise
    
    async def update_account_from_clinic(
        self,
        account_id: str,
        clinic: Clinic,
        merge_conflicts: bool = True
    ) -> Dict[str, Any]:
        """
        Update existing SuiteCRM account with clinic data.
        
        Args:
            account_id: SuiteCRM account ID
            clinic: Updated clinic data
            merge_conflicts: Whether to merge conflicting data
            
        Returns:
            Updated account data
        """
        try:
            # Get current account data
            current_account = await self.client.get_record("Accounts", account_id)
            current_attributes = current_account.get("data", {}).get("attributes", {})
            
            # Map clinic to account data
            new_account_data = self.mapper.map_clinic_to_account(clinic)
            
            # Detect conflicts if merge is enabled
            if merge_conflicts:
                merged_data = await self._merge_account_data(
                    current_attributes, new_account_data, clinic
                )
            else:
                merged_data = new_account_data
            
            # Update account in SuiteCRM
            response = await self.client.update_record("Accounts", account_id, merged_data)
            
            # Update related contacts if contact info changed
            if self._has_contact_info_changed(current_attributes, merged_data):
                await self._update_related_contacts(account_id, clinic)
            
            logger.info(
                "Updated SuiteCRM account",
                account_id=account_id,
                clinic_id=clinic.id
            )
            
            return response
            
        except Exception as e:
            logger.error(
                "Failed to update SuiteCRM account",
                account_id=account_id,
                clinic_id=clinic.id,
                error=str(e)
            )
            raise
    
    async def _find_existing_account(self, clinic: Clinic) -> Optional[Dict[str, Any]]:
        """Find existing SuiteCRM account for clinic."""
        try:
            # Search by email domain first
            if clinic.email:
                domain = clinic.email.split('@')[1] if '@' in clinic.email else None
                if domain:
                    domain_accounts = await self.client.search_records(
                        "Accounts", domain, max_results=10
                    )
                    
                    for account in domain_accounts.get("data", []):
                        attrs = account.get("attributes", {})
                        if attrs.get("email1") and domain in attrs["email1"]:
                            return account
            
            # Search by name
            if clinic.name:
                name_accounts = await self.client.search_records(
                    "Accounts", clinic.name, max_results=10
                )
                
                for account in name_accounts.get("data", []):
                    attrs = account.get("attributes", {})
                    if attrs.get("name", "").lower() == clinic.name.lower():
                        return account
            
            # Search by phone
            if clinic.phone:
                phone_accounts = await self.client.get_records_by_field(
                    "Accounts", "phone_office", clinic.phone
                )
                if phone_accounts.get("data"):
                    return phone_accounts["data"][0]
            
            return None
            
        except Exception as e:
            logger.warning(f"Error finding existing account: {str(e)}")
            return None
    
    # Contact Management
    
    async def create_contact_from_clinic(
        self,
        clinic: Clinic,
        account_id: Optional[str] = None,
        contact_name: Optional[str] = None,
        role: ContactRole = ContactRole.PRIMARY_CONTACT
    ) -> Dict[str, Any]:
        """
        Create SuiteCRM contact from ClinicLead clinic.
        
        Args:
            clinic: ClinicLead clinic instance
            account_id: Related account ID
            contact_name: Specific contact name (if different from clinic)
            role: Contact role
            
        Returns:
            Created contact data
        """
        try:
            # Check for existing contact first
            existing_contact = await self._find_existing_contact(clinic, contact_name)
            if existing_contact:
                logger.info(
                    "Contact already exists for clinic",
                    clinic_id=clinic.id,
                    contact_id=existing_contact.get("id")
                )
                return existing_contact
            
            # Map clinic to contact data
            contact_data = self.mapper.map_clinic_to_contact(clinic, contact_name)
            
            # Link to account
            if account_id:
                contact_data["account_id"] = account_id
                contact_data["reports_to_id"] = None  # Primary contact
            
            # Set contact role and title
            contact_data["title"] = self._get_title_for_role(role)
            
            # Create contact in SuiteCRM
            response = await self.client.create_record("Contacts", contact_data)
            
            if response.get("data"):
                contact_id = response["data"]["id"]
                
                # Create relationship with account if provided
                if account_id:
                    await self._create_account_contact_relationship(account_id, contact_id)
                
                # Create initial contact activity
                await self._create_contact_activity(contact_id, clinic)
                
                logger.info(
                    "Created SuiteCRM contact",
                    clinic_id=clinic.id,
                    contact_id=contact_id,
                    account_id=account_id
                )
            
            return response
            
        except Exception as e:
            logger.error(
                "Failed to create SuiteCRM contact",
                clinic_id=clinic.id,
                error=str(e)
            )
            raise
    
    async def _find_existing_contact(
        self,
        clinic: Clinic,
        contact_name: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Find existing SuiteCRM contact for clinic."""
        try:
            # Search by email first (most reliable)
            if clinic.email:
                response = await self.client.get_records_by_field(
                    "Contacts", "email1", clinic.email
                )
                if response.get("data"):
                    return response["data"][0]
            
            # Search by phone
            if clinic.phone:
                response = await self.client.get_records_by_field(
                    "Contacts", "phone_work", clinic.phone
                )
                if response.get("data"):
                    return response["data"][0]
            
            # Search by name
            search_name = contact_name or clinic.name
            if search_name:
                response = await self.client.search_records(
                    "Contacts", search_name, max_results=10
                )
                
                for contact in response.get("data", []):
                    attrs = contact.get("attributes", {})
                    full_name = f"{attrs.get('first_name', '')} {attrs.get('last_name', '')}".strip()
                    if full_name.lower() == search_name.lower():
                        return contact
            
            return None
            
        except Exception as e:
            logger.warning(f"Error finding existing contact: {str(e)}")
            return None
    
    # Deduplication
    
    async def find_duplicate_accounts(
        self,
        clinic: Clinic,
        confidence_threshold: float = 0.8
    ) -> List[DeduplicationMatch]:
        """
        Find potential duplicate accounts for clinic.
        
        Args:
            clinic: Clinic to check for duplicates
            confidence_threshold: Minimum confidence for matches
            
        Returns:
            List of potential duplicate matches
        """
        try:
            matches = []
            
            # Email domain matching
            if clinic.email:
                domain = clinic.email.split('@')[1] if '@' in clinic.email else None
                if domain:
                    domain_matches = await self._find_accounts_by_domain(domain)
                    for match in domain_matches:
                        confidence = self._calculate_account_match_confidence(clinic, match)
                        if confidence >= confidence_threshold:
                            matches.append(DeduplicationMatch(
                                record_id=match.get("id"),
                                match_type="email_domain",
                                confidence=confidence,
                                matching_fields=self._get_matching_fields(clinic, match, "account"),
                                record_data=match
                            ))
            
            # Name and location matching
            if clinic.name and clinic.address_city:
                location_matches = await self._find_accounts_by_name_location(
                    clinic.name, clinic.address_city
                )
                for match in location_matches:
                    confidence = self._calculate_account_match_confidence(clinic, match)
                    if confidence >= confidence_threshold:
                        matches.append(DeduplicationMatch(
                            record_id=match.get("id"),
                            match_type="name_location",
                            confidence=confidence,
                            matching_fields=self._get_matching_fields(clinic, match, "account"),
                            record_data=match
                        ))
            
            # Phone matching
            if clinic.phone:
                phone_matches = await self._find_accounts_by_phone(clinic.phone)
                for match in phone_matches:
                    confidence = self._calculate_account_match_confidence(clinic, match)
                    if confidence >= confidence_threshold:
                        matches.append(DeduplicationMatch(
                            record_id=match.get("id"),
                            match_type="phone",
                            confidence=confidence,
                            matching_fields=self._get_matching_fields(clinic, match, "account"),
                            record_data=match
                        ))
            
            # Remove duplicates and sort by confidence
            unique_matches = {match.record_id: match for match in matches}
            sorted_matches = sorted(unique_matches.values(), key=lambda x: x.confidence, reverse=True)
            
            return sorted_matches
            
        except Exception as e:
            logger.error("Failed to find duplicate accounts", error=str(e))
            return []
    
    async def find_duplicate_contacts(
        self,
        clinic: Clinic,
        confidence_threshold: float = 0.8
    ) -> List[DeduplicationMatch]:
        """Find potential duplicate contacts for clinic."""
        try:
            matches = []
            
            # Email matching
            if clinic.email:
                email_matches = await self._find_contacts_by_email(clinic.email)
                for match in email_matches:
                    confidence = self._calculate_contact_match_confidence(clinic, match)
                    if confidence >= confidence_threshold:
                        matches.append(DeduplicationMatch(
                            record_id=match.get("id"),
                            match_type="email",
                            confidence=confidence,
                            matching_fields=self._get_matching_fields(clinic, match, "contact"),
                            record_data=match
                        ))
            
            # Phone matching
            if clinic.phone:
                phone_matches = await self._find_contacts_by_phone(clinic.phone)
                for match in phone_matches:
                    confidence = self._calculate_contact_match_confidence(clinic, match)
                    if confidence >= confidence_threshold:
                        matches.append(DeduplicationMatch(
                            record_id=match.get("id"),
                            match_type="phone",
                            confidence=confidence,
                            matching_fields=self._get_matching_fields(clinic, match, "contact"),
                            record_data=match
                        ))
            
            # Name matching
            if clinic.name:
                name_matches = await self._find_contacts_by_name(clinic.name)
                for match in name_matches:
                    confidence = self._calculate_contact_match_confidence(clinic, match)
                    if confidence >= confidence_threshold:
                        matches.append(DeduplicationMatch(
                            record_id=match.get("id"),
                            match_type="name",
                            confidence=confidence,
                            matching_fields=self._get_matching_fields(clinic, match, "contact"),
                            record_data=match
                        ))
            
            # Remove duplicates and sort by confidence
            unique_matches = {match.record_id: match for match in matches}
            sorted_matches = sorted(unique_matches.values(), key=lambda x: x.confidence, reverse=True)
            
            return sorted_matches
            
        except Exception as e:
            logger.error("Failed to find duplicate contacts", error=str(e))
            return []
    
    # Relationship Management
    
    async def _create_account_contact_relationship(
        self,
        account_id: str,
        contact_id: str
    ) -> bool:
        """Create relationship between account and contact."""
        try:
            # Update contact with account reference
            await self.client.update_record(
                "Contacts",
                contact_id,
                {"account_id": account_id}
            )
            
            # Create explicit relationship if supported
            try:
                await self.client.create_relationship(
                    "Accounts", account_id, "contacts", contact_id
                )
            except Exception:
                # Relationship creation might not be supported or needed
                pass
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to create account-contact relationship: {str(e)}")
            return False
    
    async def get_account_contacts(self, account_id: str) -> List[Dict[str, Any]]:
        """Get all contacts for an account."""
        try:
            response = await self.client.get_records_by_field(
                "Contacts", "account_id", account_id
            )
            return response.get("data", [])
            
        except Exception as e:
            logger.error(f"Failed to get account contacts: {str(e)}")
            return []
    
    async def get_contact_accounts(self, contact_id: str) -> List[Dict[str, Any]]:
        """Get all accounts for a contact."""
        try:
            # Get contact to find account_id
            contact = await self.client.get_record("Contacts", contact_id)
            account_id = contact.get("data", {}).get("attributes", {}).get("account_id")
            
            if account_id:
                account = await self.client.get_record("Accounts", account_id)
                return [account.get("data", {})]
            
            return []
            
        except Exception as e:
            logger.error(f"Failed to get contact accounts: {str(e)}")
            return []
    
    # Private Helper Methods
    
    def _enhance_account_with_healthcare_data(
        self,
        account_data: Dict[str, Any],
        clinic: Clinic
    ) -> None:
        """Enhance account data with healthcare-specific information."""
        # Set industry
        account_data["industry"] = "Healthcare"
        
        # Add healthcare-specific description
        current_description = account_data.get("description", "")
        healthcare_note = "Healthcare facility specializing in medical services."
        
        if current_description:
            account_data["description"] = f"{current_description}\n\n{healthcare_note}"
        else:
            account_data["description"] = healthcare_note
        
        # Set employee count estimate (if available)
        # This could be enhanced with data from clinic size indicators
        account_data["employees"] = "1-25"  # Default for clinics
    
    def _get_title_for_role(self, role: ContactRole) -> str:
        """Get appropriate title for contact role."""
        title_mapping = {
            ContactRole.PRIMARY_CONTACT: "Primary Contact",
            ContactRole.DECISION_MAKER: "Practice Manager",
            ContactRole.INFLUENCER: "Medical Director",
            ContactRole.ADMINISTRATOR: "Office Manager",
            ContactRole.TECHNICAL_CONTACT: "IT Coordinator"
        }
        return title_mapping.get(role, "Healthcare Professional")
    
    async def _create_primary_contact(self, account_id: str, clinic: Clinic) -> None:
        """Create primary contact for account."""
        try:
            await self.create_contact_from_clinic(
                clinic, account_id, role=ContactRole.PRIMARY_CONTACT
            )
        except Exception as e:
            logger.warning(f"Failed to create primary contact: {str(e)}")
    
    async def _create_account_activity(self, account_id: str, clinic: Clinic) -> None:
        """Create initial activity for new account."""
        try:
            activity_data = {
                "name": f"New account created: {clinic.name}",
                "description": f"Account created from ClinicLead integration",
                "activity_type": "Notes",
                "status": "Held",
                "date_due": datetime.utcnow().strftime('%Y-%m-%d'),
                "parent_type": "Accounts",
                "parent_id": account_id
            }
            
            await self.client.create_record("Activities", activity_data)
            
        except Exception as e:
            logger.warning(f"Failed to create account activity: {str(e)}")
    
    async def _create_contact_activity(self, contact_id: str, clinic: Clinic) -> None:
        """Create initial activity for new contact."""
        try:
            activity_data = {
                "name": f"New contact created from {clinic.name}",
                "description": f"Contact created from ClinicLead integration",
                "activity_type": "Notes", 
                "status": "Held",
                "date_due": datetime.utcnow().strftime('%Y-%m-%d'),
                "parent_type": "Contacts",
                "parent_id": contact_id
            }
            
            await self.client.create_record("Activities", activity_data)
            
        except Exception as e:
            logger.warning(f"Failed to create contact activity: {str(e)}")
    
    # Deduplication Helper Methods
    
    def _calculate_account_match_confidence(
        self,
        clinic: Clinic,
        account_data: Dict[str, Any]
    ) -> float:
        """Calculate match confidence between clinic and account."""
        score = 0.0
        total_weight = 0.0
        
        attrs = account_data.get("attributes", {})
        
        # Email domain match (high weight)
        if clinic.email and attrs.get("email1"):
            clinic_domain = clinic.email.split('@')[1] if '@' in clinic.email else ""
            account_domain = attrs["email1"].split('@')[1] if '@' in attrs["email1"] else ""
            if clinic_domain and clinic_domain == account_domain:
                score += 0.4
            total_weight += 0.4
        
        # Name match (high weight)
        if clinic.name and attrs.get("name"):
            if clinic.name.lower() == attrs["name"].lower():
                score += 0.3
            elif clinic.name.lower() in attrs["name"].lower() or attrs["name"].lower() in clinic.name.lower():
                score += 0.15
            total_weight += 0.3
        
        # Phone match (medium weight)
        if clinic.phone and attrs.get("phone_office"):
            if self._normalize_phone_for_comparison(clinic.phone) == self._normalize_phone_for_comparison(attrs["phone_office"]):
                score += 0.2
            total_weight += 0.2
        
        # Address match (medium weight)
        if clinic.address_city and attrs.get("billing_address_city"):
            if clinic.address_city.lower() == attrs["billing_address_city"].lower():
                score += 0.1
            total_weight += 0.1
        
        return score / total_weight if total_weight > 0 else 0.0
    
    def _calculate_contact_match_confidence(
        self,
        clinic: Clinic,
        contact_data: Dict[str, Any]
    ) -> float:
        """Calculate match confidence between clinic and contact."""
        score = 0.0
        total_weight = 0.0
        
        attrs = contact_data.get("attributes", {})
        
        # Email match (high weight)
        if clinic.email and attrs.get("email1"):
            if clinic.email.lower() == attrs["email1"].lower():
                score += 0.4
            total_weight += 0.4
        
        # Phone match (high weight)
        if clinic.phone and attrs.get("phone_work"):
            if self._normalize_phone_for_comparison(clinic.phone) == self._normalize_phone_for_comparison(attrs["phone_work"]):
                score += 0.3
            total_weight += 0.3
        
        # Name match (medium weight)
        if clinic.name:
            contact_name = f"{attrs.get('first_name', '')} {attrs.get('last_name', '')}".strip()
            if clinic.name.lower() == contact_name.lower():
                score += 0.2
            elif clinic.name.lower() in contact_name.lower() or contact_name.lower() in clinic.name.lower():
                score += 0.1
            total_weight += 0.2
        
        # Address match (low weight)
        if clinic.address_city and attrs.get("primary_address_city"):
            if clinic.address_city.lower() == attrs["primary_address_city"].lower():
                score += 0.1
            total_weight += 0.1
        
        return score / total_weight if total_weight > 0 else 0.0
    
    def _normalize_phone_for_comparison(self, phone: str) -> str:
        """Normalize phone number for comparison."""
        import re
        return re.sub(r'\D', '', phone)
    
    def _get_matching_fields(
        self,
        clinic: Clinic,
        record_data: Dict[str, Any],
        record_type: str
    ) -> List[str]:
        """Get list of fields that match between clinic and record."""
        matching_fields = []
        attrs = record_data.get("attributes", {})
        
        if record_type == "account":
            if clinic.email and attrs.get("email1"):
                clinic_domain = clinic.email.split('@')[1] if '@' in clinic.email else ""
                record_domain = attrs["email1"].split('@')[1] if '@' in attrs["email1"] else ""
                if clinic_domain == record_domain:
                    matching_fields.append("email_domain")
            
            if clinic.name and attrs.get("name") and clinic.name.lower() == attrs["name"].lower():
                matching_fields.append("name")
            
            if clinic.phone and attrs.get("phone_office"):
                if self._normalize_phone_for_comparison(clinic.phone) == self._normalize_phone_for_comparison(attrs["phone_office"]):
                    matching_fields.append("phone")
        
        elif record_type == "contact":
            if clinic.email and attrs.get("email1") and clinic.email.lower() == attrs["email1"].lower():
                matching_fields.append("email")
            
            if clinic.phone and attrs.get("phone_work"):
                if self._normalize_phone_for_comparison(clinic.phone) == self._normalize_phone_for_comparison(attrs["phone_work"]):
                    matching_fields.append("phone")
        
        return matching_fields
    
    # Search Helper Methods
    
    async def _find_accounts_by_domain(self, domain: str) -> List[Dict[str, Any]]:
        """Find accounts by email domain."""
        try:
            response = await self.client.search_records("Accounts", domain, max_results=20)
            return response.get("data", [])
        except Exception:
            return []
    
    async def _find_accounts_by_name_location(self, name: str, city: str) -> List[Dict[str, Any]]:
        """Find accounts by name and location."""
        try:
            response = await self.client.search_records("Accounts", f"{name} {city}", max_results=20)
            return response.get("data", [])
        except Exception:
            return []
    
    async def _find_accounts_by_phone(self, phone: str) -> List[Dict[str, Any]]:
        """Find accounts by phone number."""
        try:
            response = await self.client.get_records_by_field("Accounts", "phone_office", phone)
            return response.get("data", [])
        except Exception:
            return []
    
    async def _find_contacts_by_email(self, email: str) -> List[Dict[str, Any]]:
        """Find contacts by email."""
        try:
            response = await self.client.get_records_by_field("Contacts", "email1", email)
            return response.get("data", [])
        except Exception:
            return []
    
    async def _find_contacts_by_phone(self, phone: str) -> List[Dict[str, Any]]:
        """Find contacts by phone."""
        try:
            response = await self.client.get_records_by_field("Contacts", "phone_work", phone)
            return response.get("data", [])
        except Exception:
            return []
    
    async def _find_contacts_by_name(self, name: str) -> List[Dict[str, Any]]:
        """Find contacts by name."""
        try:
            response = await self.client.search_records("Contacts", name, max_results=20)
            return response.get("data", [])
        except Exception:
            return []