"""
Entity Resolution System for ClinicLead CRM

Advanced duplicate detection and record linkage module
with configurable similarity algorithms and blocking strategies.

Key Features:
- Fuzzy matching for clinics and providers
- Weighted similarity scoring
- Blocking strategies for performance
- Duplicate detection with confidence scoring
"""

from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass, field
from functools import lru_cache

import numpy as np
from fuzzywuzzy import fuzz
from geopy.distance import geodesic

@dataclass
class EntityCandidate:
    """
    Representation of a potential entity for comparison.
    
    Supports advanced similarity matching and record linkage.
    """
    id: str
    name: str
    address: str
    city: str
    state: str
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    
    similarity_features: Dict[str, float] = field(default_factory=dict)
    
    def calculate_similarity(self, other: 'EntityCandidate') -> float:
        """
        Calculate comprehensive similarity score between two entities.
        
        Uses weighted approach across multiple dimensions:
        - Name similarity
        - Address similarity
        - Geographic proximity
        
        Args:
            other: Another EntityCandidate to compare
        
        Returns:
            Comprehensive similarity score (0-1)
        """
        name_similarity = self._name_similarity(other)
        address_similarity = self._address_similarity(other)
        geo_similarity = self._geographic_similarity(other)
        
        # Weighted similarity calculation
        weights = {
            'name': 0.4,
            'address': 0.3,
            'geo': 0.3
        }
        
        similarity_score = (
            weights['name'] * name_similarity +
            weights['address'] * address_similarity +
            weights['geo'] * geo_similarity
        )
        
        return similarity_score
    
    def _name_similarity(self, other: 'EntityCandidate') -> float:
        """Fuzzy name matching using Jaro-Winkler and Levenshtein."""
        name_similarity = fuzz.token_sort_ratio(self.name, other.name) / 100.0
        return name_similarity
    
    def _address_similarity(self, other: 'EntityCandidate') -> float:
        """Compute address similarity using token-based matching."""
        address_similarity = fuzz.token_sort_ratio(self.address, other.address) / 100.0
        return address_similarity
    
    def _geographic_similarity(self, other: 'EntityCandidate') -> float:
        """
        Calculate geographic proximity similarity.
        
        Uses Haversine distance with exponential decay.
        """
        if not (self.latitude and self.longitude and 
                other.latitude and other.longitude):
            return 0.0
        
        distance = geodesic(
            (self.latitude, self.longitude), 
            (other.latitude, other.longitude)
        ).kilometers
        
        # Exponential decay similarity
        # Closer entities have higher similarity
        max_distance = 10.0  # kilometers
        similarity = np.exp(-distance / max_distance)
        
        return similarity

class EntityResolver:
    """
    Advanced entity resolution system with configurable matching strategies.
    """
    
    def __init__(
        self, 
        similarity_threshold: float = 0.8, 
        max_candidates: int = 10
    ):
        """
        Initialize EntityResolver with configurable parameters.
        
        Args:
            similarity_threshold: Minimum similarity to consider a match
            max_candidates: Maximum number of candidate matches per entity
        """
        self.similarity_threshold = similarity_threshold
        self.max_candidates = max_candidates
    
    @lru_cache(maxsize=1000)
    def find_duplicates(
        self, 
        entities: List[EntityCandidate]
    ) -> List[Tuple[EntityCandidate, List[EntityCandidate]]]:
        """
        Find potential duplicate entities using blocking and similarity matching.
        
        Implements blocking strategies to reduce computational complexity.
        
        Args:
            entities: List of entities to check for duplicates
        
        Returns:
            List of (primary_entity, duplicate_candidates) tuples
        """
        # State-based blocking to reduce comparison complexity
        state_blocks = {}
        for entity in entities:
            state_blocks.setdefault(entity.state, []).append(entity)
        
        duplicates = []
        
        for state, block_entities in state_blocks.items():
            for i, primary_entity in enumerate(block_entities):
                candidates = []
                
                for j, candidate in enumerate(block_entities[i+1:], start=i+1):
                    similarity = primary_entity.calculate_similarity(candidate)
                    
                    if similarity >= self.similarity_threshold:
                        candidates.append(candidate)
                    
                    if len(candidates) >= self.max_candidates:
                        break
                
                if candidates:
                    duplicates.append((primary_entity, candidates))
        
        return duplicates
    
    def batch_resolve(
        self, 
        entities: List[EntityCandidate]
    ) -> Dict[str, List[str]]:
        """
        Batch entity resolution with efficient duplicate mapping.
        
        Args:
            entities: List of entities to resolve
        
        Returns:
            Dictionary mapping primary entity IDs to duplicate IDs
        """
        duplicate_map = {}
        duplicates = self.find_duplicates(entities)
        
        for primary_entity, candidate_duplicates in duplicates:
            duplicate_ids = [dup.id for dup in candidate_duplicates]
            duplicate_map[primary_entity.id] = duplicate_ids
        
        return duplicate_map