"""
Similarity Algorithms Library for ClinicLead CRM

Comprehensive suite of similarity calculation techniques
for string matching, phonetic comparison, and geographic analysis.

Key Features:
- Multiple string similarity algorithms
- Phonetic matching
- Geographic distance calculations
"""

import math
from typing import List, Union

import numpy as np
from Levenshtein import distance as levenshtein_distance
from scipy.spatial.distance import cosine as cosine_distance

class SimilarityCalculator:
    """
    Advanced similarity calculation tools with multiple algorithms.
    """
    
    @staticmethod
    def levenshtein(s1: str, s2: str) -> float:
        """
        Calculate Levenshtein distance-based string similarity.
        
        Args:
            s1: First string
            s2: Second string
        
        Returns:
            Similarity score (0-1)
        """
        max_len = max(len(s1), len(s2))
        if max_len == 0:
            return 1.0
        
        return 1.0 - (levenshtein_distance(s1, s2) / max_len)
    
    @staticmethod
    def jaro_winkler(s1: str, s2: str) -> float:
        """
        Jaro-Winkler similarity with improved prefix matching.
        
        Args:
            s1: First string
            s2: Second string
        
        Returns:
            Similarity score (0-1)
        """
        # Adjust sensitivity for name-like strings
        prefix_scale = 0.1
        
        # Basic Jaro implementation
        m = sum(1 for x, y in zip(s1, s2) if x == y)
        t = sum(1 for x, y in zip(s1, s2) if x != y) // 2
        
        # Length scaling
        jaro = (m / len(s1) + m / len(s2) + (m - t) / m) / 3
        
        # Prefix (Winkler) adjustment
        prefix_length = min(4, min(len(s1), len(s2)))
        prefix_match = sum(1 for x, y in zip(s1[:prefix_length], s2[:prefix_length]) if x == y)
        
        return jaro + prefix_scale * prefix_match * (1 - jaro)
    
    @staticmethod
    def soundex(s: str) -> str:
        """
        Generate Soundex code for phonetic matching.
        
        Args:
            s: Input string (typically a name)
        
        Returns:
            Soundex encoding
        """
        # Standardize input
        s = s.upper()
        
        # Remove non-alphabetic characters
        s = ''.join(c for c in s if c.isalpha())
        
        if not s:
            return ''
        
        # Keep first letter
        soundex = s[0]
        
        # Encoding rules
        code_map = {
            'BFPV': '1',
            'CGJKQSXZ': '2',
            'DT': '3',
            'L': '4',
            'MN': '5',
            'R': '6'
        }
        
        # Generate numeric encoding
        for char in s[1:]:
            for key, val in code_map.items():
                if char in key:
                    code = val
                    if code != soundex[-1]:
                        soundex += code
                    break
        
        # Pad or truncate to 4 characters
        return (soundex + '000')[:4]
    
    @staticmethod
    def cosine_similarity(v1: List[float], v2: List[float]) -> float:
        """
        Compute cosine similarity between two vectors.
        
        Args:
            v1: First vector
            v2: Second vector
        
        Returns:
            Cosine similarity score (0-1)
        """
        # Convert to numpy arrays and handle potential length mismatches
        v1 = np.array(v1)
        v2 = np.array(v2)
        
        # Ensure vectors are same length by zero-padding
        max_len = max(len(v1), len(v2))
        v1 = np.pad(v1, (0, max_len - len(v1)), mode='constant')
        v2 = np.pad(v2, (0, max_len - len(v2)), mode='constant')
        
        # Compute cosine similarity
        return 1.0 - cosine_distance(v1, v2)
    
    @staticmethod
    def haversine_distance(
        lat1: float, 
        lon1: float, 
        lat2: float, 
        lon2: float
    ) -> float:
        """
        Calculate geographic distance using Haversine formula.
        
        Args:
            lat1: Latitude of first point
            lon1: Longitude of first point
            lat2: Latitude of second point
            lon2: Longitude of second point
        
        Returns:
            Distance in kilometers
        """
        # Earth's radius in kilometers
        R = 6371.0
        
        # Convert latitude and longitude to radians
        lat1, lon1, lat2, lon2 = map(math.radians, [lat1, lon1, lat2, lon2])
        
        # Haversine formula
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        
        a = (
            math.sin(dlat/2)**2 + 
            math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
        )
        
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
        
        return R * c
    
    @classmethod
    def geographic_similarity(
        cls, 
        lat1: float, 
        lon1: float, 
        lat2: float, 
        lon2: float, 
        max_distance: float = 10.0
    ) -> float:
        """
        Convert geographic distance to similarity score.
        
        Args:
            lat1: Latitude of first point
            lon1: Longitude of first point
            lat2: Latitude of second point
            lon2: Longitude of second point
            max_distance: Maximum distance for similarity calculation
        
        Returns:
            Similarity score (0-1) based on exponential decay
        """
        distance = cls.haversine_distance(lat1, lon1, lat2, lon2)
        return math.exp(-distance / max_distance)