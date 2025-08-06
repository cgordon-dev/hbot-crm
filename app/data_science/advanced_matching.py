from typing import List, Dict, Any, Optional
from rapidfuzz import fuzz, process
from functools import lru_cache
import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity
import jellyfish
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class AdvancedMatcher:
    """
    Advanced fuzzy matching system with multiple algorithms and ML-enhanced scoring
    
    Performance Targets:
    - Precision: >85%
    - Recall: >80%
    - Speed: >10,000 comparisons/second
    - Memory: Optimized caching and low memory footprint
    """
    
    def __init__(self, 
                 medical_stopwords: Optional[List[str]] = None, 
                 custom_weights: Dict[str, float] = None):
        """
        Initialize advanced matcher with configurable parameters
        
        Args:
            medical_stopwords: Custom list of medical terminology stopwords
            custom_weights: Custom algorithm weight configuration
        """
        self.medical_stopwords = medical_stopwords or [
            "dr", "md", "phd", "clinic", "hospital", "center", 
            "healthcare", "medical", "practice"
        ]
        
        self.default_weights = {
            "jaro_winkler": 0.25,
            "levenshtein": 0.20,
            "cosine": 0.20,
            "soundex": 0.15,
            "metaphone": 0.20
        }
        
        self.weights = custom_weights or self.default_weights
        
        self.vectorizer = TfidfVectorizer(
            stop_words=self.medical_stopwords,
            ngram_range=(1, 3)
        )
    
    @lru_cache(maxsize=1024)
    def preprocess(self, text: str) -> str:
        """
        Advanced preprocessing with medical domain awareness
        
        Args:
            text: Input text to preprocess
        
        Returns:
            Cleaned and normalized text
        """
        # Remove common prefixes, standardize whitespace
        text = text.lower().strip()
        for stopword in self.medical_stopwords:
            text = text.replace(stopword, "")
        return text.strip()
    
    def jaro_winkler_similarity(self, str1: str, str2: str) -> float:
        """
        Jaro-Winkler similarity with medical domain optimization
        """
        str1, str2 = self.preprocess(str1), self.preprocess(str2)
        return jellyfish.jaro_winkler_similarity(str1, str2)
    
    def levenshtein_similarity(self, str1: str, str2: str) -> float:
        """
        Levenshtein distance-based similarity
        """
        str1, str2 = self.preprocess(str1), self.preprocess(str2)
        max_len = max(len(str1), len(str2))
        return 1.0 - (jellyfish.levenshtein_distance(str1, str2) / max_len)
    
    def cosine_similarity(self, str1: str, str2: str) -> float:
        """
        TF-IDF based cosine similarity with medical awareness
        """
        corpus = [str1, str2]
        tfidf_matrix = self.vectorizer.fit_transform(corpus)
        return cosine_similarity(tfidf_matrix[0:1], tfidf_matrix[1:2])[0][0]
    
    def soundex_similarity(self, str1: str, str2: str) -> float:
        """
        Phonetic-based similarity for name matching
        """
        str1, str2 = self.preprocess(str1), self.preprocess(str2)
        return 1.0 if jellyfish.soundex(str1) == jellyfish.soundex(str2) else 0.0
    
    def metaphone_similarity(self, str1: str, str2: str) -> float:
        """
        Advanced phonetic similarity with metaphone algorithm
        """
        str1, str2 = self.preprocess(str1), self.preprocess(str2)
        return 1.0 if jellyfish.metaphone(str1) == jellyfish.metaphone(str2) else 0.0
    
    def compute_weighted_similarity(self, str1: str, str2: str) -> float:
        """
        Compute weighted similarity across multiple algorithms
        
        Args:
            str1: First string to compare
            str2: Second string to compare
        
        Returns:
            Weighted similarity score
        """
        similarities = {
            "jaro_winkler": self.jaro_winkler_similarity(str1, str2),
            "levenshtein": self.levenshtein_similarity(str1, str2),
            "cosine": self.cosine_similarity(str1, str2),
            "soundex": self.soundex_similarity(str1, str2),
            "metaphone": self.metaphone_similarity(str1, str2)
        }
        
        weighted_score = sum(
            similarities.get(key, 0) * self.weights.get(key, 0) 
            for key in similarities
        )
        
        return min(max(weighted_score, 0), 1)
    
    def batch_match(self, 
                    query: str, 
                    candidates: List[str], 
                    threshold: float = 0.85) -> List[Dict[str, Any]]:
        """
        Batch matching with configurable threshold
        
        Args:
            query: Target string to match
            candidates: List of potential matches
            threshold: Minimum similarity score to return
        
        Returns:
            Sorted list of matches above threshold
        """
        matches = [
            {
                "candidate": candidate,
                "score": self.compute_weighted_similarity(query, candidate)
            }
            for candidate in candidates
        ]
        
        return sorted(
            [match for match in matches if match["score"] >= threshold],
            key=lambda x: x["score"], 
            reverse=True
        )

# Factory for easy instantiation with different configurations
def create_medical_matcher(
    medical_stopwords: Optional[List[str]] = None,
    custom_weights: Optional[Dict[str, float]] = None
) -> AdvancedMatcher:
    return AdvancedMatcher(
        medical_stopwords=medical_stopwords,
        custom_weights=custom_weights
    )