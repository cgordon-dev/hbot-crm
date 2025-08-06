"""
HBOT Scoring Engine

Comprehensive scoring system for evaluating HBOT (Hyperbaric Oxygen Therapy)
potential based on medical specialization, treatment keywords, and practice characteristics.
"""

import re
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
from collections import defaultdict
import numpy as np

from app.core.logging import get_logger
from app.nlp.spacy_pipeline import get_medical_pipeline, SpacyMedicalPipeline

logger = get_logger(__name__)


@dataclass
class HBOTScore:
    """Data class for HBOT scoring results."""
    relevance_score: float  # 0.0 to 1.0
    specialty_score: float
    keyword_score: float
    expertise_score: float
    competitive_score: float
    lead_priority: str  # "high", "medium", "low"
    scoring_components: Dict[str, float] = field(default_factory=dict)
    matched_keywords: List[Dict[str, Any]] = field(default_factory=list)
    recommendations: List[str] = field(default_factory=list)
    confidence: float = 0.0


class HBOTScoringEngine:
    """
    Advanced HBOT relevance scoring engine that evaluates medical practices
    for their potential as HBOT service leads.
    """
    
    # Medical specialties with HBOT synergy scores
    SPECIALTY_HBOT_SCORES = {
        # Highest synergy (0.9-1.0)
        "wound care": 1.0,
        "wound care center": 1.0,
        "wound specialist": 0.95,
        "hyperbaric medicine": 1.0,
        "undersea medicine": 0.95,
        "diving medicine": 0.95,
        "burn center": 0.9,
        "burn specialist": 0.9,
        
        # High synergy (0.7-0.9)
        "plastic surgery": 0.85,
        "vascular surgery": 0.85,
        "orthopedic surgery": 0.8,
        "podiatry": 0.8,
        "diabetic foot": 0.85,
        "trauma surgery": 0.75,
        "emergency medicine": 0.7,
        "critical care": 0.75,
        
        # Moderate synergy (0.5-0.7)
        "dermatology": 0.65,
        "infectious disease": 0.65,
        "sports medicine": 0.6,
        "neurology": 0.6,
        "neurosurgery": 0.65,
        "otolaryngology": 0.6,  # For sudden hearing loss
        "radiation oncology": 0.65,  # For radiation injuries
        "general surgery": 0.55,
        
        # Lower synergy (0.3-0.5)
        "internal medicine": 0.4,
        "family medicine": 0.35,
        "cardiology": 0.4,
        "endocrinology": 0.45,  # Diabetes connection
        "rheumatology": 0.35,
        "nephrology": 0.35,
        
        # Low synergy (0.1-0.3)
        "psychiatry": 0.15,
        "radiology": 0.2,
        "pathology": 0.1,
        "anesthesiology": 0.2,
    }
    
    # Treatment keywords indicating HBOT potential
    TREATMENT_KEYWORDS = {
        # Direct HBOT indicators
        "hyperbaric": {"score": 1.0, "category": "direct"},
        "hbot": {"score": 1.0, "category": "direct"},
        "oxygen therapy": {"score": 0.8, "category": "direct"},
        "hbo therapy": {"score": 0.95, "category": "direct"},
        "compression therapy": {"score": 0.6, "category": "related"},
        
        # Wound care terms
        "wound healing": {"score": 0.85, "category": "wound"},
        "chronic wound": {"score": 0.9, "category": "wound"},
        "non-healing wound": {"score": 0.95, "category": "wound"},
        "diabetic ulcer": {"score": 0.9, "category": "wound"},
        "pressure ulcer": {"score": 0.8, "category": "wound"},
        "venous ulcer": {"score": 0.8, "category": "wound"},
        "arterial ulcer": {"score": 0.85, "category": "wound"},
        "wound debridement": {"score": 0.7, "category": "wound"},
        "wound vac": {"score": 0.7, "category": "wound"},
        "negative pressure": {"score": 0.65, "category": "wound"},
        
        # Conditions treated by HBOT
        "osteomyelitis": {"score": 0.85, "category": "condition"},
        "radiation injury": {"score": 0.9, "category": "condition"},
        "radiation necrosis": {"score": 0.95, "category": "condition"},
        "carbon monoxide poisoning": {"score": 0.9, "category": "condition"},
        "decompression sickness": {"score": 0.95, "category": "condition"},
        "gas gangrene": {"score": 0.9, "category": "condition"},
        "necrotizing fasciitis": {"score": 0.85, "category": "condition"},
        "crush injury": {"score": 0.8, "category": "condition"},
        "compartment syndrome": {"score": 0.8, "category": "condition"},
        "sudden hearing loss": {"score": 0.75, "category": "condition"},
        "thermal burn": {"score": 0.75, "category": "condition"},
        "frostbite": {"score": 0.7, "category": "condition"},
        "air embolism": {"score": 0.9, "category": "condition"},
        
        # Related procedures
        "amputation prevention": {"score": 0.85, "category": "procedure"},
        "limb salvage": {"score": 0.9, "category": "procedure"},
        "flap surgery": {"score": 0.7, "category": "procedure"},
        "skin graft": {"score": 0.7, "category": "procedure"},
        "vascular surgery": {"score": 0.65, "category": "procedure"},
        "reconstruction": {"score": 0.6, "category": "procedure"},
    }
    
    # Insurance and payment indicators
    PAYMENT_KEYWORDS = {
        "medicare": 0.8,
        "medicaid": 0.6,
        "insurance accepted": 0.7,
        "insurance coverage": 0.7,
        "cash pay": 0.5,
        "self pay": 0.5,
        "payment plans": 0.6,
        "financing available": 0.6,
    }
    
    def __init__(self, nlp_pipeline: Optional[SpacyMedicalPipeline] = None):
        """
        Initialize the HBOT scoring engine.
        
        Args:
            nlp_pipeline: Optional custom spaCy pipeline instance
        """
        self.nlp_pipeline = nlp_pipeline or get_medical_pipeline()
        self.keyword_patterns = self._compile_keyword_patterns()
    
    def _compile_keyword_patterns(self) -> Dict[str, re.Pattern]:
        """Compile regex patterns for efficient keyword matching."""
        patterns = {}
        
        # Compile treatment keywords
        for keyword in self.TREATMENT_KEYWORDS:
            pattern = re.compile(r'\b' + re.escape(keyword) + r'\b', re.IGNORECASE)
            patterns[keyword] = pattern
        
        # Compile specialty keywords
        for specialty in self.SPECIALTY_HBOT_SCORES:
            pattern = re.compile(r'\b' + re.escape(specialty) + r'\b', re.IGNORECASE)
            patterns[specialty] = pattern
        
        return patterns
    
    def score_text(self, text: str, metadata: Optional[Dict[str, Any]] = None) -> HBOTScore:
        """
        Calculate comprehensive HBOT relevance score for text.
        
        Args:
            text: Text to analyze (practice description, website content, etc.)
            metadata: Optional metadata (specialty, location, etc.)
            
        Returns:
            HBOTScore object with detailed scoring information
        """
        if not text or len(text.strip()) == 0:
            return HBOTScore(
                relevance_score=0.1,
                specialty_score=0.1,
                keyword_score=0.0,
                expertise_score=0.0,
                competitive_score=0.5,
                lead_priority="low",
                confidence=0.1
            )
        
        # Process text through NLP pipeline
        doc = self.nlp_pipeline.process(text)
        
        # Calculate component scores
        keyword_score, matched_keywords = self._calculate_keyword_score(text, doc)
        specialty_score = self._calculate_specialty_score(text, metadata)
        expertise_score = self._calculate_expertise_score(matched_keywords, doc)
        competitive_score = self._calculate_competitive_score(matched_keywords, metadata)
        
        # Calculate weighted composite score
        scoring_components = {
            "keyword_score": keyword_score,
            "specialty_score": specialty_score,
            "expertise_score": expertise_score,
            "competitive_score": competitive_score,
            "nlp_hbot_score": doc._.hbot_score
        }
        
        # Weighted combination
        weights = {
            "keyword_score": 0.35,
            "specialty_score": 0.25,
            "expertise_score": 0.20,
            "competitive_score": 0.10,
            "nlp_hbot_score": 0.10
        }
        
        relevance_score = sum(
            scoring_components[component] * weights[component]
            for component in weights
        )
        
        # Determine lead priority
        if relevance_score >= 0.8:
            lead_priority = "high"
        elif relevance_score >= 0.6:
            lead_priority = "medium"
        else:
            lead_priority = "low"
        
        # Calculate confidence based on evidence quantity
        confidence = self._calculate_confidence(matched_keywords, doc)
        
        # Generate recommendations
        recommendations = self._generate_recommendations(
            relevance_score, scoring_components, matched_keywords
        )
        
        return HBOTScore(
            relevance_score=round(relevance_score, 3),
            specialty_score=round(specialty_score, 3),
            keyword_score=round(keyword_score, 3),
            expertise_score=round(expertise_score, 3),
            competitive_score=round(competitive_score, 3),
            lead_priority=lead_priority,
            scoring_components=scoring_components,
            matched_keywords=matched_keywords,
            recommendations=recommendations,
            confidence=round(confidence, 3)
        )
    
    def _calculate_keyword_score(
        self, text: str, doc: Any
    ) -> Tuple[float, List[Dict[str, Any]]]:
        """Calculate score based on HBOT-related keywords."""
        matched_keywords = []
        keyword_scores = []
        
        # Check treatment keywords
        for keyword, info in self.TREATMENT_KEYWORDS.items():
            if self.keyword_patterns[keyword].search(text):
                matched_keywords.append({
                    "keyword": keyword,
                    "score": info["score"],
                    "category": info["category"],
                    "count": len(self.keyword_patterns[keyword].findall(text))
                })
                keyword_scores.append(info["score"])
        
        # Add NLP-detected keywords
        for kw in doc._.treatment_keywords:
            if kw["normalized"] not in [m["keyword"] for m in matched_keywords]:
                matched_keywords.append({
                    "keyword": kw["text"],
                    "score": kw["score"],
                    "category": "nlp_detected",
                    "count": 1
                })
                keyword_scores.append(kw["score"])
        
        if not keyword_scores:
            return 0.0, matched_keywords
        
        # Calculate weighted average with bonus for multiple keywords
        base_score = np.mean(keyword_scores)
        keyword_diversity_bonus = min(0.2, len(matched_keywords) * 0.02)
        
        final_score = min(1.0, base_score + keyword_diversity_bonus)
        
        return final_score, matched_keywords
    
    def _calculate_specialty_score(
        self, text: str, metadata: Optional[Dict[str, Any]]
    ) -> float:
        """Calculate score based on medical specialty."""
        specialty_scores = []
        
        # Check metadata for specialty
        if metadata and "specialty" in metadata:
            specialty = metadata["specialty"].lower()
            if specialty in self.SPECIALTY_HBOT_SCORES:
                specialty_scores.append(self.SPECIALTY_HBOT_SCORES[specialty])
        
        # Check text for specialty mentions
        for specialty, score in self.SPECIALTY_HBOT_SCORES.items():
            if self.keyword_patterns[specialty].search(text):
                specialty_scores.append(score)
        
        if not specialty_scores:
            # Default score based on general medical practice
            return 0.3
        
        # Return highest specialty score found
        return max(specialty_scores)
    
    def _calculate_expertise_score(
        self, matched_keywords: List[Dict[str, Any]], doc: Any
    ) -> float:
        """Calculate expertise score based on depth of HBOT knowledge."""
        if not matched_keywords:
            return 0.0
        
        # Factors for expertise scoring
        direct_hbot_mentions = sum(
            1 for kw in matched_keywords 
            if kw["category"] == "direct"
        )
        
        condition_mentions = sum(
            1 for kw in matched_keywords 
            if kw["category"] == "condition"
        )
        
        procedure_mentions = sum(
            1 for kw in matched_keywords 
            if kw["category"] == "procedure"
        )
        
        # Calculate expertise indicators
        has_direct_hbot = direct_hbot_mentions > 0
        multiple_conditions = condition_mentions >= 2
        has_procedures = procedure_mentions > 0
        high_keyword_density = len(matched_keywords) >= 5
        
        # Score calculation
        expertise_score = 0.0
        
        if has_direct_hbot:
            expertise_score += 0.4
        
        if multiple_conditions:
            expertise_score += 0.3
        elif condition_mentions > 0:
            expertise_score += 0.15
        
        if has_procedures:
            expertise_score += 0.2
        
        if high_keyword_density:
            expertise_score += 0.1
        
        return min(1.0, expertise_score)
    
    def _calculate_competitive_score(
        self, matched_keywords: List[Dict[str, Any]], metadata: Optional[Dict[str, Any]]
    ) -> float:
        """Calculate competitive advantage score."""
        # Base competitive score
        competitive_score = 0.5
        
        # Boost for direct HBOT mentions (less competition)
        direct_mentions = sum(
            1 for kw in matched_keywords 
            if kw["category"] == "direct"
        )
        
        if direct_mentions > 0:
            competitive_score += 0.3
        
        # Boost for specialized conditions
        specialized_conditions = sum(
            1 for kw in matched_keywords 
            if kw["category"] == "condition" and kw["score"] >= 0.85
        )
        
        if specialized_conditions > 0:
            competitive_score += 0.2 * min(1, specialized_conditions / 3)
        
        # Consider market factors from metadata
        if metadata:
            if metadata.get("competitors_count", 0) < 3:
                competitive_score += 0.1
            elif metadata.get("competitors_count", 0) > 10:
                competitive_score -= 0.1
        
        return max(0.0, min(1.0, competitive_score))
    
    def _calculate_confidence(
        self, matched_keywords: List[Dict[str, Any]], doc: Any
    ) -> float:
        """Calculate confidence in the scoring based on evidence."""
        # Factors affecting confidence
        keyword_count = len(matched_keywords)
        text_length = len(doc)
        has_medical_entities = bool(doc._.medical_entities)
        
        # Base confidence on evidence quantity
        if keyword_count == 0:
            return 0.1
        elif keyword_count == 1:
            base_confidence = 0.4
        elif keyword_count <= 3:
            base_confidence = 0.6
        elif keyword_count <= 5:
            base_confidence = 0.8
        else:
            base_confidence = 0.9
        
        # Adjust for text length (too short = less confident)
        if text_length < 50:
            base_confidence *= 0.7
        elif text_length < 100:
            base_confidence *= 0.85
        
        # Boost for medical entities
        if has_medical_entities:
            base_confidence = min(1.0, base_confidence + 0.1)
        
        return base_confidence
    
    def _generate_recommendations(
        self,
        relevance_score: float,
        scoring_components: Dict[str, float],
        matched_keywords: List[Dict[str, Any]]
    ) -> List[str]:
        """Generate actionable recommendations based on scoring."""
        recommendations = []
        
        # High priority recommendations
        if relevance_score >= 0.8:
            recommendations.append("IMMEDIATE CONTACT: High HBOT potential with strong indicators")
            recommendations.append("Prepare comprehensive HBOT partnership proposal")
            recommendations.append("Research their current wound care protocols")
        
        # Medium priority recommendations
        elif relevance_score >= 0.6:
            recommendations.append("PRIORITY OUTREACH: Good HBOT potential identified")
            recommendations.append("Focus on specific HBOT applications for their specialty")
            
            # Specific recommendations based on components
            if scoring_components["specialty_score"] > 0.7:
                recommendations.append("Emphasize specialty-specific HBOT benefits")
            
            if scoring_components["keyword_score"] > 0.7:
                recommendations.append("Reference their existing treatment areas in outreach")
        
        # Lower priority recommendations
        else:
            recommendations.append("NURTURE LEAD: Limited immediate HBOT indicators")
            recommendations.append("Add to educational campaign about HBOT benefits")
            
            # Improvement suggestions
            if scoring_components["specialty_score"] < 0.5:
                recommendations.append("Consider if specialty alignment can be improved")
            
            if not matched_keywords:
                recommendations.append("No direct HBOT indicators found - needs education")
        
        # Competitive recommendations
        if scoring_components.get("competitive_score", 0) > 0.7:
            recommendations.append("Low competition detected - favorable market position")
        
        return recommendations
    
    def score_batch(
        self, texts: List[str], metadata_list: Optional[List[Dict[str, Any]]] = None
    ) -> List[HBOTScore]:
        """
        Score multiple texts in batch for efficiency.
        
        Args:
            texts: List of texts to score
            metadata_list: Optional list of metadata dicts
            
        Returns:
            List of HBOTScore objects
        """
        if metadata_list is None:
            metadata_list = [None] * len(texts)
        
        scores = []
        for text, metadata in zip(texts, metadata_list):
            score = self.score_text(text, metadata)
            scores.append(score)
        
        return scores
    
    def get_top_indicators(
        self, score_result: HBOTScore, top_n: int = 5
    ) -> List[Dict[str, Any]]:
        """
        Get the top HBOT indicators from a scoring result.
        
        Args:
            score_result: HBOTScore object
            top_n: Number of top indicators to return
            
        Returns:
            List of top indicators with details
        """
        # Sort keywords by score
        sorted_keywords = sorted(
            score_result.matched_keywords,
            key=lambda x: x["score"],
            reverse=True
        )
        
        return sorted_keywords[:top_n]