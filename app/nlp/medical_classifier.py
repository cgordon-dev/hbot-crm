"""
Medical Text Classifier

Advanced classification system for medical texts including specialization
categorization, treatment area classification, and healthcare provider type identification.
"""

import re
from typing import Dict, List, Optional, Any, Tuple, Set
from dataclasses import dataclass, field
from collections import defaultdict, Counter
import numpy as np

from app.core.logging import get_logger
from app.nlp.spacy_pipeline import get_medical_pipeline, SpacyMedicalPipeline

logger = get_logger(__name__)


@dataclass
class ClassificationResult:
    """Result of medical text classification."""
    primary_specialty: str
    specialty_confidence: float
    secondary_specialties: List[Tuple[str, float]] = field(default_factory=list)
    treatment_areas: List[str] = field(default_factory=list)
    conditions: List[str] = field(default_factory=list)
    procedures: List[str] = field(default_factory=list)
    provider_type: str = "unknown"
    insurance_accepted: List[str] = field(default_factory=list)
    payment_methods: List[str] = field(default_factory=list)
    medical_terms: Dict[str, List[str]] = field(default_factory=dict)
    confidence_scores: Dict[str, float] = field(default_factory=dict)


class MedicalTextClassifier:
    """
    Comprehensive medical text classifier for healthcare provider analysis.
    """
    
    # Medical specialty taxonomy with hierarchical structure
    MEDICAL_SPECIALTIES = {
        # Primary Care
        "family_medicine": {
            "keywords": ["family medicine", "family practice", "family physician", "primary care"],
            "parent": "primary_care",
            "hbot_relevance": 0.35
        },
        "internal_medicine": {
            "keywords": ["internal medicine", "internist", "general medicine"],
            "parent": "primary_care",
            "hbot_relevance": 0.35
        },
        "pediatrics": {
            "keywords": ["pediatrics", "pediatrician", "child health", "adolescent medicine"],
            "parent": "primary_care",
            "hbot_relevance": 0.4
        },
        
        # Surgical Specialties
        "general_surgery": {
            "keywords": ["general surgery", "surgeon", "surgical"],
            "parent": "surgery",
            "hbot_relevance": 0.55
        },
        "orthopedic_surgery": {
            "keywords": ["orthopedic", "orthopaedic", "bone", "joint", "spine"],
            "parent": "surgery",
            "hbot_relevance": 0.8
        },
        "plastic_surgery": {
            "keywords": ["plastic surgery", "reconstructive", "cosmetic surgery"],
            "parent": "surgery",
            "hbot_relevance": 0.85
        },
        "vascular_surgery": {
            "keywords": ["vascular surgery", "vascular surgeon", "blood vessel"],
            "parent": "surgery",
            "hbot_relevance": 0.85
        },
        "neurosurgery": {
            "keywords": ["neurosurgery", "neurosurgeon", "brain surgery", "spine surgery"],
            "parent": "surgery",
            "hbot_relevance": 0.65
        },
        
        # Wound Care & Related
        "wound_care": {
            "keywords": ["wound care", "wound healing", "wound center", "wound specialist"],
            "parent": "specialized_care",
            "hbot_relevance": 1.0
        },
        "burn_care": {
            "keywords": ["burn center", "burn unit", "burn specialist", "burn treatment"],
            "parent": "specialized_care",
            "hbot_relevance": 0.9
        },
        "hyperbaric_medicine": {
            "keywords": ["hyperbaric", "hbot", "hyperbaric oxygen", "undersea medicine"],
            "parent": "specialized_care",
            "hbot_relevance": 1.0
        },
        
        # Medical Specialties
        "cardiology": {
            "keywords": ["cardiology", "cardiologist", "heart", "cardiac"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.4
        },
        "dermatology": {
            "keywords": ["dermatology", "dermatologist", "skin", "dermatologic"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.65
        },
        "endocrinology": {
            "keywords": ["endocrinology", "endocrinologist", "diabetes", "hormone"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.45
        },
        "gastroenterology": {
            "keywords": ["gastroenterology", "gi", "digestive", "gastro"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.3
        },
        "infectious_disease": {
            "keywords": ["infectious disease", "infection specialist", "infectious"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.65
        },
        "nephrology": {
            "keywords": ["nephrology", "nephrologist", "kidney", "renal"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.35
        },
        "neurology": {
            "keywords": ["neurology", "neurologist", "neurological", "brain", "nerve"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.6
        },
        "oncology": {
            "keywords": ["oncology", "oncologist", "cancer", "tumor", "chemotherapy"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.5
        },
        "pulmonology": {
            "keywords": ["pulmonology", "pulmonologist", "lung", "respiratory"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.4
        },
        "rheumatology": {
            "keywords": ["rheumatology", "rheumatologist", "arthritis", "joint disease"],
            "parent": "medical_specialty",
            "hbot_relevance": 0.35
        },
        
        # Other Specialties
        "emergency_medicine": {
            "keywords": ["emergency", "er", "emergency room", "urgent care", "emergency medicine"],
            "parent": "acute_care",
            "hbot_relevance": 0.6
        },
        "sports_medicine": {
            "keywords": ["sports medicine", "sports injury", "athletic"],
            "parent": "specialized_care",
            "hbot_relevance": 0.6
        },
        "pain_management": {
            "keywords": ["pain management", "pain clinic", "pain specialist"],
            "parent": "specialized_care",
            "hbot_relevance": 0.5
        },
        "podiatry": {
            "keywords": ["podiatry", "podiatrist", "foot", "ankle", "diabetic foot"],
            "parent": "specialized_care",
            "hbot_relevance": 0.8
        },
        "physical_medicine": {
            "keywords": ["physical medicine", "rehabilitation", "pm&r", "physiatry"],
            "parent": "rehabilitation",
            "hbot_relevance": 0.5
        }
    }
    
    # Treatment area classifications
    TREATMENT_AREAS = {
        "wound_healing": [
            "wound care", "wound healing", "chronic wound", "diabetic ulcer",
            "pressure sore", "venous ulcer", "arterial ulcer", "non-healing wound"
        ],
        "diabetes_care": [
            "diabetes", "diabetic", "insulin", "glucose", "endocrine",
            "diabetic foot", "neuropathy"
        ],
        "vascular_care": [
            "vascular", "circulation", "arterial", "venous", "blood flow",
            "peripheral artery disease", "pad"
        ],
        "surgical_care": [
            "surgery", "surgical", "operation", "procedure", "pre-op", "post-op"
        ],
        "emergency_trauma": [
            "emergency", "trauma", "acute", "urgent", "critical care"
        ],
        "rehabilitation": [
            "rehabilitation", "physical therapy", "occupational therapy",
            "recovery", "restoration"
        ],
        "pain_management": [
            "pain management", "chronic pain", "pain relief", "analgesia"
        ],
        "infection_control": [
            "infection", "antibiotic", "antimicrobial", "sepsis", "osteomyelitis"
        ]
    }
    
    # Medical conditions relevant to HBOT
    HBOT_CONDITIONS = {
        "approved_indications": [
            "decompression sickness", "air embolism", "gas embolism",
            "carbon monoxide poisoning", "gas gangrene", "necrotizing fasciitis",
            "osteomyelitis", "delayed radiation injury", "compromised flap",
            "acute thermal burn", "severe anemia", "intracranial abscess",
            "arterial insufficiency", "crush injury", "compartment syndrome",
            "sudden hearing loss"
        ],
        "common_uses": [
            "diabetic foot ulcer", "non-healing wound", "chronic wound",
            "radiation necrosis", "bone infection", "wound infection",
            "pressure ulcer", "venous stasis ulcer", "arterial ulcer"
        ]
    }
    
    # Provider type indicators
    PROVIDER_TYPES = {
        "hospital": ["hospital", "medical center", "health system", "inpatient"],
        "clinic": ["clinic", "outpatient", "ambulatory", "health center"],
        "private_practice": ["private practice", "office", "solo practice"],
        "group_practice": ["group practice", "medical group", "associates", "partners"],
        "specialty_center": ["center", "institute", "specialized", "dedicated"],
        "urgent_care": ["urgent care", "walk-in", "immediate care"],
        "academic": ["university", "teaching", "academic", "medical school"]
    }
    
    # Insurance and payment patterns
    INSURANCE_PATTERNS = {
        "medicare": ["medicare", "cms", "medicare advantage"],
        "medicaid": ["medicaid", "state insurance"],
        "private": ["blue cross", "aetna", "cigna", "united", "humana", "anthem"],
        "tricare": ["tricare", "military insurance", "va"],
        "workers_comp": ["workers compensation", "work comp", "occupational"]
    }
    
    PAYMENT_PATTERNS = {
        "insurance": ["insurance accepted", "in-network", "covered", "insurance plans"],
        "cash": ["cash", "self-pay", "private pay"],
        "payment_plans": ["payment plans", "financing", "care credit"],
        "sliding_scale": ["sliding scale", "income-based", "financial assistance"]
    }
    
    def __init__(self, nlp_pipeline: Optional[SpacyMedicalPipeline] = None):
        """
        Initialize the medical text classifier.
        
        Args:
            nlp_pipeline: Optional custom spaCy pipeline instance
        """
        self.nlp_pipeline = nlp_pipeline or get_medical_pipeline()
        self._compile_patterns()
        logger.info("Medical text classifier initialized")
    
    def _compile_patterns(self):
        """Compile regex patterns for efficient matching."""
        self.specialty_patterns = {}
        for specialty, info in self.MEDICAL_SPECIALTIES.items():
            keywords = info["keywords"]
            pattern = r'\b(?:' + '|'.join(re.escape(kw) for kw in keywords) + r')\b'
            self.specialty_patterns[specialty] = re.compile(pattern, re.IGNORECASE)
        
        self.treatment_patterns = {}
        for area, keywords in self.TREATMENT_AREAS.items():
            pattern = r'\b(?:' + '|'.join(re.escape(kw) for kw in keywords) + r')\b'
            self.treatment_patterns[area] = re.compile(pattern, re.IGNORECASE)
        
        self.provider_patterns = {}
        for ptype, keywords in self.PROVIDER_TYPES.items():
            pattern = r'\b(?:' + '|'.join(re.escape(kw) for kw in keywords) + r')\b'
            self.provider_patterns[ptype] = re.compile(pattern, re.IGNORECASE)
    
    def classify_text(
        self, text: str, metadata: Optional[Dict[str, Any]] = None
    ) -> ClassificationResult:
        """
        Classify medical text to extract specialties, conditions, and other attributes.
        
        Args:
            text: Medical text to classify
            metadata: Optional metadata (title, specialty codes, etc.)
            
        Returns:
            ClassificationResult with comprehensive classification
        """
        if not text or len(text.strip()) == 0:
            return ClassificationResult(
                primary_specialty="unknown",
                specialty_confidence=0.0,
                provider_type="unknown"
            )
        
        # Process text through NLP pipeline
        doc = self.nlp_pipeline.process(text)
        
        # Extract medical entities
        medical_entities = doc._.medical_entities
        
        # Classify specialties
        specialty_scores = self._classify_specialties(text, metadata)
        primary_specialty, specialty_confidence, secondary_specialties = \
            self._determine_primary_specialty(specialty_scores)
        
        # Extract treatment areas
        treatment_areas = self._extract_treatment_areas(text)
        
        # Extract conditions and procedures
        conditions = self._extract_conditions(text, medical_entities)
        procedures = self._extract_procedures(text, medical_entities)
        
        # Determine provider type
        provider_type = self._classify_provider_type(text, metadata)
        
        # Extract insurance and payment information
        insurance_accepted = self._extract_insurance(text)
        payment_methods = self._extract_payment_methods(text)
        
        # Compile medical terms
        medical_terms = self._compile_medical_terms(
            medical_entities, conditions, procedures
        )
        
        # Calculate confidence scores
        confidence_scores = self._calculate_confidence_scores(
            text, specialty_scores, medical_entities
        )
        
        return ClassificationResult(
            primary_specialty=primary_specialty,
            specialty_confidence=specialty_confidence,
            secondary_specialties=secondary_specialties,
            treatment_areas=treatment_areas,
            conditions=conditions,
            procedures=procedures,
            provider_type=provider_type,
            insurance_accepted=insurance_accepted,
            payment_methods=payment_methods,
            medical_terms=medical_terms,
            confidence_scores=confidence_scores
        )
    
    def _classify_specialties(
        self, text: str, metadata: Optional[Dict[str, Any]]
    ) -> Dict[str, float]:
        """Classify medical specialties with confidence scores."""
        specialty_scores = defaultdict(float)
        
        # Check text for specialty keywords
        for specialty, pattern in self.specialty_patterns.items():
            matches = pattern.findall(text)
            if matches:
                # Base score on number of mentions
                base_score = min(1.0, len(matches) * 0.2)
                
                # Boost score if in title or metadata
                if metadata:
                    if metadata.get("title") and pattern.search(metadata["title"]):
                        base_score *= 1.5
                    if metadata.get("specialty") == specialty:
                        base_score = max(base_score, 0.9)
                
                specialty_scores[specialty] = min(1.0, base_score)
        
        # Check for multi-specialty indicators
        multi_specialty_terms = ["comprehensive", "multi-specialty", "integrated"]
        if any(term in text.lower() for term in multi_specialty_terms):
            # Reduce individual specialty scores
            for specialty in specialty_scores:
                specialty_scores[specialty] *= 0.7
        
        return dict(specialty_scores)
    
    def _determine_primary_specialty(
        self, specialty_scores: Dict[str, float]
    ) -> Tuple[str, float, List[Tuple[str, float]]]:
        """Determine primary and secondary specialties from scores."""
        if not specialty_scores:
            return "general_practice", 0.3, []
        
        # Sort by score
        sorted_specialties = sorted(
            specialty_scores.items(),
            key=lambda x: x[1],
            reverse=True
        )
        
        primary_specialty = sorted_specialties[0][0]
        specialty_confidence = sorted_specialties[0][1]
        
        # Get secondary specialties (score > 0.3 and not primary)
        secondary_specialties = [
            (spec, score) for spec, score in sorted_specialties[1:]
            if score > 0.3
        ][:3]  # Top 3 secondary specialties
        
        return primary_specialty, specialty_confidence, secondary_specialties
    
    def _extract_treatment_areas(self, text: str) -> List[str]:
        """Extract treatment areas from text."""
        treatment_areas = []
        
        for area, pattern in self.treatment_patterns.items():
            if pattern.search(text):
                treatment_areas.append(area)
        
        return treatment_areas
    
    def _extract_conditions(
        self, text: str, medical_entities: Dict[str, List[Dict[str, Any]]]
    ) -> List[str]:
        """Extract medical conditions from text."""
        conditions = set()
        
        # From NLP entities
        if "CONDITION" in medical_entities:
            for entity in medical_entities["CONDITION"]:
                conditions.add(entity["text"].lower())
        
        # Check for HBOT-specific conditions
        text_lower = text.lower()
        for condition_list in self.HBOT_CONDITIONS.values():
            for condition in condition_list:
                if condition in text_lower:
                    conditions.add(condition)
        
        # Common condition patterns
        condition_patterns = [
            r"(?:chronic|acute)\s+(\w+(?:\s+\w+)?)",
            r"(\w+(?:itis|osis|emia|pathy))",
            r"(\w+\s+(?:syndrome|disease|disorder))"
        ]
        
        for pattern in condition_patterns:
            matches = re.findall(pattern, text_lower)
            conditions.update(matches)
        
        return list(conditions)[:20]  # Limit to top 20
    
    def _extract_procedures(
        self, text: str, medical_entities: Dict[str, List[Dict[str, Any]]]
    ) -> List[str]:
        """Extract medical procedures from text."""
        procedures = set()
        
        # From NLP entities
        if "PROCEDURE" in medical_entities:
            for entity in medical_entities["PROCEDURE"]:
                procedures.add(entity["text"].lower())
        
        # Common procedure patterns
        procedure_patterns = [
            r"(\w+(?:ectomy|otomy|plasty|scopy|graphy))",
            r"(\w+\s+(?:surgery|procedure|treatment|therapy))"
        ]
        
        text_lower = text.lower()
        for pattern in procedure_patterns:
            matches = re.findall(pattern, text_lower)
            procedures.update(matches)
        
        return list(procedures)[:15]  # Limit to top 15
    
    def _classify_provider_type(
        self, text: str, metadata: Optional[Dict[str, Any]]
    ) -> str:
        """Classify the type of healthcare provider."""
        provider_scores = defaultdict(int)
        
        # Check text for provider type keywords
        for ptype, pattern in self.provider_patterns.items():
            matches = pattern.findall(text)
            provider_scores[ptype] += len(matches)
        
        # Check metadata
        if metadata and "provider_type" in metadata:
            meta_type = metadata["provider_type"].lower()
            for ptype, keywords in self.PROVIDER_TYPES.items():
                if any(kw in meta_type for kw in keywords):
                    provider_scores[ptype] += 3
        
        if not provider_scores:
            return "unknown"
        
        # Return type with highest score
        return max(provider_scores.items(), key=lambda x: x[1])[0]
    
    def _extract_insurance(self, text: str) -> List[str]:
        """Extract accepted insurance information."""
        insurance_accepted = []
        text_lower = text.lower()
        
        for insurance_type, patterns in self.INSURANCE_PATTERNS.items():
            for pattern in patterns:
                if pattern in text_lower:
                    insurance_accepted.append(insurance_type)
                    break
        
        # Check for general insurance acceptance
        if "insurance" in text_lower and "accepted" in text_lower:
            if "most" in text_lower or "all" in text_lower:
                insurance_accepted.append("most_insurance")
        
        return list(set(insurance_accepted))
    
    def _extract_payment_methods(self, text: str) -> List[str]:
        """Extract payment method information."""
        payment_methods = []
        text_lower = text.lower()
        
        for payment_type, patterns in self.PAYMENT_PATTERNS.items():
            for pattern in patterns:
                if pattern in text_lower:
                    payment_methods.append(payment_type)
                    break
        
        return list(set(payment_methods))
    
    def _compile_medical_terms(
        self,
        medical_entities: Dict[str, List[Dict[str, Any]]],
        conditions: List[str],
        procedures: List[str]
    ) -> Dict[str, List[str]]:
        """Compile all medical terms by category."""
        medical_terms = defaultdict(list)
        
        # From NLP entities
        for entity_type, entities in medical_entities.items():
            medical_terms[entity_type.lower()].extend([e["text"] for e in entities])
        
        # Add classified conditions and procedures
        medical_terms["conditions"].extend(conditions)
        medical_terms["procedures"].extend(procedures)
        
        # Deduplicate
        for category in medical_terms:
            medical_terms[category] = list(set(medical_terms[category]))
        
        return dict(medical_terms)
    
    def _calculate_confidence_scores(
        self,
        text: str,
        specialty_scores: Dict[str, float],
        medical_entities: Dict[str, List[Dict[str, Any]]]
    ) -> Dict[str, float]:
        """Calculate confidence scores for various aspects of classification."""
        confidence_scores = {}
        
        # Text quality score
        text_length = len(text.split())
        if text_length >= 200:
            text_quality = 0.9
        elif text_length >= 100:
            text_quality = 0.7
        elif text_length >= 50:
            text_quality = 0.5
        else:
            text_quality = 0.3
        confidence_scores["text_quality"] = text_quality
        
        # Medical content richness
        entity_count = sum(len(entities) for entities in medical_entities.values())
        if entity_count >= 10:
            content_richness = 0.9
        elif entity_count >= 5:
            content_richness = 0.7
        else:
            content_richness = 0.4
        confidence_scores["content_richness"] = content_richness
        
        # Specialty confidence
        if specialty_scores:
            max_specialty_score = max(specialty_scores.values())
            confidence_scores["specialty_confidence"] = max_specialty_score
        else:
            confidence_scores["specialty_confidence"] = 0.2
        
        # Overall confidence
        confidence_scores["overall"] = np.mean(list(confidence_scores.values()))
        
        return confidence_scores
    
    def extract_hbot_relevance(self, classification_result: ClassificationResult) -> float:
        """
        Calculate HBOT relevance score based on classification results.
        
        Args:
            classification_result: Result from classify_text
            
        Returns:
            HBOT relevance score (0.0 to 1.0)
        """
        relevance_score = 0.0
        
        # Specialty relevance
        if classification_result.primary_specialty in self.MEDICAL_SPECIALTIES:
            specialty_info = self.MEDICAL_SPECIALTIES[classification_result.primary_specialty]
            relevance_score += specialty_info["hbot_relevance"] * 0.4
        
        # Treatment area relevance
        hbot_treatment_areas = ["wound_healing", "diabetes_care", "vascular_care"]
        matching_areas = [
            area for area in classification_result.treatment_areas
            if area in hbot_treatment_areas
        ]
        if matching_areas:
            relevance_score += 0.3 * (len(matching_areas) / len(hbot_treatment_areas))
        
        # Condition relevance
        hbot_conditions = set()
        for condition_list in self.HBOT_CONDITIONS.values():
            hbot_conditions.update(condition_list)
        
        matching_conditions = [
            cond for cond in classification_result.conditions
            if any(hbot_cond in cond for hbot_cond in hbot_conditions)
        ]
        if matching_conditions:
            relevance_score += 0.3 * min(1.0, len(matching_conditions) / 3)
        
        return min(1.0, relevance_score)
    
    def generate_provider_summary(self, classification_result: ClassificationResult) -> Dict[str, Any]:
        """
        Generate a summary of the healthcare provider based on classification.
        
        Args:
            classification_result: Result from classify_text
            
        Returns:
            Provider summary dictionary
        """
        hbot_relevance = self.extract_hbot_relevance(classification_result)
        
        summary = {
            "provider_profile": {
                "primary_specialty": classification_result.primary_specialty,
                "specialty_confidence": classification_result.specialty_confidence,
                "provider_type": classification_result.provider_type,
                "secondary_specialties": [s[0] for s in classification_result.secondary_specialties]
            },
            "clinical_focus": {
                "treatment_areas": classification_result.treatment_areas,
                "top_conditions": classification_result.conditions[:5],
                "top_procedures": classification_result.procedures[:5]
            },
            "accessibility": {
                "insurance_accepted": classification_result.insurance_accepted,
                "payment_methods": classification_result.payment_methods
            },
            "hbot_potential": {
                "relevance_score": round(hbot_relevance, 3),
                "relevance_category": self._categorize_relevance(hbot_relevance),
                "matching_conditions": [
                    cond for cond in classification_result.conditions
                    if any(hbot_cond in cond for hbot_cond_list in self.HBOT_CONDITIONS.values()
                          for hbot_cond in hbot_cond_list)
                ]
            },
            "confidence_metrics": classification_result.confidence_scores
        }
        
        return summary
    
    def _categorize_relevance(self, score: float) -> str:
        """Categorize HBOT relevance score."""
        if score >= 0.8:
            return "very_high"
        elif score >= 0.6:
            return "high"
        elif score >= 0.4:
            return "moderate"
        elif score >= 0.2:
            return "low"
        else:
            return "very_low"