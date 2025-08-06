"""
spaCy Medical NLP Pipeline

Custom spaCy pipeline optimized for medical text analysis with HBOT-specific
terminology detection, medical entity recognition, and batch processing capabilities.
"""

import json
import logging
from pathlib import Path
from typing import Dict, List, Optional, Any, Tuple, Iterator
from collections import defaultdict
import re

import spacy
from spacy.language import Language
from spacy.tokens import Doc, Span, Token
from spacy.pipeline import EntityRuler
from spacy.matcher import Matcher, PhraseMatcher
import numpy as np

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


# Register custom attributes
if not Token.has_extension("is_hbot_term"):
    Token.set_extension("is_hbot_term", default=False)
if not Token.has_extension("medical_category"):
    Token.set_extension("medical_category", default=None)
if not Doc.has_extension("hbot_score"):
    Doc.set_extension("hbot_score", default=0.0)
if not Doc.has_extension("medical_entities"):
    Doc.set_extension("medical_entities", default=[])
if not Doc.has_extension("treatment_keywords"):
    Doc.set_extension("treatment_keywords", default=[])


class SpacyMedicalPipeline:
    """
    Custom spaCy pipeline for medical text analysis with HBOT focus.
    """
    
    # HBOT-specific terminology with scoring weights
    HBOT_TERMS = {
        # Direct HBOT terms (highest weight)
        "hyperbaric": 1.0,
        "hbot": 1.0,
        "hyperbaric oxygen": 1.0,
        "hyperbaric oxygen therapy": 1.0,
        "hyperbaric medicine": 0.95,
        "hyperbaric chamber": 0.95,
        "oxygen therapy": 0.8,
        "pressurized oxygen": 0.9,
        "hbo": 0.85,
        "hbo2": 0.9,
        
        # Related conditions treated by HBOT
        "wound care": 0.7,
        "wound healing": 0.7,
        "non-healing wound": 0.75,
        "diabetic wound": 0.8,
        "diabetic foot ulcer": 0.85,
        "chronic wound": 0.75,
        "radiation injury": 0.8,
        "radiation necrosis": 0.85,
        "osteomyelitis": 0.75,
        "carbon monoxide": 0.8,
        "decompression sickness": 0.85,
        "gas gangrene": 0.8,
        "crush injury": 0.7,
        "compartment syndrome": 0.75,
        "sudden hearing loss": 0.7,
        "thermal burn": 0.65,
        
        # Medical specialties with HBOT relevance
        "wound specialist": 0.6,
        "undersea medicine": 0.9,
        "diving medicine": 0.85,
        "burn specialist": 0.6,
        "vascular surgeon": 0.5,
        "plastic surgeon": 0.5,
        "orthopedic surgeon": 0.45,
    }
    
    # Medical entity patterns
    MEDICAL_PATTERNS = {
        "CONDITIONS": [
            r"(?:chronic|acute|severe|mild|moderate)\s+\w+(?:\s+\w+)?",
            r"\w+(?:itis|osis|emia|pathy|algia)",
            r"(?:type\s+[12]|gestational)\s+diabetes",
            r"\w+\s+(?:syndrome|disease|disorder|injury)",
        ],
        "TREATMENTS": [
            r"\w+(?:ectomy|otomy|plasty|scopy|graphy)",
            r"(?:surgical|medical|conservative)\s+(?:treatment|management|therapy)",
            r"\w+\s+(?:therapy|treatment|procedure|surgery)",
        ],
        "ANATOMY": [
            r"(?:left|right|bilateral)\s+\w+",
            r"\w+\s+(?:bone|muscle|nerve|artery|vein|tissue)",
        ],
        "MEDICATIONS": [
            r"\w+(?:cillin|mycin|cycline|azole|pril|sartan|statin|prazole)",
            r"(?:oral|topical|intravenous|subcutaneous)\s+\w+",
        ]
    }
    
    def __init__(self, model_name: str = "en_core_web_sm", cache_dir: Optional[Path] = None):
        """
        Initialize the spaCy medical pipeline.
        
        Args:
            model_name: spaCy model to use as base
            cache_dir: Directory for caching models and data
        """
        self.settings = get_settings()
        self.cache_dir = cache_dir or Path(self.settings.DATA_DIR) / "nlp_models"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        
        # Load base spaCy model
        try:
            self.nlp = spacy.load(model_name)
        except OSError:
            logger.info(f"Downloading spaCy model: {model_name}")
            import subprocess
            subprocess.run(["python", "-m", "spacy", "download", model_name])
            self.nlp = spacy.load(model_name)
        
        # Add custom components
        self._add_medical_components()
        
        # Initialize matchers
        self.phrase_matcher = PhraseMatcher(self.nlp.vocab, attr="LOWER")
        self.pattern_matcher = Matcher(self.nlp.vocab)
        self._initialize_matchers()
        
        logger.info("SpaCy medical pipeline initialized successfully")
    
    def _add_medical_components(self):
        """Add custom medical components to the pipeline."""
        # Add entity ruler for medical entities
        if "entity_ruler" not in self.nlp.pipe_names:
            ruler = self.nlp.add_pipe("entity_ruler", before="ner")
            patterns = self._load_medical_patterns()
            ruler.add_patterns(patterns)
        
        # Add custom components
        if "hbot_detector" not in self.nlp.pipe_names:
            self.nlp.add_pipe("hbot_detector", last=True)
        
        if "medical_entity_extractor" not in self.nlp.pipe_names:
            self.nlp.add_pipe("medical_entity_extractor", last=True)
    
    def _initialize_matchers(self):
        """Initialize phrase and pattern matchers."""
        # Add HBOT terms to phrase matcher
        hbot_patterns = [self.nlp.make_doc(term) for term in self.HBOT_TERMS.keys()]
        self.phrase_matcher.add("HBOT_TERMS", hbot_patterns)
        
        # Add medical patterns to pattern matcher
        for category, patterns in self.MEDICAL_PATTERNS.items():
            for i, pattern in enumerate(patterns):
                pattern_id = f"{category}_{i}"
                self.pattern_matcher.add(pattern_id, [[{"TEXT": {"REGEX": pattern}}]])
    
    def _load_medical_patterns(self) -> List[Dict[str, Any]]:
        """Load medical entity patterns for entity ruler."""
        patterns = []
        
        # Common medical abbreviations
        medical_abbrevs = {
            "DM": "CONDITION",
            "HTN": "CONDITION",
            "CAD": "CONDITION",
            "COPD": "CONDITION",
            "CHF": "CONDITION",
            "CKD": "CONDITION",
            "GERD": "CONDITION",
            "OSA": "CONDITION",
            "DVT": "CONDITION",
            "PE": "CONDITION",
            "MI": "CONDITION",
            "CVA": "CONDITION",
            "TIA": "CONDITION",
            "ESRD": "CONDITION",
            "IDDM": "CONDITION",
            "NIDDM": "CONDITION",
        }
        
        for abbrev, label in medical_abbrevs.items():
            patterns.append({"label": label, "pattern": abbrev})
        
        # Common procedures
        procedures = [
            "angioplasty", "bypass", "catheterization", "colonoscopy",
            "endoscopy", "biopsy", "debridement", "amputation",
            "reconstruction", "transplant", "dialysis", "chemotherapy",
            "radiation therapy", "physical therapy", "occupational therapy"
        ]
        
        for proc in procedures:
            patterns.append({"label": "PROCEDURE", "pattern": proc})
        
        return patterns
    
    def process(self, text: str, batch_size: Optional[int] = None) -> Doc:
        """
        Process a single text through the pipeline.
        
        Args:
            text: Input text to process
            batch_size: Not used for single text processing
            
        Returns:
            Processed spaCy Doc object
        """
        doc = self.nlp(text)
        return doc
    
    def process_batch(
        self, 
        texts: List[str], 
        batch_size: int = 1000,
        as_tuples: bool = False
    ) -> Iterator[Doc]:
        """
        Process multiple texts in batches for efficiency.
        
        Args:
            texts: List of texts to process
            batch_size: Number of texts to process at once
            as_tuples: Whether texts are (text, context) tuples
            
        Yields:
            Processed spaCy Doc objects
        """
        for doc in self.nlp.pipe(texts, batch_size=batch_size, as_tuples=as_tuples):
            yield doc
    
    def extract_medical_entities(self, doc: Doc) -> Dict[str, List[Dict[str, Any]]]:
        """
        Extract medical entities from processed document.
        
        Args:
            doc: Processed spaCy Doc
            
        Returns:
            Dictionary of entity types and their occurrences
        """
        entities = defaultdict(list)
        
        # Extract named entities
        for ent in doc.ents:
            if ent.label_ in ["CONDITION", "PROCEDURE", "MEDICATION", "ANATOMY"]:
                entities[ent.label_].append({
                    "text": ent.text,
                    "start": ent.start_char,
                    "end": ent.end_char,
                    "confidence": 0.9  # spaCy NER confidence placeholder
                })
        
        # Extract pattern-based entities
        matches = self.pattern_matcher(doc)
        for match_id, start, end in matches:
            span = doc[start:end]
            category = self.nlp.vocab.strings[match_id].split("_")[0]
            entities[category].append({
                "text": span.text,
                "start": span.start_char,
                "end": span.end_char,
                "confidence": 0.8  # Pattern match confidence
            })
        
        return dict(entities)
    
    def extract_hbot_keywords(self, doc: Doc) -> List[Dict[str, Any]]:
        """
        Extract HBOT-related keywords and their scores.
        
        Args:
            doc: Processed spaCy Doc
            
        Returns:
            List of HBOT keywords with scores
        """
        keywords = []
        seen = set()
        
        # Check phrase matches
        matches = self.phrase_matcher(doc)
        for match_id, start, end in matches:
            span = doc[start:end]
            keyword = span.text.lower()
            
            if keyword not in seen and keyword in self.HBOT_TERMS:
                keywords.append({
                    "text": span.text,
                    "normalized": keyword,
                    "score": self.HBOT_TERMS[keyword],
                    "start": span.start_char,
                    "end": span.end_char
                })
                seen.add(keyword)
        
        return sorted(keywords, key=lambda x: x["score"], reverse=True)
    
    def calculate_hbot_relevance(self, doc: Doc) -> float:
        """
        Calculate overall HBOT relevance score for document.
        
        Args:
            doc: Processed spaCy Doc
            
        Returns:
            HBOT relevance score (0.0 to 1.0)
        """
        if len(doc) == 0:
            return 0.0
        
        # Extract HBOT keywords
        keywords = self.extract_hbot_keywords(doc)
        
        if not keywords:
            return 0.0
        
        # Calculate weighted score
        total_score = sum(kw["score"] for kw in keywords)
        max_possible = len(keywords) * 1.0  # Max score per keyword is 1.0
        
        # Normalize by document length (bonus for keyword density)
        density_factor = min(1.5, 1 + (len(keywords) / (len(doc) / 100)))
        
        # Calculate final score
        base_score = total_score / max_possible if max_possible > 0 else 0
        final_score = min(1.0, base_score * density_factor)
        
        return round(final_score, 3)
    
    def save_model(self, path: Optional[Path] = None):
        """
        Save the pipeline to disk.
        
        Args:
            path: Save path (defaults to cache directory)
        """
        save_path = path or self.cache_dir / "spacy_medical_pipeline"
        self.nlp.to_disk(save_path)
        
        # Save custom data
        custom_data = {
            "hbot_terms": self.HBOT_TERMS,
            "medical_patterns": self.MEDICAL_PATTERNS
        }
        
        with open(save_path / "custom_data.json", "w") as f:
            json.dump(custom_data, f, indent=2)
        
        logger.info(f"Pipeline saved to {save_path}")
    
    def load_model(self, path: Optional[Path] = None):
        """
        Load pipeline from disk.
        
        Args:
            path: Load path (defaults to cache directory)
        """
        load_path = path or self.cache_dir / "spacy_medical_pipeline"
        self.nlp = spacy.load(load_path)
        
        # Load custom data
        with open(load_path / "custom_data.json", "r") as f:
            custom_data = json.load(f)
            self.HBOT_TERMS = custom_data["hbot_terms"]
            self.MEDICAL_PATTERNS = custom_data["medical_patterns"]
        
        # Reinitialize matchers
        self._initialize_matchers()
        
        logger.info(f"Pipeline loaded from {load_path}")


# Custom spaCy components
@Language.component("hbot_detector")
def hbot_detector(doc: Doc) -> Doc:
    """Detect and mark HBOT-related terms in the document."""
    # This is handled by the phrase matcher in the main class
    # Set doc-level HBOT score
    pipeline = SpacyMedicalPipeline()
    doc._.hbot_score = pipeline.calculate_hbot_relevance(doc)
    return doc


@Language.component("medical_entity_extractor")
def medical_entity_extractor(doc: Doc) -> Doc:
    """Extract and store medical entities in the document."""
    pipeline = SpacyMedicalPipeline()
    doc._.medical_entities = pipeline.extract_medical_entities(doc)
    doc._.treatment_keywords = pipeline.extract_hbot_keywords(doc)
    return doc


# Singleton instance for convenience
_pipeline_instance = None

def get_medical_pipeline() -> SpacyMedicalPipeline:
    """Get or create the singleton pipeline instance."""
    global _pipeline_instance
    if _pipeline_instance is None:
        _pipeline_instance = SpacyMedicalPipeline()
    return _pipeline_instance