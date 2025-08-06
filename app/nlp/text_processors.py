"""
Text Processing Utilities

Comprehensive text processing utilities for medical text analysis including
cleaning, normalization, abbreviation expansion, and feature extraction.
"""

import re
import string
from typing import List, Dict, Set, Optional, Any, Iterator, Tuple
from collections import Counter, defaultdict
import unicodedata
from datetime import datetime
import numpy as np

from app.core.logging import get_logger

logger = get_logger(__name__)


class TextProcessor:
    """
    Advanced text processing utilities for medical domain NLP.
    """
    
    # Medical abbreviations dictionary
    MEDICAL_ABBREVIATIONS = {
        # Common medical abbreviations
        "pt": "patient",
        "pts": "patients",
        "hx": "history",
        "dx": "diagnosis",
        "tx": "treatment",
        "rx": "prescription",
        "sx": "symptoms",
        "fx": "fracture",
        "px": "procedure",
        "bx": "biopsy",
        "cx": "complication",
        
        # Specialties
        "ent": "ear nose throat",
        "ob/gyn": "obstetrics gynecology",
        "ortho": "orthopedic",
        "neuro": "neurology",
        "derm": "dermatology",
        "gi": "gastrointestinal",
        "cv": "cardiovascular",
        "resp": "respiratory",
        "endo": "endocrine",
        "hem/onc": "hematology oncology",
        
        # Conditions
        "dm": "diabetes mellitus",
        "htn": "hypertension",
        "cad": "coronary artery disease",
        "copd": "chronic obstructive pulmonary disease",
        "chf": "congestive heart failure",
        "ckd": "chronic kidney disease",
        "gerd": "gastroesophageal reflux disease",
        "osa": "obstructive sleep apnea",
        "dvt": "deep vein thrombosis",
        "pe": "pulmonary embolism",
        "mi": "myocardial infarction",
        "cva": "cerebrovascular accident",
        "tia": "transient ischemic attack",
        "uti": "urinary tract infection",
        "uri": "upper respiratory infection",
        
        # Procedures
        "cabg": "coronary artery bypass graft",
        "ptca": "percutaneous transluminal coronary angioplasty",
        "ercp": "endoscopic retrograde cholangiopancreatography",
        "egd": "esophagogastroduodenoscopy",
        "tka": "total knee arthroplasty",
        "tha": "total hip arthroplasty",
        
        # Medications
        "asa": "aspirin",
        "abx": "antibiotics",
        "nsaid": "non-steroidal anti-inflammatory drug",
        "ace-i": "angiotensin converting enzyme inhibitor",
        "arb": "angiotensin receptor blocker",
        "bb": "beta blocker",
        "ccb": "calcium channel blocker",
        "ppi": "proton pump inhibitor",
        
        # Lab/Diagnostic
        "cbc": "complete blood count",
        "bmp": "basic metabolic panel",
        "cmp": "comprehensive metabolic panel",
        "lfts": "liver function tests",
        "tsh": "thyroid stimulating hormone",
        "hba1c": "hemoglobin a1c",
        "inr": "international normalized ratio",
        "ct": "computed tomography",
        "mri": "magnetic resonance imaging",
        "us": "ultrasound",
        "ekg": "electrocardiogram",
        "ecg": "electrocardiogram",
        "echo": "echocardiogram",
        
        # Anatomical
        "r": "right",
        "l": "left",
        "b/l": "bilateral",
        "prox": "proximal",
        "dist": "distal",
        "ant": "anterior",
        "post": "posterior",
        "sup": "superior",
        "inf": "inferior",
        "lat": "lateral",
        "med": "medial",
        
        # Time/Frequency
        "qd": "once daily",
        "bid": "twice daily",
        "tid": "three times daily",
        "qid": "four times daily",
        "qhs": "at bedtime",
        "prn": "as needed",
        "po": "by mouth",
        "iv": "intravenous",
        "im": "intramuscular",
        "sq": "subcutaneous",
        
        # Other common
        "w/": "with",
        "w/o": "without",
        "s/p": "status post",
        "r/o": "rule out",
        "f/u": "follow up",
        "d/c": "discharge",
        "h/o": "history of",
        "c/o": "complains of",
        "n/v": "nausea vomiting",
        "sob": "shortness of breath",
        "cp": "chest pain",
        "ha": "headache",
        "vs": "vital signs",
        "wbc": "white blood cell",
        "rbc": "red blood cell",
    }
    
    # Medical stop words (domain-specific)
    MEDICAL_STOP_WORDS = {
        "patient", "patients", "physician", "doctor", "nurse",
        "hospital", "clinic", "medical", "health", "care",
        "treatment", "disease", "condition", "symptom",
        "diagnosis", "test", "exam", "visit", "appointment"
    }
    
    # Protected medical terms (should not be modified during processing)
    PROTECTED_TERMS = {
        "hbot", "hyperbaric", "oxygen therapy", "wound care",
        "diabetes", "diabetic", "vascular", "arterial", "venous",
        "chronic", "acute", "infection", "osteomyelitis",
        "radiation", "carbon monoxide", "decompression"
    }
    
    def __init__(self, preserve_medical_terms: bool = True):
        """
        Initialize the text processor.
        
        Args:
            preserve_medical_terms: Whether to preserve medical terminology
        """
        self.preserve_medical_terms = preserve_medical_terms
        self._compile_patterns()
    
    def _compile_patterns(self):
        """Compile regex patterns for efficient processing."""
        # Email pattern
        self.email_pattern = re.compile(
            r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
        )
        
        # Phone pattern
        self.phone_pattern = re.compile(
            r'(?:\+?1[-.\s]?)?\(?([0-9]{3})\)?[-.\s]?([0-9]{3})[-.\s]?([0-9]{4})'
        )
        
        # URL pattern
        self.url_pattern = re.compile(
            r'http[s]?://(?:[a-zA-Z]|[0-9]|[$-_@.&+]|[!*\\(\\),]|(?:%[0-9a-fA-F][0-9a-fA-F]))+'
        )
        
        # Medical record number pattern
        self.mrn_pattern = re.compile(r'\b(?:MRN|mrn)[\s:#]*[\d\-]+\b')
        
        # Date patterns
        self.date_patterns = [
            re.compile(r'\b\d{1,2}[-/]\d{1,2}[-/]\d{2,4}\b'),
            re.compile(r'\b\d{4}[-/]\d{1,2}[-/]\d{1,2}\b'),
            re.compile(r'\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2},?\s+\d{4}\b', re.I)
        ]
        
        # Measurement pattern
        self.measurement_pattern = re.compile(
            r'\b\d+(?:\.\d+)?\s*(?:mg|g|kg|lb|cm|mm|m|ft|in|ml|l|cc)\b',
            re.IGNORECASE
        )
    
    def clean_text(
        self, 
        text: str, 
        remove_punctuation: bool = False,
        remove_numbers: bool = False,
        lowercase: bool = True
    ) -> str:
        """
        Clean and normalize text for NLP processing.
        
        Args:
            text: Input text
            remove_punctuation: Whether to remove punctuation
            remove_numbers: Whether to remove numbers
            lowercase: Whether to convert to lowercase
            
        Returns:
            Cleaned text
        """
        if not text:
            return ""
        
        # Remove extra whitespace
        text = ' '.join(text.split())
        
        # Remove URLs
        text = self.url_pattern.sub(' URL ', text)
        
        # Remove email addresses
        text = self.email_pattern.sub(' EMAIL ', text)
        
        # Remove phone numbers
        text = self.phone_pattern.sub(' PHONE ', text)
        
        # Remove medical record numbers (privacy)
        text = self.mrn_pattern.sub(' MRN ', text)
        
        # Normalize unicode
        text = unicodedata.normalize('NFKD', text)
        
        # Handle protected terms
        protected_replacements = {}
        if self.preserve_medical_terms:
            for term in self.PROTECTED_TERMS:
                placeholder = f"__PROTECTED_{len(protected_replacements)}__"
                if term in text.lower():
                    # Case-insensitive replacement
                    pattern = re.compile(re.escape(term), re.IGNORECASE)
                    text = pattern.sub(placeholder, text)
                    protected_replacements[placeholder] = term
        
        # Remove punctuation if requested
        if remove_punctuation:
            # Keep hyphens in medical terms
            translator = str.maketrans('', '', string.punctuation.replace('-', ''))
            text = text.translate(translator)
        
        # Remove numbers if requested
        if remove_numbers:
            # Preserve measurements
            measurements = self.measurement_pattern.findall(text)
            for i, measurement in enumerate(measurements):
                text = text.replace(measurement, f"__MEASUREMENT_{i}__")
            
            # Remove standalone numbers
            text = re.sub(r'\b\d+\b', '', text)
            
            # Restore measurements
            for i, measurement in enumerate(measurements):
                text = text.replace(f"__MEASUREMENT_{i}__", measurement)
        
        # Lowercase if requested
        if lowercase:
            text = text.lower()
        
        # Restore protected terms
        for placeholder, term in protected_replacements.items():
            text = text.replace(placeholder.lower() if lowercase else placeholder, term)
        
        # Final whitespace cleanup
        text = ' '.join(text.split())
        
        return text
    
    def expand_abbreviations(self, text: str) -> str:
        """
        Expand medical abbreviations to full forms.
        
        Args:
            text: Input text with abbreviations
            
        Returns:
            Text with expanded abbreviations
        """
        # Create a copy to work with
        expanded_text = text
        
        # Sort abbreviations by length (longest first) to avoid partial replacements
        sorted_abbrevs = sorted(
            self.MEDICAL_ABBREVIATIONS.items(),
            key=lambda x: len(x[0]),
            reverse=True
        )
        
        for abbrev, expansion in sorted_abbrevs:
            # Use word boundaries for accurate matching
            pattern = r'\b' + re.escape(abbrev) + r'\b'
            
            # Check both lowercase and uppercase versions
            expanded_text = re.sub(
                pattern,
                expansion,
                expanded_text,
                flags=re.IGNORECASE
            )
        
        return expanded_text
    
    def remove_stop_words(
        self, 
        text: str, 
        use_medical_stop_words: bool = True,
        additional_stop_words: Optional[Set[str]] = None
    ) -> str:
        """
        Remove stop words from text.
        
        Args:
            text: Input text
            use_medical_stop_words: Whether to use medical domain stop words
            additional_stop_words: Additional stop words to remove
            
        Returns:
            Text with stop words removed
        """
        words = text.split()
        
        # Combine stop word sets
        stop_words = set()
        
        # Add medical stop words if requested
        if use_medical_stop_words:
            stop_words.update(self.MEDICAL_STOP_WORDS)
        
        # Add additional stop words
        if additional_stop_words:
            stop_words.update(additional_stop_words)
        
        # Filter out stop words
        filtered_words = [
            word for word in words 
            if word.lower() not in stop_words
        ]
        
        return ' '.join(filtered_words)
    
    def extract_features(
        self, 
        text: str,
        feature_types: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Extract various features from medical text.
        
        Args:
            text: Input text
            feature_types: Types of features to extract
            
        Returns:
            Dictionary of extracted features
        """
        if feature_types is None:
            feature_types = [
                "length", "medical_terms", "abbreviations",
                "measurements", "dates", "sentiment_indicators"
            ]
        
        features = {}
        
        if "length" in feature_types:
            features["char_count"] = len(text)
            features["word_count"] = len(text.split())
            features["sentence_count"] = len(re.split(r'[.!?]+', text))
        
        if "medical_terms" in feature_types:
            medical_terms = []
            for term in self.PROTECTED_TERMS:
                if term in text.lower():
                    medical_terms.append(term)
            features["medical_terms"] = medical_terms
            features["medical_term_count"] = len(medical_terms)
        
        if "abbreviations" in feature_types:
            found_abbrevs = []
            for abbrev in self.MEDICAL_ABBREVIATIONS:
                pattern = r'\b' + re.escape(abbrev) + r'\b'
                if re.search(pattern, text, re.IGNORECASE):
                    found_abbrevs.append(abbrev)
            features["abbreviations"] = found_abbrevs
            features["abbreviation_count"] = len(found_abbrevs)
        
        if "measurements" in feature_types:
            measurements = self.measurement_pattern.findall(text)
            features["measurements"] = measurements
            features["measurement_count"] = len(measurements)
        
        if "dates" in feature_types:
            dates = []
            for pattern in self.date_patterns:
                dates.extend(pattern.findall(text))
            features["dates"] = dates
            features["date_count"] = len(dates)
        
        if "sentiment_indicators" in feature_types:
            positive_indicators = [
                "excellent", "good", "great", "satisfied", "recommend",
                "professional", "caring", "thorough"
            ]
            negative_indicators = [
                "poor", "bad", "terrible", "unsatisfied", "complaint",
                "rude", "negligent", "mistake"
            ]
            
            pos_count = sum(1 for word in positive_indicators if word in text.lower())
            neg_count = sum(1 for word in negative_indicators if word in text.lower())
            
            features["positive_indicators"] = pos_count
            features["negative_indicators"] = neg_count
            features["sentiment_ratio"] = pos_count / (pos_count + neg_count + 1)
        
        return features
    
    def tokenize(
        self, 
        text: str,
        preserve_phrases: bool = True
    ) -> List[str]:
        """
        Tokenize text with medical phrase preservation.
        
        Args:
            text: Input text
            preserve_phrases: Whether to preserve medical phrases
            
        Returns:
            List of tokens
        """
        if not preserve_phrases:
            # Simple word tokenization
            return text.split()
        
        # Preserve medical phrases
        preserved_phrases = []
        modified_text = text
        
        # Multi-word medical terms to preserve
        multi_word_terms = [
            "hyperbaric oxygen therapy",
            "wound care center",
            "diabetic foot ulcer",
            "peripheral artery disease",
            "chronic kidney disease",
            "coronary artery disease",
            "deep vein thrombosis",
            "magnetic resonance imaging",
            "computed tomography scan"
        ]
        
        # Replace multi-word terms with placeholders
        for i, term in enumerate(multi_word_terms):
            placeholder = f"__PHRASE_{i}__"
            if term in modified_text.lower():
                pattern = re.compile(re.escape(term), re.IGNORECASE)
                modified_text = pattern.sub(placeholder, modified_text)
                preserved_phrases.append((placeholder, term))
        
        # Tokenize
        tokens = modified_text.split()
        
        # Restore phrases
        final_tokens = []
        for token in tokens:
            replaced = False
            for placeholder, phrase in preserved_phrases:
                if placeholder in token:
                    final_tokens.append(phrase)
                    replaced = True
                    break
            if not replaced:
                final_tokens.append(token)
        
        return final_tokens
    
    def extract_ngrams(
        self,
        text: str,
        n: int = 2,
        min_freq: int = 1
    ) -> List[Tuple[str, int]]:
        """
        Extract n-grams from text.
        
        Args:
            text: Input text
            n: Size of n-grams
            min_freq: Minimum frequency threshold
            
        Returns:
            List of (ngram, frequency) tuples
        """
        tokens = self.tokenize(text, preserve_phrases=False)
        
        # Generate n-grams
        ngrams = []
        for i in range(len(tokens) - n + 1):
            ngram = ' '.join(tokens[i:i+n])
            ngrams.append(ngram)
        
        # Count frequencies
        ngram_counts = Counter(ngrams)
        
        # Filter by minimum frequency
        filtered_ngrams = [
            (ngram, count) for ngram, count in ngram_counts.items()
            if count >= min_freq
        ]
        
        # Sort by frequency
        return sorted(filtered_ngrams, key=lambda x: x[1], reverse=True)
    
    def process_batch(
        self,
        texts: List[str],
        operations: List[str],
        batch_size: int = 100
    ) -> Iterator[List[str]]:
        """
        Process multiple texts in batches.
        
        Args:
            texts: List of texts to process
            operations: List of operations to apply
            batch_size: Size of each batch
            
        Yields:
            Processed text batches
        """
        for i in range(0, len(texts), batch_size):
            batch = texts[i:i + batch_size]
            processed_batch = []
            
            for text in batch:
                processed_text = text
                
                if "clean" in operations:
                    processed_text = self.clean_text(processed_text)
                
                if "expand_abbreviations" in operations:
                    processed_text = self.expand_abbreviations(processed_text)
                
                if "remove_stop_words" in operations:
                    processed_text = self.remove_stop_words(processed_text)
                
                processed_batch.append(processed_text)
            
            yield processed_batch
    
    def calculate_text_similarity(
        self,
        text1: str,
        text2: str,
        method: str = "jaccard"
    ) -> float:
        """
        Calculate similarity between two texts.
        
        Args:
            text1: First text
            text2: Second text
            method: Similarity method (jaccard, cosine)
            
        Returns:
            Similarity score (0.0 to 1.0)
        """
        # Tokenize and clean
        tokens1 = set(self.tokenize(text1.lower()))
        tokens2 = set(self.tokenize(text2.lower()))
        
        if method == "jaccard":
            # Jaccard similarity
            intersection = tokens1.intersection(tokens2)
            union = tokens1.union(tokens2)
            
            if not union:
                return 0.0
            
            return len(intersection) / len(union)
        
        elif method == "cosine":
            # Simple cosine similarity based on token overlap
            all_tokens = list(tokens1.union(tokens2))
            
            # Create vectors
            vec1 = [1 if token in tokens1 else 0 for token in all_tokens]
            vec2 = [1 if token in tokens2 else 0 for token in all_tokens]
            
            # Calculate cosine similarity
            dot_product = sum(a * b for a, b in zip(vec1, vec2))
            magnitude1 = np.sqrt(sum(a ** 2 for a in vec1))
            magnitude2 = np.sqrt(sum(b ** 2 for b in vec2))
            
            if magnitude1 == 0 or magnitude2 == 0:
                return 0.0
            
            return dot_product / (magnitude1 * magnitude2)
        
        else:
            raise ValueError(f"Unknown similarity method: {method}")
    
    def anonymize_text(self, text: str) -> Tuple[str, Dict[str, str]]:
        """
        Anonymize sensitive information in medical text.
        
        Args:
            text: Input text
            
        Returns:
            Tuple of (anonymized text, mapping of replacements)
        """
        anonymized = text
        replacements = {}
        
        # Replace email addresses
        emails = self.email_pattern.findall(anonymized)
        for i, email in enumerate(emails):
            placeholder = f"[EMAIL_{i+1}]"
            anonymized = anonymized.replace(email, placeholder)
            replacements[placeholder] = email
        
        # Replace phone numbers
        phones = self.phone_pattern.findall(anonymized)
        for i, phone in enumerate(phones):
            phone_str = '-'.join(phone)
            placeholder = f"[PHONE_{i+1}]"
            anonymized = re.sub(
                r'(?:\+?1[-.\s]?)?\(?{}\)?[-.\s]?{}[-.\s]?{}'.format(*phone),
                placeholder,
                anonymized
            )
            replacements[placeholder] = phone_str
        
        # Replace dates
        for i, pattern in enumerate(self.date_patterns):
            dates = pattern.findall(anonymized)
            for j, date in enumerate(dates):
                placeholder = f"[DATE_{i+1}_{j+1}]"
                anonymized = anonymized.replace(date, placeholder)
                replacements[placeholder] = date
        
        # Replace MRNs
        mrns = self.mrn_pattern.findall(anonymized)
        for i, mrn in enumerate(mrns):
            placeholder = f"[MRN_{i+1}]"
            anonymized = anonymized.replace(mrn, placeholder)
            replacements[placeholder] = mrn
        
        # Replace names (simplified - would need NER for better accuracy)
        # This is a basic implementation
        name_pattern = re.compile(r'\b(?:Dr\.|Mr\.|Mrs\.|Ms\.)\s+[A-Z][a-z]+(?:\s+[A-Z][a-z]+)?')
        names = name_pattern.findall(anonymized)
        for i, name in enumerate(names):
            placeholder = f"[NAME_{i+1}]"
            anonymized = anonymized.replace(name, placeholder)
            replacements[placeholder] = name
        
        return anonymized, replacements