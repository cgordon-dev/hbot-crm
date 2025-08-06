"""
NLP (Natural Language Processing) Module

This module provides comprehensive NLP capabilities for the ClinicLead CRM system,
including:
- HBOT-specific terminology detection and scoring
- Medical text classification and entity recognition
- Review sentiment analysis
- Lead conversion prediction models
"""

from .spacy_pipeline import SpacyMedicalPipeline
from .hbot_scoring import HBOTScoringEngine
from .sentiment_analysis import SentimentAnalyzer
from .medical_classifier import MedicalTextClassifier
from .text_processors import TextProcessor
from .ml_models import LeadConversionPredictor

__all__ = [
    "SpacyMedicalPipeline",
    "HBOTScoringEngine",
    "SentimentAnalyzer",
    "MedicalTextClassifier",
    "TextProcessor",
    "LeadConversionPredictor",
]