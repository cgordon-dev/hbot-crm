"""
Test cases for NLP pipeline components.

Run with: pytest tests/test_nlp_pipeline.py -v
"""

import pytest
from unittest.mock import Mock, patch
import numpy as np

from app.nlp.spacy_pipeline import SpacyMedicalPipeline, get_medical_pipeline
from app.nlp.hbot_scoring import HBOTScoringEngine, HBOTScore
from app.nlp.sentiment_analysis import SentimentAnalyzer, SentimentLabel
from app.nlp.medical_classifier import MedicalTextClassifier
from app.nlp.text_processors import TextProcessor


class TestSpacyPipeline:
    """Test cases for spaCy medical pipeline."""
    
    def test_pipeline_initialization(self):
        """Test pipeline initializes correctly."""
        pipeline = SpacyMedicalPipeline()
        assert pipeline.nlp is not None
        assert "hbot_detector" in pipeline.nlp.pipe_names
        assert "medical_entity_extractor" in pipeline.nlp.pipe_names
    
    def test_process_text(self):
        """Test basic text processing."""
        pipeline = SpacyMedicalPipeline()
        text = "Patient with diabetic foot ulcer requires hyperbaric oxygen therapy"
        
        doc = pipeline.process(text)
        
        assert doc is not None
        assert len(doc) > 0
        assert hasattr(doc._, "hbot_score")
        assert hasattr(doc._, "medical_entities")
    
    def test_extract_hbot_keywords(self):
        """Test HBOT keyword extraction."""
        pipeline = SpacyMedicalPipeline()
        text = "Hyperbaric oxygen therapy for wound care and diabetic foot ulcer treatment"
        
        doc = pipeline.process(text)
        keywords = pipeline.extract_hbot_keywords(doc)
        
        assert len(keywords) > 0
        assert any(kw["normalized"] == "hyperbaric oxygen therapy" for kw in keywords)
        assert any(kw["normalized"] == "wound care" for kw in keywords)
        assert all(kw["score"] > 0 for kw in keywords)
    
    def test_calculate_hbot_relevance(self):
        """Test HBOT relevance scoring."""
        pipeline = SpacyMedicalPipeline()
        
        # High relevance text
        high_text = "Specialized hyperbaric medicine center offering HBOT for wound healing"
        high_doc = pipeline.process(high_text)
        high_score = pipeline.calculate_hbot_relevance(high_doc)
        
        # Low relevance text
        low_text = "General family medicine practice offering routine checkups"
        low_doc = pipeline.process(low_text)
        low_score = pipeline.calculate_hbot_relevance(low_doc)
        
        assert high_score > 0.7
        assert low_score < 0.3
        assert 0 <= high_score <= 1
        assert 0 <= low_score <= 1


class TestHBOTScoringEngine:
    """Test cases for HBOT scoring engine."""
    
    def test_score_text_high_relevance(self):
        """Test scoring of high-relevance text."""
        scorer = HBOTScoringEngine()
        text = """
        Our wound care center specializes in hyperbaric oxygen therapy for 
        chronic non-healing wounds, diabetic foot ulcers, and radiation injuries.
        We have board-certified hyperbaric medicine physicians.
        """
        
        result = scorer.score_text(text)
        
        assert isinstance(result, HBOTScore)
        assert result.relevance_score > 0.8
        assert result.lead_priority == "high"
        assert len(result.matched_keywords) > 0
        assert len(result.recommendations) > 0
    
    def test_score_text_with_metadata(self):
        """Test scoring with metadata enhancement."""
        scorer = HBOTScoringEngine()
        text = "Medical practice treating diabetic patients"
        
        # Without metadata
        result1 = scorer.score_text(text)
        
        # With metadata
        metadata = {"specialty": "wound_care"}
        result2 = scorer.score_text(text, metadata)
        
        assert result2.relevance_score > result1.relevance_score
        assert result2.specialty_score > result1.specialty_score
    
    def test_batch_scoring(self):
        """Test batch text scoring."""
        scorer = HBOTScoringEngine()
        texts = [
            "Hyperbaric oxygen therapy center",
            "Family medicine clinic",
            "Wound care specialist"
        ]
        
        results = scorer.score_batch(texts)
        
        assert len(results) == 3
        assert results[0].relevance_score > results[1].relevance_score
        assert all(isinstance(r, HBOTScore) for r in results)


class TestSentimentAnalyzer:
    """Test cases for sentiment analysis."""
    
    def test_analyze_positive_review(self):
        """Test positive review analysis."""
        analyzer = SentimentAnalyzer()
        review = """
        Excellent care from Dr. Smith! The staff was professional and caring.
        The facility is clean and modern. Highly recommend this practice.
        """
        
        result = analyzer.analyze_review(review)
        
        assert result.overall_sentiment in [SentimentLabel.POSITIVE, SentimentLabel.VERY_POSITIVE]
        assert result.sentiment_score > 0
        assert result.positive_score > result.negative_score
        assert len(result.keywords["positive"]) > 0
    
    def test_analyze_negative_review(self):
        """Test negative review analysis."""
        analyzer = SentimentAnalyzer()
        review = """
        Terrible experience. Long wait times, rude staff, and the doctor was 
        dismissive of my concerns. Would not recommend.
        """
        
        result = analyzer.analyze_review(review)
        
        assert result.overall_sentiment in [SentimentLabel.NEGATIVE, SentimentLabel.VERY_NEGATIVE]
        assert result.sentiment_score < 0
        assert result.negative_score > result.positive_score
        assert len(result.keywords["negative"]) > 0
    
    def test_aspect_based_sentiment(self):
        """Test aspect-based sentiment extraction."""
        analyzer = SentimentAnalyzer()
        review = """
        The doctor was excellent and very knowledgeable. However, the 
        appointment scheduling was difficult and the wait time was too long.
        """
        
        result = analyzer.analyze_review(review)
        
        assert "doctor" in result.aspect_sentiments
        assert result.aspect_sentiments["doctor"] > 0
        assert "appointment" in result.aspect_sentiments
        assert result.aspect_sentiments["appointment"] < 0


class TestMedicalClassifier:
    """Test cases for medical text classifier."""
    
    def test_classify_orthopedic_text(self):
        """Test orthopedic specialty classification."""
        classifier = MedicalTextClassifier()
        text = """
        Orthopedic surgery practice specializing in joint replacement,
        sports medicine, and fracture care. We treat bone and joint conditions.
        """
        
        result = classifier.classify_text(text)
        
        assert result.primary_specialty == "orthopedic_surgery"
        assert result.specialty_confidence > 0.7
        assert "surgical_care" in result.treatment_areas
        assert any("joint" in cond for cond in result.conditions)
    
    def test_extract_provider_type(self):
        """Test provider type detection."""
        classifier = MedicalTextClassifier()
        
        # Hospital text
        hospital_text = "Memorial Hospital is a 500-bed medical center"
        hospital_result = classifier.classify_text(hospital_text)
        assert hospital_result.provider_type == "hospital"
        
        # Clinic text
        clinic_text = "Walk-in urgent care clinic open 7 days a week"
        clinic_result = classifier.classify_text(clinic_text)
        assert clinic_result.provider_type == "urgent_care"
    
    def test_insurance_detection(self):
        """Test insurance acceptance detection."""
        classifier = MedicalTextClassifier()
        text = """
        We accept Medicare, Medicaid, and most major insurance plans including
        Blue Cross Blue Shield, Aetna, and United Healthcare.
        """
        
        result = classifier.classify_text(text)
        
        assert "medicare" in result.insurance_accepted
        assert "medicaid" in result.insurance_accepted
        assert "private" in result.insurance_accepted


class TestTextProcessor:
    """Test cases for text processing utilities."""
    
    def test_clean_text(self):
        """Test text cleaning functionality."""
        processor = TextProcessor()
        dirty_text = """
        Call us at 555-123-4567 or email doctor@example.com
        Visit our website at https://example.com
        MRN: 12345678
        """
        
        clean = processor.clean_text(dirty_text)
        
        assert "PHONE" in clean
        assert "EMAIL" in clean
        assert "URL" in clean
        assert "MRN" in clean
        assert "555-123-4567" not in clean
    
    def test_expand_abbreviations(self):
        """Test medical abbreviation expansion."""
        processor = TextProcessor()
        text = "Pt with DM and HTN, s/p CABG. F/u needed for CP and SOB."
        
        expanded = processor.expand_abbreviations(text)
        
        assert "patient" in expanded.lower()
        assert "diabetes mellitus" in expanded.lower()
        assert "hypertension" in expanded.lower()
        assert "coronary artery bypass graft" in expanded.lower()
        assert "chest pain" in expanded.lower()
    
    def test_extract_features(self):
        """Test feature extraction."""
        processor = TextProcessor()
        text = """
        Patient is a 45-year-old male presenting with chronic pain.
        Started treatment on 01/15/2024. Prescribed 500mg medication.
        Excellent response to therapy. Would recommend this approach.
        """
        
        features = processor.extract_features(text)
        
        assert features["word_count"] > 0
        assert features["medical_term_count"] > 0
        assert features["measurement_count"] > 0
        assert features["date_count"] > 0
        assert features["positive_indicators"] > 0
    
    def test_anonymize_text(self):
        """Test text anonymization."""
        processor = TextProcessor()
        text = """
        Dr. John Smith saw patient on 01/15/2024.
        Contact: john@example.com or 555-123-4567
        MRN: 12345678
        """
        
        anonymized, replacements = processor.anonymize_text(text)
        
        assert "Dr. John Smith" not in anonymized
        assert "john@example.com" not in anonymized
        assert "555-123-4567" not in anonymized
        assert "[NAME_" in anonymized
        assert "[EMAIL_" in anonymized
        assert "[PHONE_" in anonymized
        assert len(replacements) > 0


class TestIntegration:
    """Integration tests for NLP components."""
    
    def test_full_clinic_analysis(self):
        """Test complete clinic description analysis."""
        # Initialize components
        pipeline = get_medical_pipeline()
        classifier = MedicalTextClassifier(pipeline)
        scorer = HBOTScoringEngine(pipeline)
        processor = TextProcessor()
        
        # Sample clinic description
        clinic_text = """
        Advanced Wound Care & Hyperbaric Medicine Center
        
        Our state-of-the-art facility specializes in treating chronic 
        non-healing wounds, diabetic foot ulcers, and radiation injuries 
        using hyperbaric oxygen therapy (HBOT). Our board-certified 
        physicians in undersea and hyperbaric medicine work closely with 
        vascular surgeons and infectious disease specialists.
        
        We accept Medicare, most insurance plans, and offer payment plans.
        Call 555-WOUND-CARE to schedule your consultation.
        """
        
        # Process text
        clean_text = processor.clean_text(clinic_text)
        
        # Classify
        classification = classifier.classify_text(clean_text)
        assert classification.primary_specialty in ["wound_care", "hyperbaric_medicine"]
        assert classification.provider_type == "specialty_center"
        
        # Score HBOT relevance
        hbot_score = scorer.score_text(clean_text)
        assert hbot_score.relevance_score > 0.9
        assert hbot_score.lead_priority == "high"
        
        # Extract entities
        doc = pipeline.process(clean_text)
        entities = pipeline.extract_medical_entities(doc)
        assert "CONDITION" in entities
        assert any("wound" in e["text"].lower() for e in entities.get("CONDITION", []))


if __name__ == "__main__":
    pytest.main([__file__, "-v"])