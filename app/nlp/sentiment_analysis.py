"""
Sentiment Analysis Module

Comprehensive sentiment analysis for medical practice reviews with
competitive intelligence and trend analysis capabilities.
"""

import re
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from dataclasses import dataclass, field
from collections import defaultdict, Counter
import numpy as np
from enum import Enum

from app.core.logging import get_logger
from app.nlp.spacy_pipeline import get_medical_pipeline, SpacyMedicalPipeline

logger = get_logger(__name__)


class SentimentLabel(Enum):
    """Sentiment classification labels."""
    VERY_POSITIVE = "very_positive"
    POSITIVE = "positive"
    NEUTRAL = "neutral"
    NEGATIVE = "negative"
    VERY_NEGATIVE = "very_negative"


@dataclass
class SentimentScore:
    """Data class for sentiment analysis results."""
    overall_sentiment: SentimentLabel
    sentiment_score: float  # -1.0 to 1.0
    confidence: float  # 0.0 to 1.0
    positive_score: float
    negative_score: float
    neutral_score: float
    aspect_sentiments: Dict[str, float] = field(default_factory=dict)
    keywords: Dict[str, List[str]] = field(default_factory=dict)
    medical_satisfaction: Optional[float] = None
    recommendation_likelihood: Optional[float] = None


@dataclass
class PracticeSentiment:
    """Aggregated sentiment for a medical practice."""
    practice_id: str
    overall_sentiment: SentimentLabel
    average_rating: float
    total_reviews: int
    sentiment_distribution: Dict[SentimentLabel, int]
    trend: str  # "improving", "stable", "declining"
    competitive_position: Optional[float] = None
    top_positive_aspects: List[Tuple[str, float]] = field(default_factory=list)
    top_negative_aspects: List[Tuple[str, float]] = field(default_factory=list)
    patient_satisfaction_score: float = 0.0


class SentimentAnalyzer:
    """
    Advanced sentiment analyzer for medical practice reviews with
    domain-specific understanding and competitive analysis.
    """
    
    # Medical domain sentiment lexicon
    MEDICAL_SENTIMENT_LEXICON = {
        # Positive medical terms
        "professional": 0.7,
        "knowledgeable": 0.8,
        "caring": 0.8,
        "thorough": 0.7,
        "experienced": 0.7,
        "compassionate": 0.9,
        "attentive": 0.7,
        "helpful": 0.6,
        "efficient": 0.6,
        "clean": 0.5,
        "modern": 0.5,
        "comfortable": 0.5,
        "friendly": 0.6,
        "competent": 0.7,
        "skilled": 0.8,
        "gentle": 0.6,
        "patient": 0.7,
        "understanding": 0.7,
        "responsive": 0.6,
        "prompt": 0.5,
        
        # Negative medical terms
        "rude": -0.8,
        "dismissive": -0.9,
        "rushed": -0.7,
        "unprofessional": -0.9,
        "careless": -0.8,
        "negligent": -1.0,
        "dirty": -0.7,
        "outdated": -0.5,
        "painful": -0.6,
        "uncomfortable": -0.5,
        "long wait": -0.6,
        "expensive": -0.5,
        "unresponsive": -0.7,
        "mistake": -0.8,
        "misdiagnosis": -0.9,
        "incompetent": -0.9,
        "cold": -0.6,
        "impatient": -0.7,
        "disorganized": -0.6,
        "crowded": -0.4,
    }
    
    # Aspect keywords for medical reviews
    ASPECT_KEYWORDS = {
        "staff": [
            "staff", "nurse", "receptionist", "assistant", "team",
            "personnel", "employees", "workers"
        ],
        "doctor": [
            "doctor", "physician", "dr", "provider", "specialist",
            "surgeon", "practitioner"
        ],
        "facility": [
            "office", "clinic", "facility", "building", "location",
            "parking", "equipment", "technology", "cleanliness"
        ],
        "appointment": [
            "appointment", "scheduling", "wait", "time", "punctual",
            "delay", "booking", "availability"
        ],
        "treatment": [
            "treatment", "procedure", "therapy", "care", "diagnosis",
            "results", "outcome", "recovery"
        ],
        "cost": [
            "cost", "price", "insurance", "billing", "payment",
            "expensive", "affordable", "coverage"
        ],
        "communication": [
            "explain", "communication", "listen", "answer", "questions",
            "information", "clarity", "understanding"
        ]
    }
    
    # Sentiment modifiers
    MODIFIERS = {
        "very": 1.5,
        "extremely": 2.0,
        "really": 1.3,
        "somewhat": 0.7,
        "slightly": 0.5,
        "not": -1.0,
        "never": -1.5,
        "always": 1.5,
        "barely": 0.3,
        "hardly": 0.3,
    }
    
    # Review quality indicators
    QUALITY_INDICATORS = {
        "specific_details": ["procedure", "appointment", "treatment", "diagnosis"],
        "time_references": ["week", "month", "day", "yesterday", "today"],
        "personal_experience": ["i", "my", "me", "we", "our"],
        "recommendation": ["recommend", "suggest", "avoid", "stay away"],
    }
    
    def __init__(self, nlp_pipeline: Optional[SpacyMedicalPipeline] = None):
        """
        Initialize the sentiment analyzer.
        
        Args:
            nlp_pipeline: Optional custom spaCy pipeline instance
        """
        self.nlp_pipeline = nlp_pipeline or get_medical_pipeline()
        self._compile_patterns()
    
    def _compile_patterns(self):
        """Compile regex patterns for efficient matching."""
        self.aspect_patterns = {}
        for aspect, keywords in self.ASPECT_KEYWORDS.items():
            pattern = r'\b(?:' + '|'.join(re.escape(kw) for kw in keywords) + r')\b'
            self.aspect_patterns[aspect] = re.compile(pattern, re.IGNORECASE)
        
        # Compile modifier patterns
        self.modifier_pattern = re.compile(
            r'\b(' + '|'.join(re.escape(mod) for mod in self.MODIFIERS.keys()) + r')\s+(\w+)',
            re.IGNORECASE
        )
    
    def analyze_review(self, review_text: str, metadata: Optional[Dict[str, Any]] = None) -> SentimentScore:
        """
        Analyze sentiment of a single review.
        
        Args:
            review_text: Review text to analyze
            metadata: Optional metadata (rating, date, etc.)
            
        Returns:
            SentimentScore object with detailed analysis
        """
        if not review_text or len(review_text.strip()) == 0:
            return SentimentScore(
                overall_sentiment=SentimentLabel.NEUTRAL,
                sentiment_score=0.0,
                confidence=0.1,
                positive_score=0.0,
                negative_score=0.0,
                neutral_score=1.0
            )
        
        # Process text through NLP pipeline
        doc = self.nlp_pipeline.process(review_text)
        
        # Calculate base sentiment scores
        positive_score, negative_score, keywords = self._calculate_base_sentiment(review_text)
        
        # Calculate aspect-based sentiments
        aspect_sentiments = self._analyze_aspects(review_text, doc)
        
        # Apply modifiers
        sentiment_score = self._apply_modifiers(review_text, positive_score - negative_score)
        
        # Determine overall sentiment label
        overall_sentiment = self._classify_sentiment(sentiment_score)
        
        # Calculate confidence based on review quality
        confidence = self._calculate_confidence(review_text, keywords, metadata)
        
        # Extract medical satisfaction indicators
        medical_satisfaction = self._calculate_medical_satisfaction(
            sentiment_score, aspect_sentiments, keywords
        )
        
        # Estimate recommendation likelihood
        recommendation_likelihood = self._estimate_recommendation_likelihood(
            sentiment_score, review_text, metadata
        )
        
        return SentimentScore(
            overall_sentiment=overall_sentiment,
            sentiment_score=round(sentiment_score, 3),
            confidence=round(confidence, 3),
            positive_score=round(positive_score, 3),
            negative_score=round(negative_score, 3),
            neutral_score=round(1.0 - abs(sentiment_score), 3),
            aspect_sentiments=aspect_sentiments,
            keywords=keywords,
            medical_satisfaction=medical_satisfaction,
            recommendation_likelihood=recommendation_likelihood
        )
    
    def _calculate_base_sentiment(self, text: str) -> Tuple[float, float, Dict[str, List[str]]]:
        """Calculate base positive and negative sentiment scores."""
        positive_score = 0.0
        negative_score = 0.0
        keywords = {"positive": [], "negative": []}
        
        # Convert to lowercase for matching
        text_lower = text.lower()
        
        # Check sentiment lexicon
        for term, score in self.MEDICAL_SENTIMENT_LEXICON.items():
            if term in text_lower:
                if score > 0:
                    positive_score += score
                    keywords["positive"].append(term)
                else:
                    negative_score += abs(score)
                    keywords["negative"].append(term)
        
        # Normalize scores
        total_keywords = len(keywords["positive"]) + len(keywords["negative"])
        if total_keywords > 0:
            positive_score = positive_score / (total_keywords + 1)
            negative_score = negative_score / (total_keywords + 1)
        
        return positive_score, negative_score, keywords
    
    def _analyze_aspects(self, text: str, doc: Any) -> Dict[str, float]:
        """Analyze sentiment for different aspects of the review."""
        aspect_sentiments = {}
        
        for aspect, pattern in self.aspect_patterns.items():
            if pattern.search(text):
                # Find sentences mentioning this aspect
                aspect_score = 0.0
                aspect_mentions = 0
                
                for sent in doc.sents:
                    if pattern.search(sent.text):
                        # Calculate sentiment for this sentence
                        pos, neg, _ = self._calculate_base_sentiment(sent.text)
                        aspect_score += (pos - neg)
                        aspect_mentions += 1
                
                if aspect_mentions > 0:
                    aspect_sentiments[aspect] = round(aspect_score / aspect_mentions, 3)
        
        return aspect_sentiments
    
    def _apply_modifiers(self, text: str, base_score: float) -> float:
        """Apply sentiment modifiers to adjust the score."""
        modified_score = base_score
        
        # Find modifier patterns
        for match in self.modifier_pattern.finditer(text):
            modifier = match.group(1).lower()
            if modifier in self.MODIFIERS:
                modifier_value = self.MODIFIERS[modifier]
                
                # Apply modifier effect (simplified)
                if modifier == "not":
                    modified_score *= modifier_value
                else:
                    modified_score *= (1 + (modifier_value - 1) * 0.3)
        
        # Clamp to valid range
        return max(-1.0, min(1.0, modified_score))
    
    def _classify_sentiment(self, sentiment_score: float) -> SentimentLabel:
        """Classify sentiment based on score."""
        if sentiment_score >= 0.6:
            return SentimentLabel.VERY_POSITIVE
        elif sentiment_score >= 0.2:
            return SentimentLabel.POSITIVE
        elif sentiment_score >= -0.2:
            return SentimentLabel.NEUTRAL
        elif sentiment_score >= -0.6:
            return SentimentLabel.NEGATIVE
        else:
            return SentimentLabel.VERY_NEGATIVE
    
    def _calculate_confidence(
        self, text: str, keywords: Dict[str, List[str]], metadata: Optional[Dict[str, Any]]
    ) -> float:
        """Calculate confidence in sentiment analysis."""
        confidence_factors = []
        
        # Text length factor
        text_length = len(text.split())
        if text_length >= 50:
            confidence_factors.append(0.9)
        elif text_length >= 20:
            confidence_factors.append(0.7)
        else:
            confidence_factors.append(0.4)
        
        # Keyword evidence factor
        total_keywords = len(keywords.get("positive", [])) + len(keywords.get("negative", []))
        if total_keywords >= 5:
            confidence_factors.append(0.9)
        elif total_keywords >= 2:
            confidence_factors.append(0.7)
        else:
            confidence_factors.append(0.4)
        
        # Review quality indicators
        quality_score = 0.0
        for indicator_type, indicator_words in self.QUALITY_INDICATORS.items():
            if any(word in text.lower() for word in indicator_words):
                quality_score += 0.25
        confidence_factors.append(min(1.0, quality_score))
        
        # Metadata consistency (if rating provided)
        if metadata and "rating" in metadata:
            rating = metadata["rating"]
            sentiment_score = self._calculate_base_sentiment(text)[0] - self._calculate_base_sentiment(text)[1]
            
            # Check if rating aligns with sentiment
            if (rating >= 4 and sentiment_score > 0) or (rating <= 2 and sentiment_score < 0):
                confidence_factors.append(0.9)
            else:
                confidence_factors.append(0.5)
        
        return np.mean(confidence_factors) if confidence_factors else 0.5
    
    def _calculate_medical_satisfaction(
        self, sentiment_score: float, aspect_sentiments: Dict[str, float], keywords: Dict[str, List[str]]
    ) -> float:
        """Calculate medical-specific satisfaction score."""
        satisfaction_components = []
        
        # Overall sentiment component
        satisfaction_components.append((sentiment_score + 1) / 2)  # Normalize to 0-1
        
        # Doctor/treatment satisfaction (weighted higher)
        if "doctor" in aspect_sentiments:
            satisfaction_components.append((aspect_sentiments["doctor"] + 1) / 2 * 1.5)
        if "treatment" in aspect_sentiments:
            satisfaction_components.append((aspect_sentiments["treatment"] + 1) / 2 * 1.3)
        
        # Professional care indicators
        professional_keywords = ["professional", "knowledgeable", "experienced", "skilled"]
        professional_count = sum(1 for kw in keywords.get("positive", []) if kw in professional_keywords)
        if professional_count > 0:
            satisfaction_components.append(0.8 + (professional_count * 0.05))
        
        # Calculate weighted average
        if satisfaction_components:
            return round(np.mean(satisfaction_components), 3)
        else:
            return round((sentiment_score + 1) / 2, 3)
    
    def _estimate_recommendation_likelihood(
        self, sentiment_score: float, text: str, metadata: Optional[Dict[str, Any]]
    ) -> float:
        """Estimate likelihood of recommending the practice."""
        recommendation_score = (sentiment_score + 1) / 2  # Base score 0-1
        
        # Direct recommendation mentions
        recommend_patterns = [
            r"\bwould\s+recommend\b",
            r"\bhighly\s+recommend\b",
            r"\bdefinitely\s+recommend\b",
            r"\bwould\s+not\s+recommend\b",
            r"\bdon't\s+recommend\b",
            r"\bavoid\b",
        ]
        
        for pattern in recommend_patterns[:3]:  # Positive patterns
            if re.search(pattern, text, re.IGNORECASE):
                recommendation_score = max(recommendation_score, 0.9)
                break
        
        for pattern in recommend_patterns[3:]:  # Negative patterns
            if re.search(pattern, text, re.IGNORECASE):
                recommendation_score = min(recommendation_score, 0.1)
                break
        
        # Rating influence
        if metadata and "rating" in metadata:
            rating = metadata["rating"]
            rating_factor = rating / 5.0
            recommendation_score = (recommendation_score + rating_factor) / 2
        
        return round(recommendation_score, 3)
    
    def analyze_practice_sentiment(
        self, reviews: List[Dict[str, Any]], practice_id: str
    ) -> PracticeSentiment:
        """
        Analyze aggregated sentiment for a medical practice.
        
        Args:
            reviews: List of review dictionaries with 'text' and optional metadata
            practice_id: Identifier for the practice
            
        Returns:
            PracticeSentiment object with aggregated analysis
        """
        if not reviews:
            return PracticeSentiment(
                practice_id=practice_id,
                overall_sentiment=SentimentLabel.NEUTRAL,
                average_rating=0.0,
                total_reviews=0,
                sentiment_distribution={label: 0 for label in SentimentLabel},
                trend="stable"
            )
        
        # Analyze individual reviews
        sentiment_scores = []
        sentiment_distribution = defaultdict(int)
        aspect_scores = defaultdict(list)
        ratings = []
        
        for review in reviews:
            score = self.analyze_review(review.get("text", ""), review.get("metadata"))
            sentiment_scores.append(score)
            sentiment_distribution[score.overall_sentiment] += 1
            
            # Collect aspect scores
            for aspect, aspect_score in score.aspect_sentiments.items():
                aspect_scores[aspect].append(aspect_score)
            
            # Collect ratings if available
            if review.get("metadata", {}).get("rating"):
                ratings.append(review["metadata"]["rating"])
        
        # Calculate aggregated metrics
        avg_sentiment = np.mean([s.sentiment_score for s in sentiment_scores])
        avg_rating = np.mean(ratings) if ratings else 0.0
        
        # Determine overall sentiment
        if avg_sentiment >= 0.3:
            overall_sentiment = SentimentLabel.POSITIVE
        elif avg_sentiment >= -0.3:
            overall_sentiment = SentimentLabel.NEUTRAL
        else:
            overall_sentiment = SentimentLabel.NEGATIVE
        
        # Calculate trend (simplified - would need temporal analysis for real trend)
        trend = self._calculate_trend(reviews, sentiment_scores)
        
        # Identify top positive and negative aspects
        positive_aspects = []
        negative_aspects = []
        
        for aspect, scores in aspect_scores.items():
            avg_aspect_score = np.mean(scores)
            if avg_aspect_score > 0.2:
                positive_aspects.append((aspect, avg_aspect_score))
            elif avg_aspect_score < -0.2:
                negative_aspects.append((aspect, avg_aspect_score))
        
        positive_aspects.sort(key=lambda x: x[1], reverse=True)
        negative_aspects.sort(key=lambda x: x[1])
        
        # Calculate patient satisfaction
        satisfaction_scores = [s.medical_satisfaction for s in sentiment_scores if s.medical_satisfaction]
        patient_satisfaction = np.mean(satisfaction_scores) if satisfaction_scores else 0.5
        
        return PracticeSentiment(
            practice_id=practice_id,
            overall_sentiment=overall_sentiment,
            average_rating=round(avg_rating, 2),
            total_reviews=len(reviews),
            sentiment_distribution=dict(sentiment_distribution),
            trend=trend,
            top_positive_aspects=positive_aspects[:5],
            top_negative_aspects=negative_aspects[:5],
            patient_satisfaction_score=round(patient_satisfaction, 3)
        )
    
    def _calculate_trend(self, reviews: List[Dict[str, Any]], sentiment_scores: List[SentimentScore]) -> str:
        """Calculate sentiment trend over time."""
        # Simple implementation - would need dates for real trend analysis
        if len(sentiment_scores) < 10:
            return "stable"
        
        # Compare first half vs second half
        mid_point = len(sentiment_scores) // 2
        first_half_avg = np.mean([s.sentiment_score for s in sentiment_scores[:mid_point]])
        second_half_avg = np.mean([s.sentiment_score for s in sentiment_scores[mid_point:]])
        
        difference = second_half_avg - first_half_avg
        
        if difference > 0.1:
            return "improving"
        elif difference < -0.1:
            return "declining"
        else:
            return "stable"
    
    def compare_practices(
        self, practice_sentiments: List[PracticeSentiment]
    ) -> Dict[str, Any]:
        """
        Compare sentiment across multiple practices for competitive analysis.
        
        Args:
            practice_sentiments: List of PracticeSentiment objects
            
        Returns:
            Competitive analysis results
        """
        if not practice_sentiments:
            return {}
        
        # Calculate rankings
        satisfaction_ranking = sorted(
            practice_sentiments,
            key=lambda p: p.patient_satisfaction_score,
            reverse=True
        )
        
        rating_ranking = sorted(
            practice_sentiments,
            key=lambda p: p.average_rating,
            reverse=True
        )
        
        # Calculate competitive positions
        for i, practice in enumerate(satisfaction_ranking):
            practice.competitive_position = 1 - (i / len(satisfaction_ranking))
        
        # Aggregate insights
        return {
            "total_practices": len(practice_sentiments),
            "average_satisfaction": np.mean([p.patient_satisfaction_score for p in practice_sentiments]),
            "satisfaction_leaders": [
                {
                    "practice_id": p.practice_id,
                    "satisfaction_score": p.patient_satisfaction_score,
                    "average_rating": p.average_rating
                }
                for p in satisfaction_ranking[:3]
            ],
            "common_positive_aspects": self._aggregate_aspects(
                [p.top_positive_aspects for p in practice_sentiments]
            ),
            "common_negative_aspects": self._aggregate_aspects(
                [p.top_negative_aspects for p in practice_sentiments]
            ),
            "sentiment_distribution": self._aggregate_sentiment_distribution(practice_sentiments)
        }
    
    def _aggregate_aspects(self, aspect_lists: List[List[Tuple[str, float]]]) -> List[Tuple[str, float]]:
        """Aggregate aspects across multiple practices."""
        aspect_counts = Counter()
        aspect_scores = defaultdict(list)
        
        for aspects in aspect_lists:
            for aspect, score in aspects:
                aspect_counts[aspect] += 1
                aspect_scores[aspect].append(abs(score))
        
        # Calculate weighted scores
        aggregated = []
        for aspect, count in aspect_counts.most_common(10):
            avg_score = np.mean(aspect_scores[aspect])
            weighted_score = avg_score * (count / len(aspect_lists))
            aggregated.append((aspect, weighted_score))
        
        return aggregated
    
    def _aggregate_sentiment_distribution(
        self, practice_sentiments: List[PracticeSentiment]
    ) -> Dict[str, float]:
        """Aggregate sentiment distribution across practices."""
        total_distribution = defaultdict(int)
        total_reviews = 0
        
        for practice in practice_sentiments:
            for sentiment, count in practice.sentiment_distribution.items():
                total_distribution[sentiment.value] += count
                total_reviews += count
        
        # Convert to percentages
        if total_reviews > 0:
            return {
                sentiment: (count / total_reviews) * 100
                for sentiment, count in total_distribution.items()
            }
        else:
            return {}