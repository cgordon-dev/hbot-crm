"""
NLP API Endpoints

FastAPI endpoints for NLP services including text analysis, sentiment analysis,
HBOT scoring, and machine learning predictions.
"""

from typing import List, Dict, Optional, Any
from datetime import datetime
from fastapi import APIRouter, HTTPException, Depends, BackgroundTasks, Query
from pydantic import BaseModel, Field, validator
from sqlalchemy.ext.asyncio import AsyncSession
import asyncio
from concurrent.futures import ThreadPoolExecutor

from app.api.deps import get_db, get_current_user
from app.core.logging import get_logger
from app.models.api import User
from app.nlp.spacy_pipeline import get_medical_pipeline
from app.nlp.hbot_scoring import HBOTScoringEngine
from app.nlp.sentiment_analysis import SentimentAnalyzer
from app.nlp.medical_classifier import MedicalTextClassifier
from app.nlp.text_processors import TextProcessor
from app.nlp.ml_models import LeadConversionPredictor
from app.services.lead_service import cache

logger = get_logger(__name__)

router = APIRouter()

# Thread pool for CPU-intensive NLP operations
executor = ThreadPoolExecutor(max_workers=4)


# Request/Response Models
class TextAnalysisRequest(BaseModel):
    """Request model for text analysis."""
    text: str = Field(..., description="Text to analyze", min_length=1, max_length=50000)
    analysis_types: List[str] = Field(
        default=["entities", "keywords", "classification"],
        description="Types of analysis to perform"
    )
    include_medical_entities: bool = Field(default=True, description="Extract medical entities")
    include_hbot_score: bool = Field(default=True, description="Calculate HBOT relevance")
    
    @validator('analysis_types')
    def validate_analysis_types(cls, v):
        valid_types = {"entities", "keywords", "classification", "sentiment", "features"}
        invalid = set(v) - valid_types
        if invalid:
            raise ValueError(f"Invalid analysis types: {invalid}")
        return v


class BatchTextAnalysisRequest(BaseModel):
    """Request model for batch text analysis."""
    texts: List[str] = Field(..., description="List of texts to analyze", min_items=1, max_items=100)
    analysis_types: List[str] = Field(
        default=["entities", "keywords"],
        description="Types of analysis to perform"
    )
    parallel: bool = Field(default=True, description="Process in parallel")


class SentimentAnalysisRequest(BaseModel):
    """Request model for sentiment analysis."""
    text: str = Field(..., description="Review text to analyze", min_length=1, max_length=10000)
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="Additional metadata")
    include_aspects: bool = Field(default=True, description="Include aspect-based sentiment")


class PracticeSentimentRequest(BaseModel):
    """Request model for practice sentiment analysis."""
    practice_id: str = Field(..., description="Practice identifier")
    reviews: List[Dict[str, Any]] = Field(..., description="List of reviews", min_items=1)
    include_competitive: bool = Field(default=False, description="Include competitive analysis")


class HBOTScoringRequest(BaseModel):
    """Request model for HBOT scoring."""
    text: str = Field(..., description="Text to score", min_length=1, max_length=50000)
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="Additional metadata")
    include_recommendations: bool = Field(default=True, description="Include recommendations")


class MedicalClassificationRequest(BaseModel):
    """Request model for medical text classification."""
    text: str = Field(..., description="Medical text to classify", min_length=1, max_length=50000)
    metadata: Optional[Dict[str, Any]] = Field(default=None, description="Additional metadata")
    include_hbot_relevance: bool = Field(default=True, description="Calculate HBOT relevance")


class LeadPredictionRequest(BaseModel):
    """Request model for lead conversion prediction."""
    lead_data: Dict[str, Any] = Field(..., description="Lead data for prediction")
    model_name: str = Field(default="random_forest", description="Model to use")
    threshold: float = Field(default=0.5, description="Prediction threshold", ge=0.0, le=1.0)
    include_features: bool = Field(default=False, description="Include feature contributions")


class ModelTrainingRequest(BaseModel):
    """Request model for model training."""
    dataset_id: str = Field(..., description="Dataset identifier")
    model_name: str = Field(default="random_forest", description="Model type to train")
    feature_categories: Optional[List[str]] = Field(default=None, description="Feature categories")
    test_size: float = Field(default=0.2, description="Test set size", ge=0.1, le=0.5)


# Response Models
class TextAnalysisResponse(BaseModel):
    """Response model for text analysis."""
    request_id: str
    timestamp: datetime
    text_length: int
    analysis_results: Dict[str, Any]
    processing_time_ms: float


class SentimentAnalysisResponse(BaseModel):
    """Response model for sentiment analysis."""
    request_id: str
    timestamp: datetime
    overall_sentiment: str
    sentiment_score: float
    confidence: float
    positive_score: float
    negative_score: float
    aspect_sentiments: Optional[Dict[str, float]] = None
    keywords: Dict[str, List[str]]
    medical_satisfaction: Optional[float] = None
    recommendation_likelihood: Optional[float] = None


class HBOTScoringResponse(BaseModel):
    """Response model for HBOT scoring."""
    request_id: str
    timestamp: datetime
    relevance_score: float
    lead_priority: str
    scoring_components: Dict[str, float]
    matched_keywords: List[Dict[str, Any]]
    recommendations: Optional[List[str]] = None
    confidence: float


class MedicalClassificationResponse(BaseModel):
    """Response model for medical classification."""
    request_id: str
    timestamp: datetime
    primary_specialty: str
    specialty_confidence: float
    secondary_specialties: List[Dict[str, float]]
    treatment_areas: List[str]
    conditions: List[str]
    procedures: List[str]
    provider_type: str
    hbot_relevance: Optional[float] = None
    confidence_scores: Dict[str, float]


class LeadPredictionResponse(BaseModel):
    """Response model for lead prediction."""
    request_id: str
    timestamp: datetime
    prediction: int
    probability: float
    confidence: float
    prediction_class: str
    feature_contributions: Optional[Dict[str, Any]] = None


# Helper functions
def generate_request_id() -> str:
    """Generate unique request ID."""
    from uuid import uuid4
    return str(uuid4())


async def run_in_executor(func, *args, **kwargs):
    """Run CPU-intensive function in thread pool."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(executor, func, *args, **kwargs)


# API Endpoints
@router.post("/analyze", response_model=TextAnalysisResponse)
async def analyze_text(
    request: TextAnalysisRequest,
    background_tasks: BackgroundTasks,
    current_user: User = Depends(get_current_user)
):
    """
    Analyze medical text with multiple NLP techniques.
    
    Supports:
    - Medical entity extraction
    - HBOT keyword detection
    - Medical classification
    - Sentiment analysis
    - Text feature extraction
    """
    start_time = datetime.now()
    request_id = generate_request_id()
    
    try:
        # Initialize NLP components
        nlp_pipeline = get_medical_pipeline()
        
        results = {}
        
        # Process text through spaCy pipeline
        doc = await run_in_executor(nlp_pipeline.process, request.text)
        
        # Extract entities if requested
        if "entities" in request.analysis_types and request.include_medical_entities:
            medical_entities = nlp_pipeline.extract_medical_entities(doc)
            results["medical_entities"] = medical_entities
        
        # Extract keywords if requested
        if "keywords" in request.analysis_types:
            hbot_keywords = nlp_pipeline.extract_hbot_keywords(doc)
            results["hbot_keywords"] = hbot_keywords
        
        # Medical classification if requested
        if "classification" in request.analysis_types:
            classifier = MedicalTextClassifier(nlp_pipeline)
            classification = await run_in_executor(
                classifier.classify_text, request.text, None
            )
            results["classification"] = {
                "primary_specialty": classification.primary_specialty,
                "specialty_confidence": classification.specialty_confidence,
                "treatment_areas": classification.treatment_areas,
                "provider_type": classification.provider_type
            }
        
        # Sentiment analysis if requested
        if "sentiment" in request.analysis_types:
            analyzer = SentimentAnalyzer(nlp_pipeline)
            sentiment = await run_in_executor(
                analyzer.analyze_review, request.text, None
            )
            results["sentiment"] = {
                "overall_sentiment": sentiment.overall_sentiment.value,
                "sentiment_score": sentiment.sentiment_score,
                "confidence": sentiment.confidence
            }
        
        # Text features if requested
        if "features" in request.analysis_types:
            processor = TextProcessor()
            features = processor.extract_features(request.text)
            results["text_features"] = features
        
        # HBOT score if requested
        if request.include_hbot_score:
            hbot_score = nlp_pipeline.calculate_hbot_relevance(doc)
            results["hbot_relevance_score"] = hbot_score
        
        # Calculate processing time
        processing_time = (datetime.now() - start_time).total_seconds() * 1000
        
        # Log analysis in background
        background_tasks.add_task(
            log_analysis_request,
            user_id=current_user.id,
            request_id=request_id,
            analysis_type="text_analysis",
            text_length=len(request.text)
        )
        
        return TextAnalysisResponse(
            request_id=request_id,
            timestamp=datetime.now(),
            text_length=len(request.text),
            analysis_results=results,
            processing_time_ms=processing_time
        )
    
    except Exception as e:
        logger.error(f"Text analysis error: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Analysis failed: {str(e)}")


@router.post("/analyze/batch", response_model=List[TextAnalysisResponse])
async def analyze_texts_batch(
    request: BatchTextAnalysisRequest,
    background_tasks: BackgroundTasks,
    current_user: User = Depends(get_current_user)
):
    """
    Analyze multiple texts in batch for efficiency.
    
    Processes up to 100 texts in parallel with optimized batching.
    """
    if request.parallel:
        # Process in parallel
        tasks = []
        for text in request.texts:
            single_request = TextAnalysisRequest(
                text=text,
                analysis_types=request.analysis_types
            )
            task = analyze_text(single_request, background_tasks, current_user)
            tasks.append(task)
        
        results = await asyncio.gather(*tasks)
        return results
    else:
        # Process sequentially
        results = []
        for text in request.texts:
            single_request = TextAnalysisRequest(
                text=text,
                analysis_types=request.analysis_types
            )
            result = await analyze_text(single_request, background_tasks, current_user)
            results.append(result)
        
        return results


@router.post("/sentiment", response_model=SentimentAnalysisResponse)
async def analyze_sentiment(
    request: SentimentAnalysisRequest,
    current_user: User = Depends(get_current_user)
):
    """
    Analyze sentiment of medical practice reviews.
    
    Provides:
    - Overall sentiment classification
    - Aspect-based sentiment analysis
    - Medical satisfaction scoring
    - Recommendation likelihood
    """
    request_id = generate_request_id()
    
    try:
        # Initialize sentiment analyzer
        analyzer = SentimentAnalyzer()
        
        # Analyze sentiment
        result = await run_in_executor(
            analyzer.analyze_review,
            request.text,
            request.metadata
        )
        
        # Prepare response
        response = SentimentAnalysisResponse(
            request_id=request_id,
            timestamp=datetime.now(),
            overall_sentiment=result.overall_sentiment.value,
            sentiment_score=result.sentiment_score,
            confidence=result.confidence,
            positive_score=result.positive_score,
            negative_score=result.negative_score,
            keywords=result.keywords,
            medical_satisfaction=result.medical_satisfaction,
            recommendation_likelihood=result.recommendation_likelihood
        )
        
        if request.include_aspects:
            response.aspect_sentiments = result.aspect_sentiments
        
        return response
    
    except Exception as e:
        logger.error(f"Sentiment analysis error: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Analysis failed: {str(e)}")


@router.post("/sentiment/practice", response_model=Dict[str, Any])
async def analyze_practice_sentiment(
    request: PracticeSentimentRequest,
    current_user: User = Depends(get_current_user)
):
    """
    Analyze aggregated sentiment for a medical practice.
    
    Combines multiple reviews to provide:
    - Overall practice sentiment
    - Sentiment trends
    - Top positive/negative aspects
    - Patient satisfaction score
    """
    try:
        analyzer = SentimentAnalyzer()
        
        # Analyze practice sentiment
        result = await run_in_executor(
            analyzer.analyze_practice_sentiment,
            request.reviews,
            request.practice_id
        )
        
        response = {
            "practice_id": result.practice_id,
            "overall_sentiment": result.overall_sentiment.value,
            "average_rating": result.average_rating,
            "total_reviews": result.total_reviews,
            "sentiment_distribution": {
                k.value: v for k, v in result.sentiment_distribution.items()
            },
            "trend": result.trend,
            "top_positive_aspects": result.top_positive_aspects,
            "top_negative_aspects": result.top_negative_aspects,
            "patient_satisfaction_score": result.patient_satisfaction_score
        }
        
        if request.include_competitive:
            response["competitive_position"] = result.competitive_position
        
        return response
    
    except Exception as e:
        logger.error(f"Practice sentiment analysis error: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Analysis failed: {str(e)}")


@router.post("/hbot-score", response_model=HBOTScoringResponse)
async def calculate_hbot_score(
    request: HBOTScoringRequest,
    current_user: User = Depends(get_current_user)
):
    """
    Calculate HBOT relevance score for medical text.
    
    Provides:
    - Overall HBOT relevance score (0-1)
    - Lead priority classification
    - Component scores breakdown
    - Matched HBOT keywords
    - Actionable recommendations
    """
    request_id = generate_request_id()
    
    try:
        # Initialize HBOT scoring engine
        scorer = HBOTScoringEngine()
        
        # Calculate score
        result = await run_in_executor(
            scorer.score_text,
            request.text,
            request.metadata
        )
        
        # Prepare response
        response = HBOTScoringResponse(
            request_id=request_id,
            timestamp=datetime.now(),
            relevance_score=result.relevance_score,
            lead_priority=result.lead_priority,
            scoring_components=result.scoring_components,
            matched_keywords=result.matched_keywords,
            confidence=result.confidence
        )
        
        if request.include_recommendations:
            response.recommendations = result.recommendations
        
        # Cache result for 1 hour
        cache_key = f"hbot_score:{hash(request.text)}"
        await cache.set(cache_key, response.dict(), expire=3600)
        
        return response
    
    except Exception as e:
        logger.error(f"HBOT scoring error: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Scoring failed: {str(e)}")


@router.post("/classify", response_model=MedicalClassificationResponse)
async def classify_medical_text(
    request: MedicalClassificationRequest,
    current_user: User = Depends(get_current_user)
):
    """
    Classify medical text to extract specialties and attributes.
    
    Extracts:
    - Medical specialties with confidence
    - Treatment areas
    - Medical conditions
    - Procedures
    - Provider type
    - Insurance/payment information
    """
    request_id = generate_request_id()
    
    try:
        # Initialize classifier
        classifier = MedicalTextClassifier()
        
        # Classify text
        result = await run_in_executor(
            classifier.classify_text,
            request.text,
            request.metadata
        )
        
        # Prepare response
        response = MedicalClassificationResponse(
            request_id=request_id,
            timestamp=datetime.now(),
            primary_specialty=result.primary_specialty,
            specialty_confidence=result.specialty_confidence,
            secondary_specialties=[
                {"specialty": spec, "confidence": conf}
                for spec, conf in result.secondary_specialties
            ],
            treatment_areas=result.treatment_areas,
            conditions=result.conditions[:10],  # Limit to top 10
            procedures=result.procedures[:10],  # Limit to top 10
            provider_type=result.provider_type,
            confidence_scores=result.confidence_scores
        )
        
        if request.include_hbot_relevance:
            response.hbot_relevance = classifier.extract_hbot_relevance(result)
        
        return response
    
    except Exception as e:
        logger.error(f"Medical classification error: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Classification failed: {str(e)}")


@router.post("/predict/lead-conversion", response_model=LeadPredictionResponse)
async def predict_lead_conversion(
    request: LeadPredictionRequest,
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Predict lead conversion probability using ML models.
    
    Returns:
    - Conversion prediction (0 or 1)
    - Probability score (0-1)
    - Confidence level
    - Prediction class
    - Feature contributions (optional)
    """
    request_id = generate_request_id()
    
    try:
        # Initialize predictor
        predictor = LeadConversionPredictor()
        
        # Load model if not already loaded
        if request.model_name not in predictor.trained_models:
            await run_in_executor(predictor.load_models, [request.model_name])
        
        # Prepare data
        import pandas as pd
        lead_df = pd.DataFrame([request.lead_data])
        
        # Make prediction
        predictions = await run_in_executor(
            predictor.predict,
            lead_df,
            request.model_name,
            request.threshold,
            request.include_features
        )
        
        if not predictions:
            raise ValueError("No prediction generated")
        
        prediction = predictions[0]
        
        # Prepare response
        response = LeadPredictionResponse(
            request_id=request_id,
            timestamp=datetime.now(),
            prediction=prediction.prediction,
            probability=prediction.probability,
            confidence=prediction.confidence,
            prediction_class=prediction.prediction_class
        )
        
        if request.include_features and prediction.feature_contributions:
            response.feature_contributions = prediction.feature_contributions
        
        return response
    
    except Exception as e:
        logger.error(f"Lead prediction error: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Prediction failed: {str(e)}")


@router.get("/models", response_model=List[Dict[str, Any]])
async def list_available_models(
    current_user: User = Depends(get_current_user)
):
    """List available ML models with their information."""
    try:
        predictor = LeadConversionPredictor()
        await run_in_executor(predictor.load_models)
        
        models = []
        for model_name in predictor.trained_models:
            model_info = predictor.get_model_info(model_name)
            models.append(model_info)
        
        return models
    
    except Exception as e:
        logger.error(f"Error listing models: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Failed to list models: {str(e)}")


@router.post("/models/train")
async def train_model(
    request: ModelTrainingRequest,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Train a new ML model (admin only).
    
    This endpoint initiates model training as a background task.
    """
    # Check admin permissions
    if not current_user.is_superuser:
        raise HTTPException(status_code=403, detail="Admin access required")
    
    # Add training task to background
    background_tasks.add_task(
        train_model_background,
        dataset_id=request.dataset_id,
        model_name=request.model_name,
        feature_categories=request.feature_categories,
        test_size=request.test_size,
        user_id=current_user.id
    )
    
    return {
        "message": "Model training initiated",
        "model_name": request.model_name,
        "dataset_id": request.dataset_id
    }


@router.get("/processing/status/{request_id}")
async def get_processing_status(
    request_id: str,
    current_user: User = Depends(get_current_user)
):
    """Get status of a processing request."""
    # Check cache for result
    cache_key = f"nlp_status:{request_id}"
    status = await cache.get(cache_key)
    
    if not status:
        raise HTTPException(status_code=404, detail="Request not found")
    
    return status


# Background tasks
async def log_analysis_request(
    user_id: int,
    request_id: str,
    analysis_type: str,
    text_length: int
):
    """Log NLP analysis request for monitoring."""
    logger.info(f"NLP analysis: user={user_id}, type={analysis_type}, length={text_length}")
    
    # Store status in cache
    status = {
        "request_id": request_id,
        "user_id": user_id,
        "analysis_type": analysis_type,
        "status": "completed",
        "timestamp": datetime.now().isoformat()
    }
    
    cache_key = f"nlp_status:{request_id}"
    await cache.set(cache_key, status, expire=3600)  # 1 hour


async def train_model_background(
    dataset_id: str,
    model_name: str,
    feature_categories: Optional[List[str]],
    test_size: float,
    user_id: int
):
    """Background task for model training."""
    try:
        logger.info(f"Starting model training: {model_name} for user {user_id}")
        
        # Here you would:
        # 1. Load dataset from database
        # 2. Prepare features
        # 3. Train model
        # 4. Save model and metrics
        # 5. Update training status
        
        # This is a placeholder implementation
        await asyncio.sleep(5)  # Simulate training
        
        logger.info(f"Model training completed: {model_name}")
    
    except Exception as e:
        logger.error(f"Model training failed: {str(e)}")


# Rate limiting decorator (example)
from functools import wraps
from fastapi import Request
import time

rate_limit_cache = {}

def rate_limit(max_calls: int = 100, window_seconds: int = 60):
    """Rate limiting decorator for NLP endpoints."""
    def decorator(func):
        @wraps(func)
        async def wrapper(request: Request, *args, **kwargs):
            # Get client IP
            client_ip = request.client.host
            
            # Check rate limit
            current_time = time.time()
            cache_key = f"rate_limit:{client_ip}:{func.__name__}"
            
            if cache_key in rate_limit_cache:
                calls, window_start = rate_limit_cache[cache_key]
                
                if current_time - window_start < window_seconds:
                    if calls >= max_calls:
                        raise HTTPException(
                            status_code=429,
                            detail=f"Rate limit exceeded. Max {max_calls} calls per {window_seconds} seconds."
                        )
                    rate_limit_cache[cache_key] = (calls + 1, window_start)
                else:
                    rate_limit_cache[cache_key] = (1, current_time)
            else:
                rate_limit_cache[cache_key] = (1, current_time)
            
            return await func(request, *args, **kwargs)
        
        return wrapper
    return decorator