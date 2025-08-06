"""
NLP Processing Tasks

Asynchronous Celery tasks for large-scale NLP processing including
batch text analysis, model training, and sentiment monitoring.
"""

import asyncio
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
import pandas as pd
import numpy as np
from sqlalchemy import select, update, func
from sqlalchemy.ext.asyncio import AsyncSession

from app.celery import celery_app
from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.session import async_session_maker
from app.models.clinic import Clinic
from app.models.review import Review
from app.models.lead import Lead
from app.tasks.base import BatchETLTask, ETLProcessingError
from app.nlp.spacy_pipeline import get_medical_pipeline
from app.nlp.hbot_scoring import HBOTScoringEngine
from app.nlp.sentiment_analysis import SentimentAnalyzer
from app.nlp.medical_classifier import MedicalTextClassifier
from app.nlp.text_processors import TextProcessor
from app.nlp.ml_models import LeadConversionPredictor

logger = get_logger(__name__)


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.nlp.analyze_clinic_descriptions",
    max_retries=2,
    default_retry_delay=300,
)
def analyze_clinic_descriptions(
    self,
    clinic_ids: Optional[List[int]] = None,
    batch_size: int = 100,
    update_database: bool = True
) -> Dict[str, Any]:
    """
    Analyze clinic descriptions for medical classification and HBOT relevance.
    
    Args:
        clinic_ids: Specific clinic IDs to analyze (None for all)
        batch_size: Number of clinics to process per batch
        update_database: Whether to update analysis results in database
        
    Returns:
        Analysis statistics and results
    """
    async def _analyze_descriptions():
        async with async_session_maker() as session:
            logger.info("Starting clinic description analysis")
            
            # Initialize NLP components
            nlp_pipeline = get_medical_pipeline()
            classifier = MedicalTextClassifier(nlp_pipeline)
            hbot_scorer = HBOTScoringEngine(nlp_pipeline)
            
            # Build query
            query = select(Clinic).where(
                Clinic.is_active == True,
                Clinic.description.isnot(None)
            )
            
            if clinic_ids:
                query = query.where(Clinic.id.in_(clinic_ids))
            
            result = await session.execute(query)
            clinics = result.scalars().all()
            
            logger.info(f"Analyzing descriptions for {len(clinics)} clinics")
            
            stats = {
                "total_clinics": len(clinics),
                "processed": 0,
                "high_hbot_relevance": 0,
                "specialty_distribution": {},
                "average_hbot_score": 0.0,
                "classification_results": []
            }
            
            total_hbot_score = 0.0
            
            # Process in batches
            for i in range(0, len(clinics), batch_size):
                batch = clinics[i:i + batch_size]
                
                for clinic in batch:
                    try:
                        text = clinic.description
                        
                        # Medical classification
                        classification = classifier.classify_text(text, {
                            "specialty": clinic.primary_taxonomy,
                            "name": clinic.name
                        })
                        
                        # HBOT scoring
                        hbot_score = hbot_scorer.score_text(text, {
                            "specialty": classification.primary_specialty,
                            "location": f"{clinic.city}, {clinic.state}"
                        })
                        
                        # Update statistics
                        stats["processed"] += 1
                        total_hbot_score += hbot_score.relevance_score
                        
                        if hbot_score.relevance_score >= 0.7:
                            stats["high_hbot_relevance"] += 1
                        
                        # Track specialty distribution
                        specialty = classification.primary_specialty
                        stats["specialty_distribution"][specialty] = \
                            stats["specialty_distribution"].get(specialty, 0) + 1
                        
                        # Store result
                        result_data = {
                            "clinic_id": clinic.id,
                            "npi": clinic.npi,
                            "name": clinic.name,
                            "primary_specialty": classification.primary_specialty,
                            "specialty_confidence": classification.specialty_confidence,
                            "hbot_relevance_score": hbot_score.relevance_score,
                            "hbot_lead_priority": hbot_score.lead_priority,
                            "treatment_areas": classification.treatment_areas,
                            "top_conditions": classification.conditions[:5],
                            "provider_type": classification.provider_type
                        }
                        
                        stats["classification_results"].append(result_data)
                        
                        # Update database if requested
                        if update_database:
                            nlp_metadata = {
                                "classification": {
                                    "primary_specialty": classification.primary_specialty,
                                    "secondary_specialties": [s[0] for s in classification.secondary_specialties],
                                    "treatment_areas": classification.treatment_areas,
                                    "provider_type": classification.provider_type,
                                    "conditions": classification.conditions[:10],
                                    "procedures": classification.procedures[:10]
                                },
                                "hbot_scoring": {
                                    "relevance_score": hbot_score.relevance_score,
                                    "lead_priority": hbot_score.lead_priority,
                                    "matched_keywords": hbot_score.matched_keywords[:5],
                                    "scoring_components": hbot_score.scoring_components
                                },
                                "analyzed_at": datetime.utcnow().isoformat()
                            }
                            
                            await session.execute(
                                update(Clinic)
                                .where(Clinic.id == clinic.id)
                                .values(
                                    nlp_metadata=nlp_metadata,
                                    hbot_relevance_nlp=hbot_score.relevance_score,
                                    medical_specialty_nlp=classification.primary_specialty,
                                    last_nlp_analysis=datetime.utcnow()
                                )
                            )
                        
                    except Exception as e:
                        logger.error(f"Error analyzing clinic {clinic.id}: {str(e)}")
                        self.record_error(f"Analysis failed for clinic {clinic.id}: {str(e)}")
                
                # Update progress
                self.update_progress(
                    min(i + batch_size, len(clinics)),
                    len(clinics),
                    f"Analyzed {stats['processed']} clinic descriptions"
                )
                
                # Commit batch
                if update_database:
                    await session.commit()
            
            # Calculate final statistics
            if stats["processed"] > 0:
                stats["average_hbot_score"] = total_hbot_score / stats["processed"]
            
            logger.info(f"Clinic description analysis completed: {stats}")
            return stats
    
    return asyncio.run(_analyze_descriptions())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.nlp.analyze_reviews_sentiment",
    max_retries=2,
    default_retry_delay=300,
)
def analyze_reviews_sentiment(
    self,
    clinic_ids: Optional[List[int]] = None,
    days_back: int = 365,
    batch_size: int = 500,
    update_database: bool = True
) -> Dict[str, Any]:
    """
    Analyze sentiment of clinic reviews for competitive intelligence.
    
    Args:
        clinic_ids: Specific clinic IDs to analyze (None for all)
        days_back: How many days of reviews to analyze
        batch_size: Number of reviews to process per batch
        update_database: Whether to update sentiment in database
        
    Returns:
        Sentiment analysis statistics
    """
    async def _analyze_sentiment():
        async with async_session_maker() as session:
            logger.info("Starting review sentiment analysis")
            
            # Initialize sentiment analyzer
            analyzer = SentimentAnalyzer()
            
            # Build query for reviews
            since_date = datetime.utcnow() - timedelta(days=days_back)
            query = select(Review).where(
                Review.review_date >= since_date,
                Review.review_text.isnot(None)
            )
            
            if clinic_ids:
                query = query.where(Review.clinic_id.in_(clinic_ids))
            
            result = await session.execute(query)
            reviews = result.scalars().all()
            
            logger.info(f"Analyzing sentiment for {len(reviews)} reviews")
            
            stats = {
                "total_reviews": len(reviews),
                "processed": 0,
                "sentiment_distribution": {
                    "very_positive": 0,
                    "positive": 0,
                    "neutral": 0,
                    "negative": 0,
                    "very_negative": 0
                },
                "average_sentiment_score": 0.0,
                "average_confidence": 0.0,
                "aspect_summary": {},
                "clinic_sentiments": {}
            }
            
            total_sentiment = 0.0
            total_confidence = 0.0
            aspect_scores = {}
            
            # Process in batches
            for i in range(0, len(reviews), batch_size):
                batch = reviews[i:i + batch_size]
                
                for review in batch:
                    try:
                        # Analyze sentiment
                        sentiment_result = analyzer.analyze_review(
                            review.review_text,
                            {
                                "rating": review.rating,
                                "date": review.review_date
                            }
                        )
                        
                        # Update statistics
                        stats["processed"] += 1
                        total_sentiment += sentiment_result.sentiment_score
                        total_confidence += sentiment_result.confidence
                        
                        # Update distribution
                        sentiment_label = sentiment_result.overall_sentiment.value
                        stats["sentiment_distribution"][sentiment_label] += 1
                        
                        # Track aspects
                        for aspect, score in sentiment_result.aspect_sentiments.items():
                            if aspect not in aspect_scores:
                                aspect_scores[aspect] = []
                            aspect_scores[aspect].append(score)
                        
                        # Track by clinic
                        clinic_id = str(review.clinic_id)
                        if clinic_id not in stats["clinic_sentiments"]:
                            stats["clinic_sentiments"][clinic_id] = {
                                "reviews": 0,
                                "total_sentiment": 0.0,
                                "sentiments": []
                            }
                        
                        clinic_stats = stats["clinic_sentiments"][clinic_id]
                        clinic_stats["reviews"] += 1
                        clinic_stats["total_sentiment"] += sentiment_result.sentiment_score
                        clinic_stats["sentiments"].append(sentiment_result.sentiment_score)
                        
                        # Update database if requested
                        if update_database:
                            sentiment_metadata = {
                                "overall_sentiment": sentiment_label,
                                "sentiment_score": sentiment_result.sentiment_score,
                                "confidence": sentiment_result.confidence,
                                "positive_score": sentiment_result.positive_score,
                                "negative_score": sentiment_result.negative_score,
                                "aspect_sentiments": sentiment_result.aspect_sentiments,
                                "keywords": sentiment_result.keywords,
                                "medical_satisfaction": sentiment_result.medical_satisfaction,
                                "analyzed_at": datetime.utcnow().isoformat()
                            }
                            
                            await session.execute(
                                update(Review)
                                .where(Review.id == review.id)
                                .values(
                                    sentiment_metadata=sentiment_metadata,
                                    sentiment_score=sentiment_result.sentiment_score,
                                    sentiment_label=sentiment_label,
                                    last_sentiment_analysis=datetime.utcnow()
                                )
                            )
                        
                    except Exception as e:
                        logger.error(f"Error analyzing review {review.id}: {str(e)}")
                        self.record_error(f"Sentiment analysis failed for review {review.id}: {str(e)}")
                
                # Update progress
                self.update_progress(
                    min(i + batch_size, len(reviews)),
                    len(reviews),
                    f"Analyzed sentiment for {stats['processed']} reviews"
                )
                
                # Commit batch
                if update_database:
                    await session.commit()
            
            # Calculate final statistics
            if stats["processed"] > 0:
                stats["average_sentiment_score"] = total_sentiment / stats["processed"]
                stats["average_confidence"] = total_confidence / stats["processed"]
            
            # Calculate aspect summaries
            for aspect, scores in aspect_scores.items():
                stats["aspect_summary"][aspect] = {
                    "average_score": np.mean(scores),
                    "std_dev": np.std(scores),
                    "count": len(scores)
                }
            
            # Calculate clinic averages
            for clinic_id, clinic_data in stats["clinic_sentiments"].items():
                if clinic_data["reviews"] > 0:
                    clinic_data["average_sentiment"] = \
                        clinic_data["total_sentiment"] / clinic_data["reviews"]
                    clinic_data["sentiment_std"] = np.std(clinic_data["sentiments"])
                    del clinic_data["sentiments"]  # Remove raw data for space
            
            logger.info(f"Review sentiment analysis completed: {stats}")
            return stats
    
    return asyncio.run(_analyze_sentiment())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.nlp.train_lead_conversion_model",
    max_retries=1,
    default_retry_delay=600,
)
def train_lead_conversion_model(
    self,
    training_data_query: Optional[Dict[str, Any]] = None,
    model_name: str = "random_forest",
    feature_categories: Optional[List[str]] = None,
    test_size: float = 0.2
) -> Dict[str, Any]:
    """
    Train machine learning model for lead conversion prediction.
    
    Args:
        training_data_query: Query parameters for training data
        model_name: Type of model to train
        feature_categories: Feature categories to use
        test_size: Test set size for evaluation
        
    Returns:
        Model training results and performance metrics
    """
    async def _train_model():
        async with async_session_maker() as session:
            logger.info(f"Starting {model_name} model training")
            
            # Build query for training data
            query = select(Lead).where(
                Lead.conversion_status.isnot(None)  # Only labeled data
            )
            
            if training_data_query:
                # Apply additional filters
                if "date_from" in training_data_query:
                    query = query.where(Lead.created_at >= training_data_query["date_from"])
                if "date_to" in training_data_query:
                    query = query.where(Lead.created_at <= training_data_query["date_to"])
            
            result = await session.execute(query)
            leads = result.scalars().all()
            
            if len(leads) < 100:
                raise ETLProcessingError("Insufficient training data (minimum 100 samples required)")
            
            logger.info(f"Loading {len(leads)} leads for training")
            
            # Prepare training data
            training_data = []
            for lead in leads:
                # Extract features
                features = {
                    # Demographic features
                    "state": lead.state,
                    "city_size": lead.city_population_category,
                    "zip_income_level": lead.zip_income_level,
                    
                    # Specialty features
                    "primary_specialty": lead.primary_specialty or "unknown",
                    "has_wound_care": lead.has_wound_care_specialty,
                    "specialty_hbot_score": lead.specialty_hbot_score or 0.0,
                    
                    # Practice features
                    "practice_size": lead.practice_size_category,
                    "medicare_volume": lead.medicare_service_volume or 0,
                    
                    # Digital features
                    "has_website": bool(lead.website),
                    "online_reviews_count": lead.total_reviews or 0,
                    "average_rating": lead.average_rating or 0.0,
                    
                    # Operational features
                    "accepts_medicare": lead.accepts_medicare,
                    "has_email": bool(lead.email),
                    "has_phone": bool(lead.phone),
                    
                    # HBOT features
                    "hbot_relevance_score": lead.hbot_relevance_score or 0.0,
                    
                    # Target
                    "converted": int(lead.conversion_status == "converted")
                }
                
                training_data.append(features)
            
            # Convert to DataFrame
            df = pd.DataFrame(training_data)
            
            # Initialize predictor
            predictor = LeadConversionPredictor()
            
            # Train model
            logger.info(f"Training {model_name} model with {len(df)} samples")
            performance = predictor.train_model(
                df,
                target_column="converted",
                model_name=model_name,
                feature_categories=feature_categories,
                test_size=test_size,
                cross_validate=True
            )
            
            # Save model
            predictor.save_models([model_name])
            
            # Prepare results
            results = {
                "model_name": model_name,
                "training_samples": len(df),
                "test_size": test_size,
                "performance": {
                    "accuracy": performance.accuracy,
                    "precision": performance.precision,
                    "recall": performance.recall,
                    "f1_score": performance.f1_score,
                    "roc_auc": performance.roc_auc
                },
                "cross_validation_scores": performance.cross_val_scores,
                "feature_importance": performance.feature_importance,
                "confusion_matrix": performance.confusion_matrix.tolist(),
                "trained_at": datetime.utcnow().isoformat()
            }
            
            logger.info(f"Model training completed: {results}")
            return results
    
    return asyncio.run(_train_model())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.nlp.batch_lead_scoring_predictions",
    max_retries=2,
    default_retry_delay=300,
)
def batch_lead_scoring_predictions(
    self,
    lead_ids: Optional[List[int]] = None,
    model_name: str = "random_forest",
    batch_size: int = 1000,
    update_database: bool = True
) -> Dict[str, Any]:
    """
    Generate lead conversion predictions in batch.
    
    Args:
        lead_ids: Specific lead IDs to score (None for all unscored)
        model_name: Model to use for predictions
        batch_size: Number of leads to process per batch
        update_database: Whether to update predictions in database
        
    Returns:
        Prediction statistics and results
    """
    async def _generate_predictions():
        async with async_session_maker() as session:
            logger.info("Starting batch lead scoring predictions")
            
            # Initialize predictor
            predictor = LeadConversionPredictor()
            predictor.load_models([model_name])
            
            # Build query
            query = select(Lead).where(
                Lead.is_active == True
            )
            
            if lead_ids:
                query = query.where(Lead.id.in_(lead_ids))
            else:
                # Only unscored leads
                query = query.where(Lead.ml_conversion_score.is_(None))
            
            result = await session.execute(query)
            leads = result.scalars().all()
            
            logger.info(f"Generating predictions for {len(leads)} leads")
            
            stats = {
                "total_leads": len(leads),
                "processed": 0,
                "prediction_distribution": {
                    "high_conversion": 0,
                    "medium_conversion": 0,
                    "low_conversion": 0,
                    "unlikely_conversion": 0
                },
                "average_probability": 0.0,
                "high_confidence_predictions": 0,
                "predictions": []
            }
            
            total_probability = 0.0
            
            # Process in batches
            for i in range(0, len(leads), batch_size):
                batch = leads[i:i + batch_size]
                
                # Prepare batch data
                batch_data = []
                for lead in batch:
                    features = {
                        "state": lead.state,
                        "primary_specialty": lead.primary_specialty or "unknown",
                        "has_website": bool(lead.website),
                        "accepts_medicare": lead.accepts_medicare,
                        "hbot_relevance_score": lead.hbot_relevance_score or 0.0,
                        # Add more features as needed
                    }
                    batch_data.append(features)
                
                # Generate predictions
                df = pd.DataFrame(batch_data)
                predictions = predictor.predict(df, model_name=model_name)
                
                # Process predictions
                for j, (lead, prediction) in enumerate(zip(batch, predictions)):
                    try:
                        # Update statistics
                        stats["processed"] += 1
                        total_probability += prediction.probability
                        stats["prediction_distribution"][prediction.prediction_class] += 1
                        
                        if prediction.confidence >= 0.8:
                            stats["high_confidence_predictions"] += 1
                        
                        # Store result
                        result_data = {
                            "lead_id": lead.id,
                            "name": lead.name,
                            "prediction": prediction.prediction,
                            "probability": prediction.probability,
                            "confidence": prediction.confidence,
                            "prediction_class": prediction.prediction_class
                        }
                        
                        stats["predictions"].append(result_data)
                        
                        # Update database if requested
                        if update_database:
                            ml_metadata = {
                                "model_name": model_name,
                                "prediction": prediction.prediction,
                                "probability": prediction.probability,
                                "confidence": prediction.confidence,
                                "prediction_class": prediction.prediction_class,
                                "predicted_at": datetime.utcnow().isoformat()
                            }
                            
                            await session.execute(
                                update(Lead)
                                .where(Lead.id == lead.id)
                                .values(
                                    ml_conversion_score=prediction.probability,
                                    ml_conversion_prediction=prediction.prediction,
                                    ml_metadata=ml_metadata,
                                    last_ml_prediction=datetime.utcnow()
                                )
                            )
                        
                    except Exception as e:
                        logger.error(f"Error predicting for lead {lead.id}: {str(e)}")
                        self.record_error(f"Prediction failed for lead {lead.id}: {str(e)}")
                
                # Update progress
                self.update_progress(
                    min(i + batch_size, len(leads)),
                    len(leads),
                    f"Generated predictions for {stats['processed']} leads"
                )
                
                # Commit batch
                if update_database:
                    await session.commit()
            
            # Calculate final statistics
            if stats["processed"] > 0:
                stats["average_probability"] = total_probability / stats["processed"]
            
            logger.info(f"Batch lead scoring completed: {stats}")
            return stats
    
    return asyncio.run(_generate_predictions())


@celery_app.task(
    bind=True,
    base=BatchETLTask,
    name="app.tasks.processing.nlp.extract_medical_entities",
    max_retries=2,
    default_retry_delay=300,
)
def extract_medical_entities(
    self,
    text_source: str = "descriptions",  # "descriptions" or "reviews"
    entity_types: Optional[List[str]] = None,
    limit: Optional[int] = None,
    batch_size: int = 200
) -> Dict[str, Any]:
    """
    Extract medical entities from text data for knowledge base building.
    
    Args:
        text_source: Source of text data
        entity_types: Types of entities to extract
        limit: Maximum number of texts to process
        batch_size: Processing batch size
        
    Returns:
        Extracted entities and statistics
    """
    async def _extract_entities():
        async with async_session_maker() as session:
            logger.info(f"Starting medical entity extraction from {text_source}")
            
            # Initialize NLP pipeline
            nlp_pipeline = get_medical_pipeline()
            processor = TextProcessor()
            
            # Get text data based on source
            if text_source == "descriptions":
                query = select(Clinic).where(
                    Clinic.is_active == True,
                    Clinic.description.isnot(None)
                )
                if limit:
                    query = query.limit(limit)
                
                result = await session.execute(query)
                records = result.scalars().all()
                texts = [(r.id, r.description) for r in records]
                
            elif text_source == "reviews":
                query = select(Review).where(
                    Review.review_text.isnot(None)
                )
                if limit:
                    query = query.limit(limit)
                
                result = await session.execute(query)
                records = result.scalars().all()
                texts = [(r.id, r.review_text) for r in records]
            
            else:
                raise ValueError(f"Invalid text source: {text_source}")
            
            logger.info(f"Extracting entities from {len(texts)} texts")
            
            # Entity storage
            all_entities = {
                "conditions": {},
                "procedures": {},
                "medications": {},
                "anatomy": {},
                "organizations": {},
                "medical_terms": {}
            }
            
            stats = {
                "texts_processed": 0,
                "total_entities": 0,
                "entity_type_counts": {},
                "top_entities": {}
            }
            
            # Process in batches
            for i in range(0, len(texts), batch_size):
                batch = texts[i:i + batch_size]
                
                for record_id, text in batch:
                    try:
                        # Clean and process text
                        clean_text = processor.clean_text(text)
                        expanded_text = processor.expand_abbreviations(clean_text)
                        
                        # Process through NLP
                        doc = nlp_pipeline.process(expanded_text)
                        
                        # Extract entities
                        entities = nlp_pipeline.extract_medical_entities(doc)
                        
                        # Store entities
                        for entity_type, entity_list in entities.items():
                            if entity_types and entity_type not in entity_types:
                                continue
                            
                            for entity in entity_list:
                                entity_text = entity["text"].lower()
                                
                                # Update entity counts
                                if entity_type not in all_entities:
                                    all_entities[entity_type] = {}
                                
                                if entity_text not in all_entities[entity_type]:
                                    all_entities[entity_type][entity_text] = {
                                        "count": 0,
                                        "sources": set(),
                                        "confidence_sum": 0.0
                                    }
                                
                                entity_data = all_entities[entity_type][entity_text]
                                entity_data["count"] += 1
                                entity_data["sources"].add(record_id)
                                entity_data["confidence_sum"] += entity.get("confidence", 0.8)
                                
                                stats["total_entities"] += 1
                        
                        stats["texts_processed"] += 1
                        
                    except Exception as e:
                        logger.error(f"Error extracting entities from record {record_id}: {str(e)}")
                
                # Update progress
                self.update_progress(
                    min(i + batch_size, len(texts)),
                    len(texts),
                    f"Extracted entities from {stats['texts_processed']} texts"
                )
            
            # Calculate statistics
            for entity_type, entities in all_entities.items():
                stats["entity_type_counts"][entity_type] = len(entities)
                
                # Get top entities
                sorted_entities = sorted(
                    entities.items(),
                    key=lambda x: x[1]["count"],
                    reverse=True
                )[:20]
                
                stats["top_entities"][entity_type] = [
                    {
                        "entity": entity,
                        "count": data["count"],
                        "sources": len(data["sources"]),
                        "avg_confidence": data["confidence_sum"] / data["count"]
                    }
                    for entity, data in sorted_entities
                ]
            
            # Clean up source sets for serialization
            for entity_type in all_entities:
                for entity_data in all_entities[entity_type].values():
                    entity_data["sources"] = list(entity_data["sources"])[:10]  # Limit sources
            
            logger.info(f"Entity extraction completed: {stats}")
            
            return {
                "stats": stats,
                "entities": all_entities
            }
    
    return asyncio.run(_extract_entities())


@celery_app.task(
    name="app.tasks.processing.nlp.periodic_nlp_analysis",
    max_retries=1,
)
def periodic_nlp_analysis():
    """
    Periodic task to run NLP analysis on new data.
    
    Scheduled to run daily to process new clinics and reviews.
    """
    try:
        logger.info("Starting periodic NLP analysis")
        
        # Analyze new clinic descriptions
        clinic_task = analyze_clinic_descriptions.delay(
            clinic_ids=None,  # Process all new
            batch_size=100,
            update_database=True
        )
        
        # Analyze recent reviews
        review_task = analyze_reviews_sentiment.delay(
            clinic_ids=None,
            days_back=7,  # Last week's reviews
            batch_size=500,
            update_database=True
        )
        
        # Generate predictions for new leads
        prediction_task = batch_lead_scoring_predictions.delay(
            lead_ids=None,  # Unscored leads
            model_name="random_forest",
            batch_size=1000,
            update_database=True
        )
        
        logger.info("Periodic NLP analysis tasks scheduled")
        
        return {
            "clinic_task_id": clinic_task.id,
            "review_task_id": review_task.id,
            "prediction_task_id": prediction_task.id,
            "scheduled_at": datetime.utcnow().isoformat()
        }
    
    except Exception as e:
        logger.error(f"Periodic NLP analysis failed: {str(e)}")
        raise