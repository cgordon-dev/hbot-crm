from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Dict, Any, List
import numpy as np
import pandas as pd

from app.data_science.quality_scoring import default_quality_scorer
from app.data_science.ml_pipeline import lead_scoring_pipeline
from app.data_science.analytics import statistical_analyzer
from app.tasks.processing.data_science import process_lead_data, retrain_lead_scoring_model

router = APIRouter(prefix="/data-science", tags=["Data Science"])

class LeadDataRequest(BaseModel):
    """Structured request model for lead data processing."""
    data: List[Dict[str, Any]]

class LeadQualityResponse(BaseModel):
    """Response model for data quality assessment."""
    overall_score: float
    dimension_scores: Dict[str, float]
    total_records: int

class LeadScoringResponse(BaseModel):
    """Response model for lead scoring results."""
    predictions: List[float]
    quality_score: float

@router.post("/process-leads", response_model=LeadScoringResponse)
async def process_leads(request: LeadDataRequest):
    """
    Process and score leads with quality assessment.
    
    Args:
        request (LeadDataRequest): Input lead data
    
    Returns:
        LeadScoringResponse with predictions and quality score
    """
    try:
        df = pd.DataFrame(request.data)
        
        # Data Quality Assessment
        quality_report = default_quality_scorer.generate_quality_report(df)
        
        if quality_report['overall_score'] < 0.5:
            raise HTTPException(
                status_code=400, 
                detail="Insufficient data quality for processing"
            )
        
        # Lead Scoring
        predictions = lead_scoring_pipeline.predict(df).tolist()
        
        return LeadScoringResponse(
            predictions=predictions,
            quality_score=quality_report['overall_score']
        )
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/quality-report", response_model=LeadQualityResponse)
async def get_data_quality_report(data: List[Dict[str, Any]]):
    """
    Generate data quality report for input data.
    
    Args:
        data (List[Dict[str, Any]]): Input lead data
    
    Returns:
        LeadQualityResponse with quality metrics
    """
    try:
        df = pd.DataFrame(data)
        report = default_quality_scorer.generate_quality_report(df)
        
        return LeadQualityResponse(
            overall_score=report['overall_score'],
            dimension_scores=report['dimension_scores'],
            total_records=report['total_records']
        )
    
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/retrain-model")
async def trigger_model_retraining(training_data: List[Dict[str, Any]]):
    """
    Trigger asynchronous model retraining.
    
    Args:
        training_data (List[Dict[str, Any]]): New training dataset
    
    Returns:
        Training job status and results
    """
    task = retrain_lead_scoring_model.delay(training_data)
    
    return {
        "task_id": task.id,
        "status": "queued"
    }

@router.get("/model-features")
async def get_model_features():
    """
    Retrieve feature importances for the current lead scoring model.
    
    Returns:
        Dictionary of feature importances
    """
    feature_importances = lead_scoring_pipeline.feature_importance()
    
    if feature_importances is None:
        raise HTTPException(status_code=404, detail="No trained model available")
    
    return feature_importances