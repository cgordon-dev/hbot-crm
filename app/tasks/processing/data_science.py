import celery
import pandas as pd
from typing import Dict, Any
from app.data_science.quality_scoring import default_quality_scorer
from app.data_science.ml_pipeline import lead_scoring_pipeline
from app.data_science.analytics import statistical_analyzer

@celery.task(bind=True, max_retries=3)
def process_lead_data(self, lead_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Process and analyze lead data asynchronously using Celery.
    
    Args:
        lead_data (Dict[str, Any]): Raw lead data dictionary
    
    Returns:
        Dict with processing results and insights
    """
    try:
        # Convert input to DataFrame
        df = pd.DataFrame(lead_data)
        
        # Data Quality Assessment
        quality_report = default_quality_scorer.generate_quality_report(df)
        
        # If data quality is too low, skip further processing
        if quality_report['overall_score'] < 0.5:
            return {
                'status': 'low_quality',
                'quality_report': quality_report
            }
        
        # Lead Scoring
        df['predicted_conversion_prob'] = lead_scoring_pipeline.predict(df)
        
        # Statistical Analysis
        correlation_analysis = statistical_analyzer.correlation_analysis(df)
        
        return {
            'status': 'success',
            'quality_report': quality_report,
            'predicted_conversions': df['predicted_conversion_prob'].tolist(),
            'correlation_analysis': correlation_analysis
        }
    
    except Exception as exc:
        self.retry(exc=exc, countdown=5)  # Retry after 5 seconds
        return {
            'status': 'error',
            'message': str(exc)
        }

@celery.task
def retrain_lead_scoring_model(training_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Periodically retrain the lead scoring model with updated data.
    
    Args:
        training_data (Dict[str, Any]): Training dataset
    
    Returns:
        Dict with model training results
    """
    df = pd.DataFrame(training_data)
    
    # Quality check before training
    quality_report = default_quality_scorer.generate_quality_report(df)
    
    if quality_report['overall_score'] < 0.7:
        return {
            'status': 'training_failed',
            'reason': 'Insufficient data quality',
            'quality_report': quality_report
        }
    
    # Retrain model
    training_results = lead_scoring_pipeline.train(
        df, 
        target_column='converted', 
        model_name='gradient_boosting'
    )
    
    return {
        'status': 'success',
        'training_metrics': training_results,
        'quality_report': quality_report
    }