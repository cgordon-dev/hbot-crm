import pytest
import numpy as np
import pandas as pd
from app.data_science.quality_scoring import DataQualityScorer
from app.data_science.ml_pipeline import LeadScoringPipeline
from app.data_science.analytics import StatisticalAnalyzer
from app.tasks.processing.data_science import process_lead_data, retrain_lead_scoring_model

def generate_mock_lead_data(n_samples=100):
    """Generate synthetic lead data for testing."""
    return pd.DataFrame({
        'age': np.random.randint(18, 65, n_samples),
        'income': np.random.normal(50000, 15000, n_samples),
        'engagement_score': np.random.uniform(0, 1, n_samples),
        'converted': np.random.choice([0, 1], n_samples, p=[0.7, 0.3])
    })

class TestDataQualityScorer:
    def test_dimension_assessment(self):
        df = generate_mock_lead_data()
        scorer = DataQualityScorer()
        
        # Test individual dimension assessment
        completeness_score = scorer.assess_dimension(df, 'completeness')
        assert 0 <= completeness_score <= 1
    
    def test_overall_quality_score(self):
        df = generate_mock_lead_data()
        scorer = DataQualityScorer()
        
        overall_score = scorer.compute_overall_quality_score(df)
        assert 0 <= overall_score <= 1

class TestLeadScoringPipeline:
    def test_training(self):
        df = generate_mock_lead_data()
        pipeline = LeadScoringPipeline()
        
        training_results = pipeline.train(df, 'converted')
        
        assert 'metrics' in training_results
        assert training_results['metrics']['accuracy'] >= 0.6  # Basic performance check
    
    def test_prediction(self):
        df = generate_mock_lead_data()
        pipeline = LeadScoringPipeline()
        
        pipeline.train(df, 'converted')
        predictions = pipeline.predict(df.drop('converted', axis=1))
        
        assert len(predictions) == len(df)
        assert np.all((predictions >= 0) & (predictions <= 1))

class TestStatisticalAnalyzer:
    def test_descriptive_stats(self):
        df = generate_mock_lead_data()
        analyzer = StatisticalAnalyzer()
        
        stats = analyzer.descriptive_stats(df)
        assert 'age' in stats
        assert 'mean' in stats['age']
    
    def test_normality_test(self):
        data = np.random.normal(0, 1, 1000)
        analyzer = StatisticalAnalyzer()
        
        normality_result = analyzer.normality_test(data)
        assert normality_result.p_value > 0.05  # Should not reject normality

class TestDataScienceTasks:
    def test_process_lead_data(self):
        df = generate_mock_lead_data()
        task_result = process_lead_data(df.to_dict('records'))
        
        assert task_result['status'] == 'success'
        assert 'predicted_conversions' in task_result
    
    def test_retrain_model(self):
        df = generate_mock_lead_data(500)  # Larger dataset for retraining
        task_result = retrain_lead_scoring_model(df.to_dict('records'))
        
        assert task_result['status'] == 'success'
        assert 'training_metrics' in task_result

def test_comprehensive_workflow():
    """Test entire data science workflow integration."""
    df = generate_mock_lead_data(200)
    scorer = DataQualityScorer()
    pipeline = LeadScoringPipeline()
    analyzer = StatisticalAnalyzer()
    
    # Quality Assessment
    quality_report = scorer.generate_quality_report(df)
    assert quality_report['overall_score'] > 0
    
    # Model Training
    training_results = pipeline.train(df, 'converted')
    assert training_results['metrics']['accuracy'] >= 0.6
    
    # Statistical Analysis
    correlation_results = analyzer.correlation_analysis(df)
    assert 'correlation_matrix' in correlation_results