import numpy as np
import pandas as pd
from typing import Dict, Any, List
from pydantic import BaseModel, Field
from dataclasses import dataclass, field

@dataclass
class QualityDimension:
    """Represents a single quality dimension for data assessment."""
    name: str
    weight: float = 1.0
    score: float = 0.0
    criteria: List[Dict[str, Any]] = field(default_factory=list)

class DataQualityScorer:
    """
    Multi-dimensional data quality assessment framework.
    Provides comprehensive scoring across various data quality dimensions.
    """
    def __init__(self):
        self.dimensions = {
            'completeness': QualityDimension(
                name='completeness', 
                weight=0.25,
                criteria=[
                    {'check': 'missing_rate', 'threshold': 0.05},
                    {'check': 'mandatory_fields', 'threshold': 1.0}
                ]
            ),
            'consistency': QualityDimension(
                name='consistency', 
                weight=0.2,
                criteria=[
                    {'check': 'data_type_errors', 'threshold': 0.02},
                    {'check': 'cross_field_validation', 'threshold': 0.95}
                ]
            ),
            'accuracy': QualityDimension(
                name='accuracy', 
                weight=0.2,
                criteria=[
                    {'check': 'outlier_detection', 'threshold': 0.98},
                    {'check': 'external_validation', 'threshold': 0.9}
                ]
            ),
            'timeliness': QualityDimension(
                name='timeliness', 
                weight=0.15,
                criteria=[
                    {'check': 'recency', 'threshold': 0.9},
                    {'check': 'update_frequency', 'threshold': 0.8}
                ]
            ),
            'uniqueness': QualityDimension(
                name='uniqueness', 
                weight=0.2,
                criteria=[
                    {'check': 'duplicate_rate', 'threshold': 0.02},
                    {'check': 'primary_key_integrity', 'threshold': 1.0}
                ]
            )
        }
    
    def assess_dimension(self, df: pd.DataFrame, dimension: str) -> float:
        """
        Assess a specific data quality dimension.
        
        Args:
            df (pd.DataFrame): Input dataframe
            dimension (str): Quality dimension to assess
        
        Returns:
            float: Dimension quality score (0-1)
        """
        dim = self.dimensions.get(dimension)
        if not dim:
            raise ValueError(f"Unknown dimension: {dimension}")
        
        scores = []
        for criterion in dim.criteria:
            if criterion['check'] == 'missing_rate':
                score = 1 - df.isnull().mean().mean()
            elif criterion['check'] == 'duplicate_rate':
                score = 1 - (df.duplicated().sum() / len(df))
            elif criterion['check'] == 'data_type_errors':
                # Placeholder for type validation
                score = 0.98  # Assume high type consistency
            else:
                score = 0.5  # Default score
            
            scores.append(min(max(score, 0), 1))
        
        return np.mean(scores)
    
    def compute_overall_quality_score(self, df: pd.DataFrame) -> float:
        """
        Compute the comprehensive data quality score.
        
        Args:
            df (pd.DataFrame): Input dataframe
        
        Returns:
            float: Overall data quality score (0-1)
        """
        dimension_scores = {
            dim: self.assess_dimension(df, dim) * self.dimensions[dim].weight
            for dim in self.dimensions
        }
        
        return sum(dimension_scores.values())
    
    def generate_quality_report(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        Generate a detailed data quality report.
        
        Args:
            df (pd.DataFrame): Input dataframe
        
        Returns:
            Dict[str, Any]: Comprehensive quality report
        """
        overall_score = self.compute_overall_quality_score(df)
        dimension_scores = {
            dim: self.assess_dimension(df, dim)
            for dim in self.dimensions
        }
        
        return {
            'overall_score': overall_score,
            'dimension_scores': dimension_scores,
            'total_records': len(df),
            'total_features': len(df.columns)
        }

# Export a default scorer for convenient use
default_quality_scorer = DataQualityScorer()