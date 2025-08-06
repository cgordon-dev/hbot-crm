import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.metrics import (
    accuracy_score, precision_score, recall_score, 
    f1_score, roc_auc_score, classification_report
)
from typing import Dict, Any, Optional, Tuple

class LeadScoringPipeline:
    """
    Machine Learning Pipeline for Lead Scoring
    Handles training, evaluation, and prediction of lead conversion probability
    """
    def __init__(self, models=None):
        self.models = models or {
            'random_forest': RandomForestClassifier(n_estimators=100, random_state=42),
            'gradient_boosting': GradientBoostingClassifier(n_estimators=100, random_state=42)
        }
        self.scaler = StandardScaler()
        self.trained_model = None
        self.feature_columns = None
    
    def preprocess(self, df: pd.DataFrame, target_column: str) -> Tuple[np.ndarray, np.ndarray]:
        """
        Prepare data for machine learning model
        
        Args:
            df (pd.DataFrame): Input dataframe
            target_column (str): Name of target/conversion column
        
        Returns:
            Tuple of (features, target)
        """
        # Remove target from features
        self.feature_columns = [col for col in df.columns if col != target_column]
        
        # Basic data cleaning and preprocessing
        features = df[self.feature_columns]
        target = df[target_column]
        
        # Handle categorical variables via one-hot encoding
        features = pd.get_dummies(features)
        
        # Scale numerical features
        features_scaled = self.scaler.fit_transform(features)
        
        return features_scaled, target.values
    
    def train(self, df: pd.DataFrame, target_column: str, model_name: str = 'random_forest') -> Dict[str, Any]:
        """
        Train the lead scoring model
        
        Args:
            df (pd.DataFrame): Training dataframe
            target_column (str): Conversion column name
            model_name (str): Which model to train
        
        Returns:
            Dictionary with training metrics
        """
        X, y = self.preprocess(df, target_column)
        X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
        
        model = self.models.get(model_name)
        if not model:
            raise ValueError(f"Model {model_name} not found")
        
        model.fit(X_train, y_train)
        self.trained_model = model
        
        # Evaluate model
        y_pred = model.predict(X_test)
        y_prob = model.predict_proba(X_test)[:, 1]
        
        metrics = {
            'accuracy': accuracy_score(y_test, y_pred),
            'precision': precision_score(y_test, y_pred),
            'recall': recall_score(y_test, y_pred),
            'f1_score': f1_score(y_test, y_pred),
            'roc_auc': roc_auc_score(y_test, y_prob)
        }
        
        return {
            'model_name': model_name,
            'metrics': metrics,
            'classification_report': classification_report(y_test, y_pred)
        }
    
    def predict(self, features: pd.DataFrame) -> np.ndarray:
        """
        Predict lead conversion probability
        
        Args:
            features (pd.DataFrame): Input features
        
        Returns:
            Numpy array of probabilities
        """
        if self.trained_model is None:
            raise RuntimeError("No model has been trained. Call train() first.")
        
        # Preprocess features
        features_processed = pd.get_dummies(features)[self.feature_columns]
        features_scaled = self.scaler.transform(features_processed)
        
        return self.trained_model.predict_proba(features_scaled)[:, 1]
    
    def feature_importance(self) -> Optional[Dict[str, float]]:
        """
        Get feature importance if a tree-based model is used
        
        Returns:
            Dictionary of feature importances
        """
        if not hasattr(self.trained_model, 'feature_importances_'):
            return None
        
        return dict(zip(self.feature_columns, self.trained_model.feature_importances_))

# Singleton for convenient global access
lead_scoring_pipeline = LeadScoringPipeline()