from typing import List, Dict, Any, Optional, Tuple
import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler, OneHotEncoder
from sklearn.compose import ColumnTransformer
from sklearn.pipeline import Pipeline
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.neural_network import MLPClassifier
from sklearn.metrics import accuracy_score, precision_recall_fscore_support
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.base import BaseEstimator, TransformerMixin
import logging
import joblib
import os

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class FeatureEngineer(BaseEstimator, TransformerMixin):
    """
    Custom feature engineering transformer for similarity tasks
    
    Handles advanced feature generation and medical domain-specific transformations
    """
    
    def __init__(self, text_columns=None, categorical_columns=None):
        self.text_columns = text_columns or []
        self.categorical_columns = categorical_columns or []
        self.tfidf_vectorizers = {}
    
    def fit(self, X, y=None):
        for col in self.text_columns:
            vectorizer = TfidfVectorizer(ngram_range=(1, 3), max_features=100)
            vectorizer.fit(X[col].fillna(''))
            self.tfidf_vectorizers[col] = vectorizer
        return self
    
    def transform(self, X):
        X_copy = X.copy()
        
        # TF-IDF vectorization for text features
        for col, vectorizer in self.tfidf_vectorizers.items():
            tfidf_matrix = vectorizer.transform(X_copy[col].fillna(''))
            for i, feature_name in enumerate(vectorizer.get_feature_names_out()):
                X_copy[f'{col}_tfidf_{feature_name}'] = tfidf_matrix[:, i].toarray()
        
        return X_copy

class SimilarityModelTrainer:
    """
    Advanced ML-powered similarity scoring system
    
    Performance Targets:
    - Accuracy: >90% 
    - Precision: >85%
    - Recall: >80%
    - Transfer Learning Ready
    """
    
    def __init__(self, 
                 models=None, 
                 model_dir: str = '/tmp/clinicleads/models/similarity'):
        """
        Initialize similarity model trainer
        
        Args:
            models: Custom model configurations
            model_dir: Directory for model persistence
        """
        self.models = models or {
            'random_forest': {
                'model': RandomForestClassifier(n_estimators=100, random_state=42),
                'params': {'n_estimators': [50, 100, 200]}
            },
            'gradient_boosting': {
                'model': GradientBoostingClassifier(random_state=42),
                'params': {'n_estimators': [50, 100, 200], 'learning_rate': [0.01, 0.1]}
            },
            'neural_network': {
                'model': MLPClassifier(max_iter=1000, random_state=42),
                'params': {'hidden_layer_sizes': [(50,50), (100,)], 'activation': ['relu', 'tanh']}
            }
        }
        
        self.model_dir = model_dir
        os.makedirs(model_dir, exist_ok=True)
    
    def prepare_data(self, 
                     data: pd.DataFrame, 
                     text_columns: List[str] = None, 
                     categorical_columns: List[str] = None,
                     target_column: str = 'is_similar') -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """
        Prepare data for similarity modeling
        
        Args:
            data: Input DataFrame
            text_columns: Columns with text data
            categorical_columns: Categorical feature columns
            target_column: Column containing similarity labels
        
        Returns:
            Preprocessed training and test datasets
        """
        text_columns = text_columns or ['name', 'address']
        categorical_columns = categorical_columns or ['state', 'speciality']
        
        preprocessor = ColumnTransformer(
            transformers=[
                ('num', StandardScaler(), []),
                ('cat', OneHotEncoder(handle_unknown='ignore'), categorical_columns)
            ])
        
        feature_engineer = FeatureEngineer(
            text_columns=text_columns, 
            categorical_columns=categorical_columns
        )
        
        X = data.drop(columns=[target_column])
        y = data[target_column]
        
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, random_state=42
        )
        
        return {
            'X_train': X_train,
            'X_test': X_test,
            'y_train': y_train,
            'y_test': y_test,
            'preprocessor': preprocessor,
            'feature_engineer': feature_engineer
        }
    
    def train_model(self, 
                    data: pd.DataFrame, 
                    model_name: str = 'gradient_boosting') -> Dict[str, Any]:
        """
        Train similarity model with advanced preprocessing
        
        Args:
            data: Training DataFrame
            model_name: Model to train
        
        Returns:
            Model training results and metrics
        """
        logger.info(f"Training {model_name} similarity model")
        
        prepared_data = self.prepare_data(data)
        model_config = self.models[model_name]
        
        pipeline = Pipeline([
            ('feature_engineer', prepared_data['feature_engineer']),
            ('preprocessor', prepared_data['preprocessor']),
            ('classifier', model_config['model'])
        ])
        
        pipeline.fit(prepared_data['X_train'], prepared_data['y_train'])
        
        y_pred = pipeline.predict(prepared_data['X_test'])
        
        metrics = {
            'accuracy': accuracy_score(prepared_data['y_test'], y_pred),
            'precision_macro': precision_recall_fscore_support(
                prepared_data['y_test'], y_pred, average='macro'
            )[0],
            'recall_macro': precision_recall_fscore_support(
                prepared_data['y_test'], y_pred, average='macro'
            )[1]
        }
        
        model_path = os.path.join(self.model_dir, f'{model_name}_similarity_model.joblib')
        joblib.dump(pipeline, model_path)
        
        logger.info(f"Model saved to {model_path}")
        logger.info(f"Model Metrics: {metrics}")
        
        return {
            'model': pipeline,
            'metrics': metrics,
            'model_path': model_path
        }

def create_similarity_model_trainer() -> SimilarityModelTrainer:
    """Factory method for creating similarity model trainer"""
    return SimilarityModelTrainer()