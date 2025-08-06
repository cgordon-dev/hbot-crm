"""
Machine Learning Models for Lead Conversion

Advanced ML models for lead conversion prediction, HBOT suitability classification,
and practice growth potential scoring with A/B testing framework.
"""

import json
import pickle
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional, Any, Tuple, Union
from dataclasses import dataclass, field
import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split, cross_val_score, StratifiedKFold
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier, VotingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.svm import SVC
from sklearn.metrics import (
    accuracy_score, precision_score, recall_score, f1_score,
    roc_auc_score, classification_report, confusion_matrix,
    precision_recall_curve, roc_curve
)
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.pipeline import Pipeline
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)


@dataclass
class ModelPerformance:
    """Model performance metrics."""
    accuracy: float
    precision: float
    recall: float
    f1_score: float
    roc_auc: float
    confusion_matrix: np.ndarray
    classification_report: str
    feature_importance: Optional[Dict[str, float]] = None
    cross_val_scores: Optional[List[float]] = None
    threshold_metrics: Optional[Dict[float, Dict[str, float]]] = None


@dataclass
class PredictionResult:
    """Result of model prediction."""
    prediction: Union[int, str]
    probability: float
    confidence: float
    prediction_class: str
    feature_contributions: Optional[Dict[str, float]] = None
    uncertainty: Optional[float] = None


@dataclass
class ABTestResult:
    """Results from A/B testing models."""
    model_a_name: str
    model_b_name: str
    model_a_performance: ModelPerformance
    model_b_performance: ModelPerformance
    winner: str
    improvement: float
    statistical_significance: float
    recommendation: str


class LeadConversionPredictor:
    """
    Advanced lead conversion prediction system with multiple models
    and A/B testing capabilities.
    """
    
    # Feature categories for lead scoring
    FEATURE_CATEGORIES = {
        "demographic": [
            "state", "city_size", "zip_income_level", "population_density"
        ],
        "specialty": [
            "primary_specialty", "has_wound_care", "has_surgery",
            "specialty_hbot_score", "multi_specialty"
        ],
        "practice": [
            "practice_size", "years_in_practice", "medicare_volume",
            "patient_volume", "provider_count"
        ],
        "digital": [
            "has_website", "website_quality", "online_reviews_count",
            "average_rating", "social_media_presence"
        ],
        "operational": [
            "accepts_medicare", "accepts_insurance", "has_email",
            "has_phone", "response_rate"
        ],
        "hbot": [
            "hbot_relevance_score", "wound_care_mentions",
            "diabetes_patient_ratio", "surgical_volume"
        ],
        "competitive": [
            "competitors_nearby", "market_saturation", "hbot_centers_nearby"
        ],
        "text": [
            "description_sentiment", "description_length", "medical_terms_count",
            "hbot_keywords_count"
        ]
    }
    
    # Model configurations
    MODEL_CONFIGS = {
        "random_forest": {
            "class": RandomForestClassifier,
            "params": {
                "n_estimators": 200,
                "max_depth": 10,
                "min_samples_split": 5,
                "min_samples_leaf": 2,
                "class_weight": "balanced",
                "random_state": 42
            }
        },
        "gradient_boosting": {
            "class": GradientBoostingClassifier,
            "params": {
                "n_estimators": 150,
                "max_depth": 5,
                "learning_rate": 0.1,
                "subsample": 0.8,
                "random_state": 42
            }
        },
        "logistic_regression": {
            "class": LogisticRegression,
            "params": {
                "C": 1.0,
                "class_weight": "balanced",
                "max_iter": 1000,
                "random_state": 42
            }
        },
        "svm": {
            "class": SVC,
            "params": {
                "kernel": "rbf",
                "C": 1.0,
                "gamma": "scale",
                "probability": True,
                "class_weight": "balanced",
                "random_state": 42
            }
        }
    }
    
    def __init__(self, model_dir: Optional[Path] = None):
        """
        Initialize the lead conversion predictor.
        
        Args:
            model_dir: Directory for saving/loading models
        """
        self.settings = get_settings()
        self.model_dir = model_dir or Path(self.settings.DATA_DIR) / "ml_models"
        self.model_dir.mkdir(parents=True, exist_ok=True)
        
        self.models = {}
        self.scalers = {}
        self.encoders = {}
        self.feature_columns = {}
        self.trained_models = set()
        
        logger.info("Lead conversion predictor initialized")
    
    def prepare_features(
        self,
        data: pd.DataFrame,
        target_column: Optional[str] = None,
        feature_categories: Optional[List[str]] = None
    ) -> Tuple[pd.DataFrame, Optional[pd.Series]]:
        """
        Prepare features for model training/prediction.
        
        Args:
            data: Input dataframe
            target_column: Target variable column name
            feature_categories: Feature categories to use
            
        Returns:
            Tuple of (features, target)
        """
        if feature_categories is None:
            feature_categories = list(self.FEATURE_CATEGORIES.keys())
        
        # Select features based on categories
        selected_features = []
        for category in feature_categories:
            if category in self.FEATURE_CATEGORIES:
                selected_features.extend(self.FEATURE_CATEGORIES[category])
        
        # Filter to available columns
        available_features = [col for col in selected_features if col in data.columns]
        
        # Create feature dataframe
        features = data[available_features].copy()
        
        # Extract target if specified
        target = None
        if target_column and target_column in data.columns:
            target = data[target_column]
        
        return features, target
    
    def create_preprocessing_pipeline(
        self,
        numeric_features: List[str],
        categorical_features: List[str]
    ) -> ColumnTransformer:
        """
        Create preprocessing pipeline for features.
        
        Args:
            numeric_features: List of numeric feature columns
            categorical_features: List of categorical feature columns
            
        Returns:
            Preprocessing pipeline
        """
        # Numeric preprocessing
        numeric_transformer = Pipeline(steps=[
            ('imputer', SimpleImputer(strategy='median')),
            ('scaler', StandardScaler())
        ])
        
        # Categorical preprocessing
        categorical_transformer = Pipeline(steps=[
            ('imputer', SimpleImputer(strategy='constant', fill_value='missing')),
            ('encoder', LabelEncoder())
        ])
        
        # Combine preprocessing
        preprocessor = ColumnTransformer(
            transformers=[
                ('num', numeric_transformer, numeric_features),
                ('cat', categorical_transformer, categorical_features)
            ]
        )
        
        return preprocessor
    
    def train_model(
        self,
        data: pd.DataFrame,
        target_column: str,
        model_name: str = "random_forest",
        feature_categories: Optional[List[str]] = None,
        test_size: float = 0.2,
        cross_validate: bool = True
    ) -> ModelPerformance:
        """
        Train a lead conversion prediction model.
        
        Args:
            data: Training data
            target_column: Target variable column
            model_name: Model type to train
            feature_categories: Feature categories to use
            test_size: Test set size for evaluation
            cross_validate: Whether to perform cross-validation
            
        Returns:
            Model performance metrics
        """
        if model_name not in self.MODEL_CONFIGS:
            raise ValueError(f"Unknown model: {model_name}")
        
        # Prepare features
        X, y = self.prepare_features(data, target_column, feature_categories)
        
        if X.empty or y is None:
            raise ValueError("No features or target data available")
        
        # Store feature columns
        self.feature_columns[model_name] = list(X.columns)
        
        # Split numeric and categorical features
        numeric_features = X.select_dtypes(include=['int64', 'float64']).columns.tolist()
        categorical_features = X.select_dtypes(include=['object', 'category']).columns.tolist()
        
        # Create preprocessing pipeline
        preprocessor = self.create_preprocessing_pipeline(
            numeric_features, categorical_features
        )
        
        # Create model
        model_config = self.MODEL_CONFIGS[model_name]
        model = model_config["class"](**model_config["params"])
        
        # Create full pipeline
        pipeline = Pipeline(steps=[
            ('preprocessor', preprocessor),
            ('classifier', model)
        ])
        
        # Split data
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=test_size, stratify=y, random_state=42
        )
        
        # Train model
        logger.info(f"Training {model_name} model...")
        pipeline.fit(X_train, y_train)
        
        # Make predictions
        y_pred = pipeline.predict(X_test)
        y_prob = pipeline.predict_proba(X_test)[:, 1]
        
        # Calculate metrics
        performance = ModelPerformance(
            accuracy=accuracy_score(y_test, y_pred),
            precision=precision_score(y_test, y_pred, average='weighted'),
            recall=recall_score(y_test, y_pred, average='weighted'),
            f1_score=f1_score(y_test, y_pred, average='weighted'),
            roc_auc=roc_auc_score(y_test, y_prob) if len(np.unique(y)) == 2 else 0.0,
            confusion_matrix=confusion_matrix(y_test, y_pred),
            classification_report=classification_report(y_test, y_pred)
        )
        
        # Cross-validation if requested
        if cross_validate:
            cv_scores = cross_val_score(
                pipeline, X, y, cv=StratifiedKFold(n_splits=5), scoring='f1_weighted'
            )
            performance.cross_val_scores = cv_scores.tolist()
        
        # Feature importance (if available)
        if hasattr(model, 'feature_importances_'):
            feature_importance = dict(zip(
                X.columns,
                model.feature_importances_
            ))
            performance.feature_importance = dict(
                sorted(feature_importance.items(), key=lambda x: x[1], reverse=True)
            )
        
        # Calculate threshold metrics for binary classification
        if len(np.unique(y)) == 2:
            performance.threshold_metrics = self._calculate_threshold_metrics(
                y_test, y_prob
            )
        
        # Store trained model
        self.models[model_name] = pipeline
        self.trained_models.add(model_name)
        
        logger.info(f"Model {model_name} trained successfully. F1 Score: {performance.f1_score:.3f}")
        
        return performance
    
    def _calculate_threshold_metrics(
        self,
        y_true: np.ndarray,
        y_prob: np.ndarray
    ) -> Dict[float, Dict[str, float]]:
        """Calculate metrics at different probability thresholds."""
        thresholds = np.arange(0.1, 1.0, 0.1)
        threshold_metrics = {}
        
        for threshold in thresholds:
            y_pred_thresh = (y_prob >= threshold).astype(int)
            
            threshold_metrics[float(threshold)] = {
                "precision": precision_score(y_true, y_pred_thresh, zero_division=0),
                "recall": recall_score(y_true, y_pred_thresh, zero_division=0),
                "f1_score": f1_score(y_true, y_pred_thresh, zero_division=0)
            }
        
        return threshold_metrics
    
    def predict(
        self,
        data: pd.DataFrame,
        model_name: str = "random_forest",
        threshold: float = 0.5,
        return_features: bool = False
    ) -> List[PredictionResult]:
        """
        Make predictions on new data.
        
        Args:
            data: Data to predict on
            model_name: Model to use for prediction
            threshold: Probability threshold for classification
            return_features: Whether to return feature contributions
            
        Returns:
            List of prediction results
        """
        if model_name not in self.trained_models:
            raise ValueError(f"Model {model_name} has not been trained")
        
        # Get model and features
        model = self.models[model_name]
        feature_cols = self.feature_columns[model_name]
        
        # Prepare features
        X = data[feature_cols]
        
        # Make predictions
        y_prob = model.predict_proba(X)
        
        # Create prediction results
        results = []
        for i in range(len(X)):
            prob = y_prob[i, 1] if y_prob.shape[1] > 1 else y_prob[i, 0]
            prediction = 1 if prob >= threshold else 0
            
            # Calculate confidence (distance from threshold)
            confidence = abs(prob - threshold) * 2  # Scale to 0-1
            
            # Determine prediction class
            if prob >= 0.8:
                prediction_class = "high_conversion"
            elif prob >= 0.6:
                prediction_class = "medium_conversion"
            elif prob >= 0.4:
                prediction_class = "low_conversion"
            else:
                prediction_class = "unlikely_conversion"
            
            result = PredictionResult(
                prediction=prediction,
                probability=round(prob, 3),
                confidence=round(confidence, 3),
                prediction_class=prediction_class
            )
            
            # Add feature contributions if requested
            if return_features and hasattr(model.named_steps['classifier'], 'feature_importances_'):
                feature_values = X.iloc[i].to_dict()
                feature_importance = model.named_steps['classifier'].feature_importances_
                
                contributions = {}
                for j, (feat, val) in enumerate(feature_values.items()):
                    if j < len(feature_importance):
                        contributions[feat] = {
                            "value": val,
                            "importance": feature_importance[j],
                            "contribution": val * feature_importance[j] if isinstance(val, (int, float)) else feature_importance[j]
                        }
                
                result.feature_contributions = contributions
            
            results.append(result)
        
        return results
    
    def train_ensemble(
        self,
        data: pd.DataFrame,
        target_column: str,
        model_names: Optional[List[str]] = None,
        voting: str = "soft"
    ) -> ModelPerformance:
        """
        Train an ensemble of models.
        
        Args:
            data: Training data
            target_column: Target variable
            model_names: Models to include in ensemble
            voting: Voting strategy ('hard' or 'soft')
            
        Returns:
            Ensemble model performance
        """
        if model_names is None:
            model_names = ["random_forest", "gradient_boosting", "logistic_regression"]
        
        # Train individual models if needed
        for model_name in model_names:
            if model_name not in self.trained_models:
                self.train_model(data, target_column, model_name)
        
        # Create ensemble
        estimators = [
            (name, self.models[name]) for name in model_names
        ]
        
        ensemble = VotingClassifier(estimators=estimators, voting=voting)
        
        # Prepare data
        X, y = self.prepare_features(data, target_column)
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, stratify=y, random_state=42
        )
        
        # Train ensemble
        logger.info("Training ensemble model...")
        ensemble.fit(X_train, y_train)
        
        # Evaluate
        y_pred = ensemble.predict(X_test)
        y_prob = ensemble.predict_proba(X_test)[:, 1] if voting == "soft" else None
        
        performance = ModelPerformance(
            accuracy=accuracy_score(y_test, y_pred),
            precision=precision_score(y_test, y_pred, average='weighted'),
            recall=recall_score(y_test, y_pred, average='weighted'),
            f1_score=f1_score(y_test, y_pred, average='weighted'),
            roc_auc=roc_auc_score(y_test, y_prob) if y_prob is not None else 0.0,
            confusion_matrix=confusion_matrix(y_test, y_pred),
            classification_report=classification_report(y_test, y_pred)
        )
        
        # Store ensemble
        self.models["ensemble"] = ensemble
        self.trained_models.add("ensemble")
        
        logger.info(f"Ensemble model trained. F1 Score: {performance.f1_score:.3f}")
        
        return performance
    
    def ab_test_models(
        self,
        data: pd.DataFrame,
        target_column: str,
        model_a: str,
        model_b: str,
        test_size: float = 0.3,
        n_iterations: int = 10
    ) -> ABTestResult:
        """
        Perform A/B testing between two models.
        
        Args:
            data: Test data
            target_column: Target variable
            model_a: First model name
            model_b: Second model name
            test_size: Size of test set for each iteration
            n_iterations: Number of test iterations
            
        Returns:
            A/B test results
        """
        # Ensure models are trained
        for model_name in [model_a, model_b]:
            if model_name not in self.trained_models:
                self.train_model(data, target_column, model_name)
        
        # Run multiple test iterations
        model_a_scores = []
        model_b_scores = []
        
        for i in range(n_iterations):
            # Create random train/test split
            X, y = self.prepare_features(data, target_column)
            X_train, X_test, y_train, y_test = train_test_split(
                X, y, test_size=test_size, random_state=42 + i
            )
            
            # Test model A
            y_pred_a = self.models[model_a].predict(X_test)
            score_a = f1_score(y_test, y_pred_a, average='weighted')
            model_a_scores.append(score_a)
            
            # Test model B
            y_pred_b = self.models[model_b].predict(X_test)
            score_b = f1_score(y_test, y_pred_b, average='weighted')
            model_b_scores.append(score_b)
        
        # Calculate statistics
        avg_score_a = np.mean(model_a_scores)
        avg_score_b = np.mean(model_b_scores)
        
        # Determine winner
        if avg_score_a > avg_score_b:
            winner = model_a
            improvement = (avg_score_a - avg_score_b) / avg_score_b
        else:
            winner = model_b
            improvement = (avg_score_b - avg_score_a) / avg_score_a
        
        # Simple statistical significance (t-test)
        from scipy import stats
        t_stat, p_value = stats.ttest_ind(model_a_scores, model_b_scores)
        
        # Get final performance metrics
        X, y = self.prepare_features(data, target_column)
        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.2, stratify=y, random_state=42
        )
        
        # Model A performance
        y_pred_a = self.models[model_a].predict(X_test)
        y_prob_a = self.models[model_a].predict_proba(X_test)[:, 1]
        
        perf_a = ModelPerformance(
            accuracy=accuracy_score(y_test, y_pred_a),
            precision=precision_score(y_test, y_pred_a, average='weighted'),
            recall=recall_score(y_test, y_pred_a, average='weighted'),
            f1_score=f1_score(y_test, y_pred_a, average='weighted'),
            roc_auc=roc_auc_score(y_test, y_prob_a),
            confusion_matrix=confusion_matrix(y_test, y_pred_a),
            classification_report=classification_report(y_test, y_pred_a)
        )
        
        # Model B performance
        y_pred_b = self.models[model_b].predict(X_test)
        y_prob_b = self.models[model_b].predict_proba(X_test)[:, 1]
        
        perf_b = ModelPerformance(
            accuracy=accuracy_score(y_test, y_pred_b),
            precision=precision_score(y_test, y_pred_b, average='weighted'),
            recall=recall_score(y_test, y_pred_b, average='weighted'),
            f1_score=f1_score(y_test, y_pred_b, average='weighted'),
            roc_auc=roc_auc_score(y_test, y_prob_b),
            confusion_matrix=confusion_matrix(y_test, y_pred_b),
            classification_report=classification_report(y_test, y_pred_b)
        )
        
        # Generate recommendation
        if p_value < 0.05:
            recommendation = f"Use {winner} - statistically significant improvement of {improvement:.1%}"
        else:
            recommendation = f"No significant difference - consider using {winner} for marginal improvement"
        
        return ABTestResult(
            model_a_name=model_a,
            model_b_name=model_b,
            model_a_performance=perf_a,
            model_b_performance=perf_b,
            winner=winner,
            improvement=improvement,
            statistical_significance=p_value,
            recommendation=recommendation
        )
    
    def predict_growth_potential(
        self,
        practice_data: pd.DataFrame,
        time_horizon_months: int = 12
    ) -> pd.DataFrame:
        """
        Predict practice growth potential over time.
        
        Args:
            practice_data: Practice information
            time_horizon_months: Prediction time horizon
            
        Returns:
            DataFrame with growth predictions
        """
        # This is a simplified implementation
        # In production, you'd use time series models
        
        growth_factors = {
            "has_website": 0.15,
            "good_reviews": 0.20,
            "accepts_medicare": 0.10,
            "multi_specialty": 0.12,
            "urban_location": 0.08,
            "hbot_alignment": 0.25
        }
        
        predictions = []
        
        for idx, row in practice_data.iterrows():
            base_growth = 0.05  # 5% baseline
            
            # Calculate growth multipliers
            growth_multiplier = 1.0
            
            if row.get("has_website", False):
                growth_multiplier += growth_factors["has_website"]
            
            if row.get("average_rating", 0) >= 4.0:
                growth_multiplier += growth_factors["good_reviews"]
            
            if row.get("accepts_medicare", False):
                growth_multiplier += growth_factors["accepts_medicare"]
            
            if row.get("provider_count", 1) > 5:
                growth_multiplier += growth_factors["multi_specialty"]
            
            if row.get("population_density", "rural") == "urban":
                growth_multiplier += growth_factors["urban_location"]
            
            if row.get("hbot_relevance_score", 0) > 0.7:
                growth_multiplier += growth_factors["hbot_alignment"]
            
            # Calculate predicted growth
            annual_growth = base_growth * growth_multiplier
            period_growth = annual_growth * (time_horizon_months / 12)
            
            predictions.append({
                "practice_id": row.get("id", idx),
                "current_size": row.get("patient_volume", 1000),
                "predicted_growth_rate": annual_growth,
                "predicted_size": row.get("patient_volume", 1000) * (1 + period_growth),
                "growth_category": self._categorize_growth(annual_growth),
                "growth_confidence": min(0.9, 0.5 + (growth_multiplier - 1.0))
            })
        
        return pd.DataFrame(predictions)
    
    def _categorize_growth(self, growth_rate: float) -> str:
        """Categorize growth rate."""
        if growth_rate >= 0.20:
            return "high_growth"
        elif growth_rate >= 0.10:
            return "moderate_growth"
        elif growth_rate >= 0.05:
            return "low_growth"
        else:
            return "stagnant"
    
    def save_models(self, model_names: Optional[List[str]] = None):
        """
        Save trained models to disk.
        
        Args:
            model_names: Specific models to save (None for all)
        """
        if model_names is None:
            model_names = list(self.trained_models)
        
        for model_name in model_names:
            if model_name in self.models:
                model_path = self.model_dir / f"{model_name}_model.pkl"
                with open(model_path, "wb") as f:
                    pickle.dump(self.models[model_name], f)
                
                # Save metadata
                metadata = {
                    "model_name": model_name,
                    "feature_columns": self.feature_columns.get(model_name, []),
                    "trained_date": datetime.now().isoformat()
                }
                
                metadata_path = self.model_dir / f"{model_name}_metadata.json"
                with open(metadata_path, "w") as f:
                    json.dump(metadata, f, indent=2)
                
                logger.info(f"Model {model_name} saved to {model_path}")
    
    def load_models(self, model_names: Optional[List[str]] = None):
        """
        Load models from disk.
        
        Args:
            model_names: Specific models to load (None for all available)
        """
        if model_names is None:
            # Find all saved models
            model_files = list(self.model_dir.glob("*_model.pkl"))
            model_names = [f.stem.replace("_model", "") for f in model_files]
        
        for model_name in model_names:
            model_path = self.model_dir / f"{model_name}_model.pkl"
            metadata_path = self.model_dir / f"{model_name}_metadata.json"
            
            if model_path.exists():
                # Load model
                with open(model_path, "rb") as f:
                    self.models[model_name] = pickle.load(f)
                
                # Load metadata
                if metadata_path.exists():
                    with open(metadata_path, "r") as f:
                        metadata = json.load(f)
                        self.feature_columns[model_name] = metadata.get("feature_columns", [])
                
                self.trained_models.add(model_name)
                logger.info(f"Model {model_name} loaded from {model_path}")
            else:
                logger.warning(f"Model file not found: {model_path}")
    
    def get_model_info(self, model_name: str) -> Dict[str, Any]:
        """
        Get information about a trained model.
        
        Args:
            model_name: Name of the model
            
        Returns:
            Model information dictionary
        """
        if model_name not in self.trained_models:
            return {"error": f"Model {model_name} not found"}
        
        model = self.models[model_name]
        
        info = {
            "model_name": model_name,
            "model_type": type(model).__name__,
            "feature_columns": self.feature_columns.get(model_name, []),
            "n_features": len(self.feature_columns.get(model_name, [])),
            "is_trained": model_name in self.trained_models
        }
        
        # Add model-specific information
        if hasattr(model, 'named_steps') and 'classifier' in model.named_steps:
            classifier = model.named_steps['classifier']
            
            if hasattr(classifier, 'n_estimators'):
                info["n_estimators"] = classifier.n_estimators
            
            if hasattr(classifier, 'max_depth'):
                info["max_depth"] = classifier.max_depth
            
            if hasattr(classifier, 'feature_importances_'):
                info["has_feature_importance"] = True
        
        return info