from typing import List, Dict, Any, Optional, Tuple
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import DBSCAN, HDBSCAN, MeanShift, SpectralClustering
from sklearn.metrics import silhouette_score, calinski_harabasz_score
from sklearn.decomposition import PCA
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class AdvancedClusterer:
    """
    Advanced clustering algorithms for multi-dimensional market segmentation
    
    Performance Targets:
    - Clustering Speed: Optimize for large datasets
    - Accuracy: High-quality cluster identification
    - Scalability: Handle complex, multi-dimensional data
    """
    
    def __init__(self, random_state: int = 42):
        """
        Initialize advanced clusterer with reproducibility
        
        Args:
            random_state: Seed for reproducible results
        """
        self.random_state = random_state
        self.scaler = StandardScaler()
    
    def _validate_input(self, data: np.ndarray) -> np.ndarray:
        """
        Validate and preprocess input data
        
        Args:
            data: Input data matrix
        
        Returns:
            Scaled input data
        """
        if data.ndim == 1:
            data = data.reshape(-1, 1)
        return self.scaler.fit_transform(data)
    
    def hdbscan_clustering(self, 
                            data: np.ndarray, 
                            min_cluster_size: int = 5) -> Dict[str, Any]:
        """
        Perform HDBSCAN clustering with automatic parameter tuning
        
        Args:
            data: Input data matrix
            min_cluster_size: Minimum number of points in a cluster
        
        Returns:
            Clustering results with quality metrics
        """
        X = self._validate_input(data)
        
        clusterer = HDBSCAN(
            min_cluster_size=min_cluster_size, 
            min_samples=max(min_cluster_size // 2, 1),
            cluster_selection_method='eom'  # Excess of Mass
        )
        
        labels = clusterer.fit_predict(X)
        
        return self._compute_cluster_metrics(X, labels)
    
    def dbscan_clustering(self, 
                           data: np.ndarray, 
                           eps: float = 0.5, 
                           min_samples: int = 5) -> Dict[str, Any]:
        """
        Perform DBSCAN clustering with configurable parameters
        
        Args:
            data: Input data matrix
            eps: Maximum distance between two samples to be considered in same neighborhood
            min_samples: Minimum number of samples in a neighborhood
        
        Returns:
            Clustering results with quality metrics
        """
        X = self._validate_input(data)
        
        clusterer = DBSCAN(
            eps=eps, 
            min_samples=min_samples
        )
        
        labels = clusterer.fit_predict(X)
        
        return self._compute_cluster_metrics(X, labels)
    
    def mean_shift_clustering(self, 
                               data: np.ndarray, 
                               bandwidth: Optional[float] = None) -> Dict[str, Any]:
        """
        Perform Mean Shift clustering with adaptive bandwidth
        
        Args:
            data: Input data matrix
            bandwidth: Kernel bandwidth (automatically estimated if None)
        
        Returns:
            Clustering results with quality metrics
        """
        X = self._validate_input(data)
        
        clusterer = MeanShift(
            bandwidth=bandwidth, 
            bin_seeding=True
        )
        
        labels = clusterer.fit_predict(X)
        
        return self._compute_cluster_metrics(X, labels)
    
    def spectral_clustering(self, 
                             data: np.ndarray, 
                             n_clusters: int = 3) -> Dict[str, Any]:
        """
        Perform Spectral Clustering for graph-based clustering
        
        Args:
            data: Input data matrix
            n_clusters: Number of clusters to find
        
        Returns:
            Clustering results with quality metrics
        """
        X = self._validate_input(data)
        
        # Use PCA for dimensionality reduction if high-dimensional
        if X.shape[1] > 10:
            pca = PCA(n_components=min(10, X.shape[1]))
            X = pca.fit_transform(X)
        
        clusterer = SpectralClustering(
            n_clusters=n_clusters,
            random_state=self.random_state,
            affinity='rbf'  # Radial Basis Function kernel
        )
        
        labels = clusterer.fit_predict(X)
        
        return self._compute_cluster_metrics(X, labels)
    
    def _compute_cluster_metrics(self, 
                                  X: np.ndarray, 
                                  labels: np.ndarray) -> Dict[str, Any]:
        """
        Compute comprehensive clustering quality metrics
        
        Args:
            X: Scaled input data
            labels: Cluster labels
        
        Returns:
            Dictionary of clustering metrics
        """
        unique_labels = set(labels) - {-1}  # Ignore noise points
        
        metrics = {
            "num_clusters": len(unique_labels),
            "noise_points": list(labels).count(-1)
        }
        
        if len(unique_labels) > 1:
            try:
                metrics.update({
                    "silhouette_score": silhouette_score(X, labels),
                    "calinski_harabasz_score": calinski_harabasz_score(X, labels)
                })
            except Exception as e:
                logger.warning(f"Metric computation failed: {e}")
        
        cluster_details = []
        for cluster in unique_labels:
            cluster_points = X[labels == cluster]
            cluster_details.append({
                "cluster_id": cluster,
                "points": len(cluster_points),
                "centroid": np.mean(cluster_points, axis=0).tolist()
            })
        
        metrics["cluster_details"] = cluster_details
        
        return metrics
    
    def market_segmentation(self, 
                             data: np.ndarray, 
                             methods: List[str] = None) -> Dict[str, Any]:
        """
        Comprehensive market segmentation using multiple clustering approaches
        
        Args:
            data: Input multi-dimensional data matrix
            methods: List of clustering methods to apply
        
        Returns:
            Comparative clustering results
        """
        methods = methods or ['hdbscan', 'dbscan', 'mean_shift', 'spectral']
        
        results = {}
        for method in methods:
            try:
                results[method] = getattr(self, f"{method}_clustering")(data)
            except Exception as e:
                logger.error(f"Clustering method {method} failed: {e}")
        
        return results

def create_advanced_clusterer(random_state: int = 42) -> AdvancedClusterer:
    """Factory method for creating advanced clusterer"""
    return AdvancedClusterer(random_state=random_state)