"""
Geographic Clustering and Market Analysis for ClinicLead CRM

Advanced spatial clustering and market opportunity analysis.

Key Features:
- DBSCAN clustering for geographic data
- Market area and competitor proximity analysis
- Density-based spatial clustering
- Catchment area modeling
"""

from typing import List, Tuple, Dict, Optional
from dataclasses import dataclass, field

import numpy as np
from sklearn.cluster import DBSCAN
from sklearn.preprocessing import StandardScaler

from .similarity import SimilarityCalculator

@dataclass
class GeoPoint:
    """
    Representation of a geographic point with associated metadata.
    """
    id: str
    name: str
    latitude: float
    longitude: float
    metadata: Dict[str, any] = field(default_factory=dict)
    cluster_label: Optional[int] = None

class GeographicClusterer:
    """
    Advanced geographic clustering and market analysis engine.
    """
    
    def __init__(
        self, 
        epsilon: float = 5.0,  # kilometers
        min_samples: int = 3
    ):
        """
        Initialize GeographicClusterer with DBSCAN parameters.
        
        Args:
            epsilon: Maximum distance between points in a cluster
            min_samples: Minimum number of points to form a dense region
        """
        self.epsilon = epsilon
        self.min_samples = min_samples
    
    def _prepare_coordinates(self, points: List[GeoPoint]) -> np.ndarray:
        """
        Prepare coordinates for clustering with normalization.
        
        Args:
            points: List of GeoPoint instances
        
        Returns:
            Normalized coordinate matrix
        """
        coordinates = np.array([
            [point.latitude, point.longitude] 
            for point in points
        ])
        
        # Scale coordinates to normalize distance
        scaler = StandardScaler()
        return scaler.fit_transform(coordinates)
    
    def cluster(self, points: List[GeoPoint]) -> List[GeoPoint]:
        """
        Perform DBSCAN clustering on geographic points.
        
        Args:
            points: List of GeoPoint instances
        
        Returns:
            Updated list of GeoPoint with cluster labels
        """
        if len(points) < self.min_samples:
            return points
        
        normalized_coords = self._prepare_coordinates(points)
        
        # Apply DBSCAN clustering
        dbscan = DBSCAN(
            eps=self.epsilon/111.0,  # Convert km to degrees
            min_samples=self.min_samples
        )
        
        cluster_labels = dbscan.fit_predict(normalized_coords)
        
        # Assign cluster labels to points
        for point, label in zip(points, cluster_labels):
            point.cluster_label = label
        
        return points
    
    def calculate_market_density(self, points: List[GeoPoint]) -> Dict[int, Dict]:
        """
        Analyze market density and characteristics for each cluster.
        
        Args:
            points: List of clustered GeoPoint instances
        
        Returns:
            Detailed market density insights per cluster
        """
        # Group points by cluster
        clusters = {}
        for point in points:
            if point.cluster_label is not None:
                clusters.setdefault(point.cluster_label, []).append(point)
        
        market_density = {}
        for cluster_id, cluster_points in clusters.items():
            if cluster_id == -1:  # Noise points
                continue
            
            market_density[cluster_id] = {
                'point_count': len(cluster_points),
                'centroid': self._calculate_centroid(cluster_points),
                'radius': self._calculate_cluster_radius(cluster_points),
                'diversity_score': self._calculate_diversity_score(cluster_points)
            }
        
        return market_density
    
    def _calculate_centroid(self, points: List[GeoPoint]) -> Tuple[float, float]:
        """
        Calculate geographic centroid for a cluster.
        
        Args:
            points: List of points in a cluster
        
        Returns:
            (latitude, longitude) of cluster centroid
        """
        avg_lat = np.mean([p.latitude for p in points])
        avg_lon = np.mean([p.longitude for p in points])
        return (avg_lat, avg_lon)
    
    def _calculate_cluster_radius(self, points: List[GeoPoint]) -> float:
        """
        Calculate cluster radius using maximum distance from centroid.
        
        Args:
            points: List of points in a cluster
        
        Returns:
            Radius in kilometers
        """
        centroid_lat, centroid_lon = self._calculate_centroid(points)
        
        max_distance = max(
            SimilarityCalculator.haversine_distance(
                centroid_lat, centroid_lon, 
                point.latitude, point.longitude
            ) 
            for point in points
        )
        
        return max_distance
    
    def _calculate_diversity_score(self, points: List[GeoPoint]) -> float:
        """
        Calculate cluster diversity based on metadata.
        
        Args:
            points: List of points in a cluster
        
        Returns:
            Diversity score (0-1)
        """
        if not points or 'type' not in points[0].metadata:
            return 0.0
        
        unique_types = len(set(point.metadata.get('type', '') for point in points))
        return unique_types / len(points)