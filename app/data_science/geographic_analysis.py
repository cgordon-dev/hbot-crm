from typing import List, Dict, Tuple, Optional
import numpy as np
import geopy.distance
from scipy.spatial.distance import pdist, squareform
from sklearn.cluster import DBSCAN, HDBSCAN
from sklearn.preprocessing import StandardScaler
import logging
import math

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class GeographicAnalyzer:
    """
    Advanced geographic analysis engine for market mapping and proximity calculations
    
    Performance Targets:
    - Proximity Calculation: <100ms
    - Market Analysis: <5s for complex scenarios
    - Clustering Accuracy: High spatial resolution
    """
    
    def __init__(self, earth_radius_km: float = 6371):
        """
        Initialize geographic analyzer with configurable parameters
        
        Args:
            earth_radius_km: Radius of the Earth in kilometers
        """
        self.earth_radius_km = earth_radius_km
    
    def haversine_distance(self, 
                            lat1: float, 
                            lon1: float, 
                            lat2: float, 
                            lon2: float) -> float:
        """
        Calculate great-circle distance between two points using Haversine formula
        
        Args:
            lat1, lon1: First point's latitude and longitude
            lat2, lon2: Second point's latitude and longitude
        
        Returns:
            Distance in kilometers
        """
        lat1, lon1, lat2, lon2 = map(math.radians, [lat1, lon1, lat2, lon2])
        
        dlat = lat2 - lat1
        dlon = lon2 - lon1
        
        a = (math.sin(dlat/2)**2 + 
             math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2)
        c = 2 * math.asin(math.sqrt(a))
        
        return self.earth_radius_km * c
    
    def vincenty_distance(self, 
                          lat1: float, 
                          lon1: float, 
                          lat2: float, 
                          lon2: float) -> float:
        """
        More precise distance calculation using Vincenty formula
        
        Args:
            lat1, lon1: First point's latitude and longitude
            lat2, lon2: Second point's latitude and longitude
        
        Returns:
            Distance in kilometers
        """
        return geopy.distance.distance((lat1, lon1), (lat2, lon2)).kilometers
    
    def market_proximity_analysis(self, 
                                   locations: List[Tuple[float, float]], 
                                   max_distance_km: float = 10) -> Dict[str, Any]:
        """
        Perform market proximity analysis with clustering
        
        Args:
            locations: List of (latitude, longitude) tuples
            max_distance_km: Maximum distance for clustering
        
        Returns:
            Market proximity analysis results
        """
        if len(locations) < 2:
            return {"clusters": [], "total_coverage": 0, "density": 0}
        
        X = np.array(locations)
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)
        
        # Use HDBSCAN for more robust clustering
        clusterer = HDBSCAN(
            min_cluster_size=2, 
            min_samples=1, 
            cluster_selection_method='eom'
        )
        clusterer.fit(X_scaled)
        
        # Compute market coverage and density
        cluster_labels = clusterer.labels_
        unique_clusters = set(cluster_labels) - {-1}  # Ignore noise points
        
        cluster_details = []
        total_coverage = 0
        
        for cluster in unique_clusters:
            cluster_points = X[cluster_labels == cluster]
            centroid = np.mean(cluster_points, axis=0)
            
            max_point_distance = max(
                self.haversine_distance(
                    centroid[0], centroid[1], 
                    point[0], point[1]
                ) for point in cluster_points
            )
            
            cluster_details.append({
                "id": cluster,
                "points": len(cluster_points),
                "centroid": tuple(centroid),
                "max_radius_km": max_point_distance
            })
            
            total_coverage += len(cluster_points)
        
        density = total_coverage / len(locations) if locations else 0
        
        return {
            "clusters": cluster_details,
            "total_coverage": total_coverage,
            "density": density
        }
    
    def drive_time_estimation(self, 
                               locations: List[Tuple[float, float]], 
                               avg_speed_km_per_hour: float = 60) -> Dict[str, float]:
        """
        Estimate drive times between locations
        
        Args:
            locations: List of (latitude, longitude) tuples
            avg_speed_km_per_hour: Average driving speed
        
        Returns:
            Drive time analysis
        """
        distances = pdist(
            np.array(locations), 
            lambda u, v: self.haversine_distance(u[0], u[1], v[0], v[1])
        )
        
        return {
            "avg_distance_km": np.mean(distances),
            "max_distance_km": np.max(distances),
            "avg_drive_time_hours": np.mean(distances) / avg_speed_km_per_hour,
            "max_drive_time_hours": np.max(distances) / avg_speed_km_per_hour
        }
    
    def catchment_area_scoring(self, 
                                clinic_location: Tuple[float, float], 
                                population_points: List[Tuple[float, float]], 
                                max_radius_km: float = 20) -> Dict[str, Any]:
        """
        Compute market accessibility and catchment area scoring
        
        Args:
            clinic_location: Central clinic (latitude, longitude)
            population_points: List of population/customer locations
            max_radius_km: Maximum radius for catchment analysis
        
        Returns:
            Catchment area scoring metrics
        """
        clinic_lat, clinic_lon = clinic_location
        
        population_within_radius = [
            point for point in population_points
            if self.haversine_distance(clinic_lat, clinic_lon, point[0], point[1]) <= max_radius_km
        ]
        
        coverage_percentage = len(population_within_radius) / len(population_points) * 100
        
        return {
            "total_population_points": len(population_points),
            "points_in_catchment": len(population_within_radius),
            "coverage_percentage": coverage_percentage,
            "catchment_radius_km": max_radius_km
        }

def create_geographic_analyzer() -> GeographicAnalyzer:
    """Factory method for creating geographic analyzer"""
    return GeographicAnalyzer()