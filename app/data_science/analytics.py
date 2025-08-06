import numpy as np
import pandas as pd
import scipy.stats as stats
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass, asdict

@dataclass
class StatisticalTest:
    """Container for statistical test results."""
    test_name: str
    statistic: float
    p_value: float
    significant: bool
    alpha: float = 0.05

class StatisticalAnalyzer:
    """
    Comprehensive statistical analysis toolkit for CRM data.
    Provides advanced statistical tests and descriptive analytics.
    """
    @staticmethod
    def descriptive_stats(df: pd.DataFrame, columns: Optional[List[str]] = None) -> Dict[str, Dict[str, float]]:
        """
        Compute comprehensive descriptive statistics for numeric columns.
        
        Args:
            df (pd.DataFrame): Input dataframe
            columns (Optional[List[str]]): Columns to analyze. If None, all numeric columns.
        
        Returns:
            Dict of descriptive statistics for each column
        """
        columns = columns or df.select_dtypes(include=[np.number]).columns
        return {col: df[col].describe().to_dict() for col in columns}
    
    @staticmethod
    def normality_test(data: np.ndarray, method: str = 'shapiro') -> StatisticalTest:
        """
        Test whether data follows a normal distribution.
        
        Args:
            data (np.ndarray): Input data
            method (str): Normality test method ('shapiro' or 'anderson')
        
        Returns:
            StatisticalTest result
        """
        if method == 'shapiro':
            statistic, p_value = stats.shapiro(data)
        elif method == 'anderson':
            result = stats.anderson(data)
            statistic, p_value = result.statistic, result.critical_values[2]
        else:
            raise ValueError("Unsupported normality test method")
        
        return StatisticalTest(
            test_name=f'{method}_normality_test',
            statistic=statistic,
            p_value=p_value,
            significant=p_value < 0.05
        )
    
    @staticmethod
    def t_test(group1: np.ndarray, group2: np.ndarray, equal_var: bool = False) -> StatisticalTest:
        """
        Perform t-test to compare two groups.
        
        Args:
            group1 (np.ndarray): First group of data
            group2 (np.ndarray): Second group of data
            equal_var (bool): Assume equal variance
        
        Returns:
            StatisticalTest result
        """
        statistic, p_value = stats.ttest_ind(group1, group2, equal_var=equal_var)
        
        return StatisticalTest(
            test_name='independent_t_test',
            statistic=statistic,
            p_value=p_value,
            significant=p_value < 0.05
        )
    
    @staticmethod
    def correlation_analysis(df: pd.DataFrame, method: str = 'pearson') -> Dict[str, np.ndarray]:
        """
        Compute correlation matrix for numeric columns.
        
        Args:
            df (pd.DataFrame): Input dataframe
            method (str): Correlation method ('pearson', 'spearman')
        
        Returns:
            Correlation matrix and p-values
        """
        numeric_cols = df.select_dtypes(include=[np.number]).columns
        correlation_matrix = df[numeric_cols].corr(method=method)
        
        # Optional: Compute p-values for correlations
        def corr_pvalue(col1: str, col2: str) -> float:
            return stats.pearsonr(df[col1], df[col2])[1]
        
        p_value_matrix = pd.DataFrame(
            [[corr_pvalue(col1, col2) for col2 in numeric_cols] for col1 in numeric_cols],
            columns=numeric_cols,
            index=numeric_cols
        )
        
        return {
            'correlation_matrix': correlation_matrix.values,
            'p_value_matrix': p_value_matrix.values
        }
    
    def time_series_decomposition(self, series: pd.Series) -> Dict[str, pd.Series]:
        """
        Decompose time series into trend, seasonal, and residual components.
        
        Args:
            series (pd.Series): Input time series
        
        Returns:
            Dict of decomposed time series components
        """
        from statsmodels.tsa.seasonal import seasonal_decompose
        
        decomposition = seasonal_decompose(series, period=12)  # Assumes monthly data
        
        return {
            'original': series,
            'trend': decomposition.trend,
            'seasonal': decomposition.seasonal,
            'residual': decomposition.resid
        }
    
    def hypothesis_test_report(self, tests: List[StatisticalTest]) -> Dict[str, Any]:
        """
        Generate a comprehensive hypothesis test report.
        
        Args:
            tests (List[StatisticalTest]): List of statistical tests
        
        Returns:
            Detailed hypothesis test report
        """
        return {
            'tests': [asdict(test) for test in tests],
            'significant_tests': [asdict(test) for test in tests if test.significant],
            'total_tests': len(tests),
            'significant_count': sum(1 for test in tests if test.significant)
        }

# Singleton for convenient global access
statistical_analyzer = StatisticalAnalyzer()