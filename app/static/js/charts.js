/**
 * ClinicLead CRM - Chart.js Integration
 * 
 * Provides Chart.js configuration, themes, and dashboard-specific charts
 * with responsive design and accessibility features.
 */

'use strict';

// Extend ClinicLead namespace for charts
ClinicLead.charts = ClinicLead.charts || {};

/**
 * Chart Configuration and Themes
 */
ClinicLead.charts.config = {
    // Color palette matching our design system
    colors: {
        primary: '#0066cc',
        primaryLight: '#3399ff',
        primaryDark: '#004499',
        secondary: '#00b894',
        accent: '#fd79a8',
        warning: '#fdcb6e',
        error: '#e84393',
        success: '#00b894',
        info: '#74b9ff',
        gray: {
            50: '#f9fafb',
            100: '#f3f4f6',
            200: '#e5e7eb',
            300: '#d1d5db',
            400: '#9ca3af',
            500: '#6b7280',
            600: '#4b5563',
            700: '#374151',
            800: '#1f2937',
            900: '#111827'
        }
    },
    
    // Chart defaults
    defaults: {
        font: {
            family: '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif',
            size: 12
        },
        responsive: true,
        maintainAspectRatio: false,
        plugins: {
            legend: {
                position: 'bottom',
                labels: {
                    usePointStyle: true,
                    padding: 20,
                    font: {
                        size: 11
                    }
                }
            },
            tooltip: {
                backgroundColor: 'rgba(17, 24, 39, 0.95)',
                titleColor: '#f9fafb',
                bodyColor: '#f9fafb',
                borderColor: '#374151',
                borderWidth: 1,
                cornerRadius: 8,
                displayColors: true,
                intersect: false,
                mode: 'index'
            }
        },
        scales: {
            x: {
                grid: {
                    color: '#e5e7eb',
                    borderColor: '#d1d5db'
                },
                ticks: {
                    color: '#6b7280',
                    font: {
                        size: 11
                    }
                }
            },
            y: {
                grid: {
                    color: '#e5e7eb',
                    borderColor: '#d1d5db'
                },
                ticks: {
                    color: '#6b7280',
                    font: {
                        size: 11
                    }
                }
            }
        }
    }
};

/**
 * Chart Instance Storage
 */
ClinicLead.charts.instances = {};

/**
 * Initialize Chart.js defaults
 */
ClinicLead.charts.init = function() {
    // Apply global defaults
    Chart.defaults.font = this.config.defaults.font;
    Chart.defaults.responsive = this.config.defaults.responsive;
    Chart.defaults.maintainAspectRatio = this.config.defaults.maintainAspectRatio;
    Chart.defaults.plugins = this.config.defaults.plugins;
    Chart.defaults.scales = this.config.defaults.scales;
    
    // Configure Chart.js for accessibility
    Chart.defaults.plugins.legend.onHover = function(evt, legendItem, legend) {
        legend.chart.canvas.style.cursor = 'pointer';
    };
    
    Chart.defaults.plugins.legend.onLeave = function(evt, legendItem, legend) {
        legend.chart.canvas.style.cursor = 'default';
    };
};

/**
 * Create Lead Scoring Trends Chart
 */
ClinicLead.charts.createLeadScoringChart = function(elementId, data) {
    const ctx = document.getElementById(elementId);
    if (!ctx) {
        console.warn('Chart element not found:', elementId);
        return null;
    }

    // Destroy existing chart if it exists
    if (this.instances[elementId]) {
        this.instances[elementId].destroy();
    }

    const config = {
        type: 'line',
        data: {
            labels: data.labels || [],
            datasets: [{
                label: 'Total Leads',
                data: data.totalLeads || [],
                borderColor: this.config.colors.primary,
                backgroundColor: this.config.colors.primary + '20',
                borderWidth: 3,
                fill: true,
                tension: 0.4,
                pointBackgroundColor: this.config.colors.primary,
                pointBorderColor: '#ffffff',
                pointBorderWidth: 2,
                pointRadius: 4,
                pointHoverRadius: 6
            }, {
                label: 'HBOT Qualified',
                data: data.hbotQualified || [],
                borderColor: this.config.colors.success,
                backgroundColor: this.config.colors.success + '20',
                borderWidth: 3,
                fill: true,
                tension: 0.4,
                pointBackgroundColor: this.config.colors.success,
                pointBorderColor: '#ffffff',
                pointBorderWidth: 2,
                pointRadius: 4,
                pointHoverRadius: 6
            }, {
                label: 'High Score (>80)',
                data: data.highScore || [],
                borderColor: this.config.colors.warning,
                backgroundColor: this.config.colors.warning + '20',
                borderWidth: 2,
                fill: false,
                tension: 0.4,
                pointBackgroundColor: this.config.colors.warning,
                pointBorderColor: '#ffffff',
                pointBorderWidth: 2,
                pointRadius: 3,
                pointHoverRadius: 5
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            interaction: {
                intersect: false,
                mode: 'index'
            },
            plugins: {
                title: {
                    display: false
                },
                legend: {
                    position: 'bottom',
                    labels: {
                        usePointStyle: true,
                        padding: 20
                    }
                },
                tooltip: {
                    callbacks: {
                        title: function(context) {
                            return 'Date: ' + context[0].label;
                        },
                        label: function(context) {
                            return context.dataset.label + ': ' + context.parsed.y.toLocaleString();
                        }
                    }
                }
            },
            scales: {
                x: {
                    title: {
                        display: true,
                        text: 'Date',
                        color: this.config.colors.gray[600]
                    },
                    grid: {
                        color: this.config.colors.gray[200]
                    }
                },
                y: {
                    title: {
                        display: true,
                        text: 'Number of Leads',
                        color: this.config.colors.gray[600]
                    },
                    grid: {
                        color: this.config.colors.gray[200]
                    },
                    beginAtZero: true,
                    ticks: {
                        callback: function(value) {
                            return value.toLocaleString();
                        }
                    }
                }
            },
            animation: {
                duration: 1000,
                easing: 'easeOutCubic'
            }
        }
    };

    const chart = new Chart(ctx, config);
    this.instances[elementId] = chart;
    
    // Add accessibility attributes
    ctx.setAttribute('role', 'img');
    ctx.setAttribute('aria-label', 'Lead scoring trends chart showing total leads and HBOT qualified leads over time');
    
    return chart;
};

/**
 * Create HBOT Score Distribution Chart
 */
ClinicLead.charts.createHbotDistributionChart = function(elementId, data) {
    const ctx = document.getElementById(elementId);
    if (!ctx) {
        console.warn('Chart element not found:', elementId);
        return null;
    }

    // Destroy existing chart if it exists
    if (this.instances[elementId]) {
        this.instances[elementId].destroy();
    }

    const config = {
        type: 'doughnut',
        data: {
            labels: data.labels || ['High (80-100)', 'Medium (60-79)', 'Low (40-59)', 'Very Low (0-39)'],
            datasets: [{
                label: 'HBOT Score Distribution',
                data: data.values || [0, 0, 0, 0],
                backgroundColor: [
                    this.config.colors.success,
                    this.config.colors.warning,
                    this.config.colors.info,
                    this.config.colors.error
                ],
                borderColor: [
                    this.config.colors.success,
                    this.config.colors.warning,
                    this.config.colors.info,
                    this.config.colors.error
                ],
                borderWidth: 2,
                hoverOffset: 8
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            cutout: '60%',
            plugins: {
                legend: {
                    position: 'bottom',
                    labels: {
                        usePointStyle: true,
                        padding: 15,
                        generateLabels: function(chart) {
                            const data = chart.data;
                            if (data.labels.length && data.datasets.length) {
                                const dataset = data.datasets[0];
                                return data.labels.map((label, i) => {
                                    const value = dataset.data[i];
                                    const total = dataset.data.reduce((a, b) => a + b, 0);
                                    const percentage = total > 0 ? ((value / total) * 100).toFixed(1) : 0;
                                    
                                    return {
                                        text: `${label}: ${value} (${percentage}%)`,
                                        fillStyle: dataset.backgroundColor[i],
                                        strokeStyle: dataset.borderColor[i],
                                        lineWidth: dataset.borderWidth,
                                        pointStyle: 'circle',
                                        hidden: false,
                                        index: i
                                    };
                                });
                            }
                            return [];
                        }
                    }
                },
                tooltip: {
                    callbacks: {
                        label: function(context) {
                            const label = context.label || '';
                            const value = context.parsed || 0;
                            const total = context.dataset.data.reduce((a, b) => a + b, 0);
                            const percentage = total > 0 ? ((value / total) * 100).toFixed(1) : 0;
                            return `${label}: ${value.toLocaleString()} leads (${percentage}%)`;
                        }
                    }
                }
            },
            animation: {
                duration: 1200,
                easing: 'easeOutCubic'
            }
        }
    };

    const chart = new Chart(ctx, config);
    this.instances[elementId] = chart;
    
    // Add center text for total count
    const total = (data.values || []).reduce((a, b) => a + b, 0);
    this.addCenterText(chart, total.toLocaleString(), 'Total Leads');
    
    // Add accessibility attributes
    ctx.setAttribute('role', 'img');
    ctx.setAttribute('aria-label', `HBOT score distribution chart showing ${total} leads across different score ranges`);
    
    return chart;
};

/**
 * Create Geographic Distribution Chart
 */
ClinicLead.charts.createGeographicChart = function(elementId, data) {
    const ctx = document.getElementById(elementId);
    if (!ctx) {
        console.warn('Chart element not found:', elementId);
        return null;
    }

    // Destroy existing chart if it exists
    if (this.instances[elementId]) {
        this.instances[elementId].destroy();
    }

    const config = {
        type: 'bar',
        data: {
            labels: data.labels || [],
            datasets: [{
                label: 'Total Leads',
                data: data.totalLeads || [],
                backgroundColor: this.config.colors.primary + '80',
                borderColor: this.config.colors.primary,
                borderWidth: 1,
                borderRadius: 4,
                borderSkipped: false
            }, {
                label: 'HBOT Qualified',
                data: data.hbotQualified || [],
                backgroundColor: this.config.colors.success + '80',
                borderColor: this.config.colors.success,
                borderWidth: 1,
                borderRadius: 4,
                borderSkipped: false
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            indexAxis: 'y',
            plugins: {
                legend: {
                    position: 'bottom',
                    labels: {
                        usePointStyle: true,
                        padding: 15
                    }
                },
                tooltip: {
                    callbacks: {
                        title: function(context) {
                            return 'State: ' + context[0].label;
                        },
                        label: function(context) {
                            return context.dataset.label + ': ' + context.parsed.x.toLocaleString();
                        }
                    }
                }
            },
            scales: {
                x: {
                    title: {
                        display: true,
                        text: 'Number of Leads',
                        color: this.config.colors.gray[600]
                    },
                    grid: {
                        color: this.config.colors.gray[200]
                    },
                    beginAtZero: true,
                    ticks: {
                        callback: function(value) {
                            return value.toLocaleString();
                        }
                    }
                },
                y: {
                    title: {
                        display: true,
                        text: 'State',
                        color: this.config.colors.gray[600]
                    },
                    grid: {
                        color: this.config.colors.gray[200]
                    }
                }
            },
            animation: {
                duration: 1000,
                easing: 'easeOutCubic'
            }
        }
    };

    const chart = new Chart(ctx, config);
    this.instances[elementId] = chart;
    
    // Add accessibility attributes
    ctx.setAttribute('role', 'img');
    ctx.setAttribute('aria-label', 'Geographic distribution chart showing lead counts by state');
    
    return chart;
};

/**
 * Add center text to doughnut charts
 */
ClinicLead.charts.addCenterText = function(chart, primaryText, secondaryText) {
    const centerTextPlugin = {
        id: 'centerText',
        beforeDraw: function(chart) {
            const ctx = chart.ctx;
            const centerX = chart.chartArea.left + (chart.chartArea.right - chart.chartArea.left) / 2;
            const centerY = chart.chartArea.top + (chart.chartArea.bottom - chart.chartArea.top) / 2;
            
            ctx.save();
            ctx.textAlign = 'center';
            ctx.textBaseline = 'middle';
            
            // Primary text (number)
            ctx.font = 'bold 24px -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif';
            ctx.fillStyle = ClinicLead.charts.config.colors.gray[900];
            ctx.fillText(primaryText, centerX, centerY - 8);
            
            // Secondary text (label)
            ctx.font = '12px -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif';
            ctx.fillStyle = ClinicLead.charts.config.colors.gray[600];
            ctx.fillText(secondaryText, centerX, centerY + 12);
            
            ctx.restore();
        }
    };
    
    if (!chart.options.plugins) {
        chart.options.plugins = {};
    }
    chart.options.plugins.centerText = centerTextPlugin;
    
    // Register the plugin
    if (!Chart.registry.plugins.get('centerText')) {
        Chart.register(centerTextPlugin);
    }
};

/**
 * Initialize Dashboard Charts
 */
ClinicLead.charts.initDashboard = function(data) {
    try {
        // Initialize Chart.js defaults
        this.init();
        
        // Create lead scoring trends chart
        if (data.leadScoringData) {
            setTimeout(() => {
                this.createLeadScoringChart('lead-scoring-chart', data.leadScoringData);
            }, 100);
        }
        
        // Create HBOT distribution chart
        if (data.hbotDistribution) {
            setTimeout(() => {
                this.createHbotDistributionChart('hbot-distribution-chart', data.hbotDistribution);
            }, 200);
        }
        
        // Create geographic chart
        if (data.geographicData) {
            setTimeout(() => {
                this.createGeographicChart('geographic-chart', data.geographicData);
            }, 300);
        }
        
        console.log('Dashboard charts initialized successfully');
    } catch (error) {
        console.error('Error initializing dashboard charts:', error);
    }
};

/**
 * Update Scoring Trends Chart with New Period
 */
ClinicLead.charts.updateScoringTrends = function(period) {
    const chart = this.instances['lead-scoring-chart'];
    if (!chart) {
        console.warn('Lead scoring chart not found');
        return;
    }
    
    // Show loading state
    const chartContainer = document.getElementById('lead-scoring-chart').parentElement;
    const loadingOverlay = document.createElement('div');
    loadingOverlay.className = 'loading-chart absolute inset-0 bg-white bg-opacity-90 z-10';
    loadingOverlay.innerHTML = `
        <div class="loading mr-3"></div>
        <span class="text-gray-500">Updating chart...</span>
    `;
    chartContainer.style.position = 'relative';
    chartContainer.appendChild(loadingOverlay);
    
    // Fetch new data
    fetch(`/api/v1/dashboard/scoring-trends?period=${period}`)
        .then(response => response.json())
        .then(data => {
            // Update chart data
            chart.data.labels = data.labels || [];
            chart.data.datasets[0].data = data.totalLeads || [];
            chart.data.datasets[1].data = data.hbotQualified || [];
            chart.data.datasets[2].data = data.highScore || [];
            
            // Animate the update
            chart.update('active');
            
            // Remove loading overlay
            setTimeout(() => {
                chartContainer.removeChild(loadingOverlay);
            }, 500);
        })
        .catch(error => {
            console.error('Error updating scoring trends:', error);
            ClinicLead.toast.show('Failed to update chart data', 'error');
            chartContainer.removeChild(loadingOverlay);
        });
};

/**
 * Reinitialize Dashboard Charts (after data refresh)
 */
ClinicLead.charts.reinitializeDashboard = function() {
    // Get updated data from the page
    fetch('/api/v1/dashboard/chart-data')
        .then(response => response.json())
        .then(data => {
            this.initDashboard(data);
        })
        .catch(error => {
            console.error('Error reinitializing dashboard charts:', error);
        });
};

/**
 * Resize all charts (for responsive behavior)
 */
ClinicLead.charts.resizeAll = function() {
    Object.values(this.instances).forEach(chart => {
        if (chart && typeof chart.resize === 'function') {
            chart.resize();
        }
    });
};

/**
 * Destroy all charts
 */
ClinicLead.charts.destroyAll = function() {
    Object.values(this.instances).forEach(chart => {
        if (chart && typeof chart.destroy === 'function') {
            chart.destroy();
        }
    });
    this.instances = {};
};

/**
 * Theme-aware chart updates
 */
ClinicLead.charts.updateTheme = function(theme) {
    const isDark = theme === 'dark';
    const textColor = isDark ? '#f9fafb' : '#374151';
    const gridColor = isDark ? '#374151' : '#e5e7eb';
    const backgroundColor = isDark ? 'rgba(31, 41, 55, 0.95)' : 'rgba(17, 24, 39, 0.95)';
    
    Object.values(this.instances).forEach(chart => {
        if (chart && chart.options) {
            // Update colors
            if (chart.options.scales) {
                Object.keys(chart.options.scales).forEach(scaleKey => {
                    const scale = chart.options.scales[scaleKey];
                    if (scale.grid) {
                        scale.grid.color = gridColor;
                    }
                    if (scale.ticks) {
                        scale.ticks.color = textColor;
                    }
                    if (scale.title) {
                        scale.title.color = textColor;
                    }
                });
            }
            
            if (chart.options.plugins && chart.options.plugins.tooltip) {
                chart.options.plugins.tooltip.backgroundColor = backgroundColor;
                chart.options.plugins.tooltip.titleColor = isDark ? '#f9fafb' : '#f9fafb';
                chart.options.plugins.tooltip.bodyColor = isDark ? '#f9fafb' : '#f9fafb';
            }
            
            if (chart.options.plugins && chart.options.plugins.legend && chart.options.plugins.legend.labels) {
                chart.options.plugins.legend.labels.color = textColor;
            }
            
            // Update chart
            chart.update();
        }
    });
};

// Listen for window resize events
window.addEventListener('resize', ClinicLead.utils.throttle(() => {
    ClinicLead.charts.resizeAll();
}, 250));

// Listen for theme changes
document.addEventListener('DOMContentLoaded', function() {
    const observer = new MutationObserver(function(mutations) {
        mutations.forEach(function(mutation) {
            if (mutation.type === 'attributes' && mutation.attributeName === 'data-theme') {
                const theme = document.documentElement.getAttribute('data-theme');
                ClinicLead.charts.updateTheme(theme);
            }
        });
    });
    
    observer.observe(document.documentElement, {
        attributes: true,
        attributeFilter: ['data-theme']
    });
});