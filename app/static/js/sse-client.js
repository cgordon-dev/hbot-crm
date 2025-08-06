/**
 * SSE Client for Real-time Events
 * 
 * JavaScript SSE client with automatic reconnection, error handling,
 * event buffering, and DOM update integration for real-time lead updates
 * and dashboard notifications.
 */

class SSEClient {
    constructor(options = {}) {
        // Configuration
        this.baseUrl = options.baseUrl || '/api/v1/realtime';
        this.reconnectInterval = options.reconnectInterval || 3000;
        this.maxReconnectAttempts = options.maxReconnectAttempts || 10;
        this.heartbeatInterval = options.heartbeatInterval || 30000;
        this.eventBufferSize = options.eventBufferSize || 1000;
        this.debugMode = options.debugMode || false;
        
        // State
        this.eventSource = null;
        this.reconnectAttempts = 0;
        this.isConnected = false;
        this.connectionId = null;
        this.lastEventId = null;
        this.subscriptionFilters = new Set(options.subscriptionFilters || []);
        this.eventBuffer = [];
        this.heartbeatTimer = null;
        this.reconnectTimer = null;
        
        // Event handlers
        this.eventHandlers = new Map();
        this.connectionHandlers = [];
        this.errorHandlers = [];
        
        // Statistics
        this.stats = {
            eventsReceived: 0,
            reconnectCount: 0,
            lastEventTime: null,
            connectionStartTime: null,
            totalDowntime: 0
        };
        
        // Authentication
        this.authToken = options.authToken || null;
        this.userId = options.userId || null;
        
        this.log('SSE Client initialized', this.getConfig());
    }
    
    /**
     * Get client configuration
     */
    getConfig() {
        return {
            baseUrl: this.baseUrl,
            reconnectInterval: this.reconnectInterval,
            maxReconnectAttempts: this.maxReconnectAttempts,
            subscriptionFilters: Array.from(this.subscriptionFilters),
            userId: this.userId,
            debugMode: this.debugMode
        };
    }
    
    /**
     * Connect to SSE endpoint
     */
    connect() {
        if (this.isConnected || this.eventSource) {
            this.log('Already connected or connection in progress');
            return;
        }
        
        this.log('Attempting to connect to SSE endpoint');
        
        // Build connection URL
        const url = new URL(`${this.baseUrl}/stream`, window.location.origin);
        
        if (this.lastEventId) {
            url.searchParams.append('last_event_id', this.lastEventId);
        }
        
        if (this.subscriptionFilters.size > 0) {
            url.searchParams.append('filters', Array.from(this.subscriptionFilters).join(','));
        }
        
        if (this.userId) {
            url.searchParams.append('user_id', this.userId);
        }
        
        // Create EventSource
        this.eventSource = new EventSource(url.toString());
        
        // Set up event listeners
        this.setupEventSourceListeners();
        
        // Start connection timeout
        this.startConnectionTimeout();
    }
    
    /**
     * Setup EventSource event listeners
     */
    setupEventSourceListeners() {
        if (!this.eventSource) return;
        
        this.eventSource.onopen = (event) => {
            this.handleConnectionOpen(event);
        };
        
        this.eventSource.onmessage = (event) => {
            this.handleMessage(event);
        };
        
        this.eventSource.onerror = (event) => {
            this.handleConnectionError(event);
        };
        
        // Handle specific event types
        this.eventSource.addEventListener('connected', (event) => {
            this.handleConnectionEstablished(event);
        });
        
        this.eventSource.addEventListener('ping', (event) => {
            this.handlePing(event);
        });
        
        // Lead events
        this.eventSource.addEventListener('lead_created', (event) => {
            this.handleEvent('lead_created', event);
        });
        
        this.eventSource.addEventListener('lead_updated', (event) => {
            this.handleEvent('lead_updated', event);
        });
        
        this.eventSource.addEventListener('lead_status_changed', (event) => {
            this.handleEvent('lead_status_changed', event);
        });
        
        this.eventSource.addEventListener('hbot_score_updated', (event) => {
            this.handleEvent('hbot_score_updated', event);
        });
        
        this.eventSource.addEventListener('lead_tier_changed', (event) => {
            this.handleEvent('lead_tier_changed', event);
        });
        
        // Dashboard events
        this.eventSource.addEventListener('kpi_updated', (event) => {
            this.handleEvent('kpi_updated', event);
        });
        
        this.eventSource.addEventListener('chart_data_updated', (event) => {
            this.handleEvent('chart_data_updated', event);
        });
        
        this.eventSource.addEventListener('etl_progress', (event) => {
            this.handleEvent('etl_progress', event);
        });
        
        this.eventSource.addEventListener('alert_created', (event) => {
            this.handleEvent('alert_created', event);
        });
        
        // Bulk operation events
        this.eventSource.addEventListener('leads_bulk_import_progress', (event) => {
            this.handleEvent('bulk_progress', event);
        });
        
        this.eventSource.addEventListener('leads_bulk_import_completed', (event) => {
            this.handleEvent('bulk_completed', event);
        });
    }
    
    /**
     * Handle connection open
     */
    handleConnectionOpen(event) {
        this.log('SSE connection opened');
        this.stats.connectionStartTime = Date.now();
        
        // Clear reconnect timer
        this.clearReconnectTimer();
        
        // Start heartbeat monitoring
        this.startHeartbeat();
    }
    
    /**
     * Handle connection established
     */
    handleConnectionEstablished(event) {
        const data = JSON.parse(event.data);
        this.connectionId = data.connection_id;
        this.isConnected = true;
        this.reconnectAttempts = 0;
        
        this.log('SSE connection established', {
            connectionId: this.connectionId,
            timestamp: data.timestamp
        });
        
        // Notify connection handlers
        this.connectionHandlers.forEach(handler => {
            try {
                handler('connected', { connectionId: this.connectionId, event: event });
            } catch (error) {
                this.error('Error in connection handler', error);
            }
        });
        
        // Update UI connection status
        this.updateConnectionStatus('connected');
        
        // Process buffered events
        this.processBufferedEvents();
    }
    
    /**
     * Handle ping events
     */
    handlePing(event) {
        const data = JSON.parse(event.data);
        this.log('Received ping', { timestamp: data.timestamp });
        
        // Reset heartbeat timer
        this.resetHeartbeat();
    }
    
    /**
     * Handle generic message
     */
    handleMessage(event) {
        this.log('Received message', event.data);
        this.lastEventId = event.lastEventId;
        this.stats.eventsReceived++;
        this.stats.lastEventTime = Date.now();
        
        // Reset heartbeat on any message
        this.resetHeartbeat();
    }
    
    /**
     * Handle specific events
     */
    handleEvent(eventType, event) {
        try {
            const data = JSON.parse(event.data);
            this.lastEventId = event.lastEventId;
            this.stats.eventsReceived++;
            this.stats.lastEventTime = Date.now();
            
            this.log(`Received ${eventType} event`, data);
            
            // Buffer event if not connected properly
            if (!this.isConnected) {
                this.bufferEvent(eventType, data, event.lastEventId);
                return;
            }
            
            // Call registered handlers
            const handlers = this.eventHandlers.get(eventType) || [];
            handlers.forEach(handler => {
                try {
                    handler(data, event);
                } catch (error) {
                    this.error(`Error in ${eventType} handler`, error);
                }
            });
            
            // Call default handlers based on event type
            this.callDefaultHandlers(eventType, data, event);
            
        } catch (error) {
            this.error(`Error handling ${eventType} event`, error);
        }
    }
    
    /**
     * Call default event handlers
     */
    callDefaultHandlers(eventType, data, event) {
        switch (eventType) {
            case 'lead_updated':
            case 'lead_created':
                this.updateLeadInUI(data);
                break;
                
            case 'hbot_score_updated':
                this.updateLeadScore(data);
                break;
                
            case 'lead_status_changed':
                this.updateLeadStatus(data);
                break;
                
            case 'kpi_updated':
                this.updateKPI(data);
                break;
                
            case 'chart_data_updated':
                this.updateChart(data);
                break;
                
            case 'etl_progress':
                this.updateETLProgress(data);
                break;
                
            case 'alert_created':
                this.showAlert(data);
                break;
                
            case 'bulk_progress':
                this.updateBulkProgress(data);
                break;
                
            case 'bulk_completed':
                this.showBulkCompleted(data);
                break;
        }
    }
    
    /**
     * Handle connection error
     */
    handleConnectionError(event) {
        this.error('SSE connection error', event);
        this.isConnected = false;
        this.connectionId = null;
        
        // Update UI connection status
        this.updateConnectionStatus('disconnected');
        
        // Stop heartbeat
        this.stopHeartbeat();
        
        // Notify error handlers
        this.errorHandlers.forEach(handler => {
            try {
                handler('connection_error', { event: event, reconnectAttempts: this.reconnectAttempts });
            } catch (error) {
                this.error('Error in error handler', error);
            }
        });
        
        // Attempt reconnection
        this.scheduleReconnect();
    }
    
    /**
     * Schedule reconnection attempt
     */
    scheduleReconnect() {
        if (this.reconnectAttempts >= this.maxReconnectAttempts) {
            this.error('Max reconnection attempts reached, giving up');
            this.updateConnectionStatus('failed');
            return;
        }
        
        this.reconnectAttempts++;
        const delay = Math.min(this.reconnectInterval * Math.pow(1.5, this.reconnectAttempts - 1), 30000);
        
        this.log(`Scheduling reconnection attempt ${this.reconnectAttempts} in ${delay}ms`);
        
        this.reconnectTimer = setTimeout(() => {
            this.stats.reconnectCount++;
            this.reconnect();
        }, delay);
        
        this.updateConnectionStatus('reconnecting', delay);
    }
    
    /**
     * Reconnect to SSE
     */
    reconnect() {
        this.log('Attempting to reconnect');
        this.cleanup();
        this.connect();
    }
    
    /**
     * Disconnect from SSE
     */
    disconnect() {
        this.log('Disconnecting from SSE');
        this.cleanup();
        this.isConnected = false;
        this.connectionId = null;
        this.updateConnectionStatus('disconnected');
    }
    
    /**
     * Cleanup resources
     */
    cleanup() {
        if (this.eventSource) {
            this.eventSource.close();
            this.eventSource = null;
        }
        
        this.clearReconnectTimer();
        this.stopHeartbeat();
    }
    
    /**
     * Clear reconnect timer
     */
    clearReconnectTimer() {
        if (this.reconnectTimer) {
            clearTimeout(this.reconnectTimer);
            this.reconnectTimer = null;
        }
    }
    
    /**
     * Start heartbeat monitoring
     */
    startHeartbeat() {
        this.resetHeartbeat();
    }
    
    /**
     * Reset heartbeat timer
     */
    resetHeartbeat() {
        this.stopHeartbeat();
        
        this.heartbeatTimer = setTimeout(() => {
            this.log('Heartbeat timeout, connection may be dead');
            this.handleConnectionError({ type: 'heartbeat_timeout' });
        }, this.heartbeatInterval + 5000); // Add 5s buffer
    }
    
    /**
     * Stop heartbeat monitoring
     */
    stopHeartbeat() {
        if (this.heartbeatTimer) {
            clearTimeout(this.heartbeatTimer);
            this.heartbeatTimer = null;
        }
    }
    
    /**
     * Start connection timeout
     */
    startConnectionTimeout() {
        setTimeout(() => {
            if (!this.isConnected && this.eventSource) {
                this.log('Connection timeout');
                this.handleConnectionError({ type: 'connection_timeout' });
            }
        }, 10000); // 10 second timeout
    }
    
    /**
     * Buffer event when disconnected
     */
    bufferEvent(eventType, data, eventId) {
        if (this.eventBuffer.length >= this.eventBufferSize) {
            this.eventBuffer.shift(); // Remove oldest event
        }
        
        this.eventBuffer.push({
            eventType: eventType,
            data: data,
            eventId: eventId,
            timestamp: Date.now()
        });
        
        this.log('Event buffered', { eventType, bufferSize: this.eventBuffer.length });
    }
    
    /**
     * Process buffered events
     */
    processBufferedEvents() {
        if (this.eventBuffer.length === 0) return;
        
        this.log(`Processing ${this.eventBuffer.length} buffered events`);
        
        const events = [...this.eventBuffer];
        this.eventBuffer = [];
        
        events.forEach(bufferedEvent => {
            // Call handlers for buffered events
            const handlers = this.eventHandlers.get(bufferedEvent.eventType) || [];
            handlers.forEach(handler => {
                try {
                    handler(bufferedEvent.data, { lastEventId: bufferedEvent.eventId });
                } catch (error) {
                    this.error(`Error processing buffered ${bufferedEvent.eventType} event`, error);
                }
            });
            
            // Call default handlers
            this.callDefaultHandlers(bufferedEvent.eventType, bufferedEvent.data, { lastEventId: bufferedEvent.eventId });
        });
    }
    
    /**
     * Subscribe to event type
     */
    on(eventType, handler) {
        if (!this.eventHandlers.has(eventType)) {
            this.eventHandlers.set(eventType, []);
        }
        this.eventHandlers.get(eventType).push(handler);
        this.log(`Subscribed to ${eventType} events`);
    }
    
    /**
     * Unsubscribe from event type
     */
    off(eventType, handler) {
        const handlers = this.eventHandlers.get(eventType);
        if (handlers) {
            const index = handlers.indexOf(handler);
            if (index > -1) {
                handlers.splice(index, 1);
                this.log(`Unsubscribed from ${eventType} events`);
            }
        }
    }
    
    /**
     * Add connection status handler
     */
    onConnectionChange(handler) {
        this.connectionHandlers.push(handler);
    }
    
    /**
     * Add error handler
     */
    onError(handler) {
        this.errorHandlers.push(handler);
    }
    
    /**
     * Update subscription filters
     */
    updateFilters(filters) {
        this.subscriptionFilters = new Set(filters);
        this.log('Subscription filters updated', Array.from(this.subscriptionFilters));
        
        // Reconnect with new filters
        if (this.isConnected) {
            this.reconnect();
        }
    }
    
    /**
     * Get connection statistics
     */
    getStats() {
        return {
            ...this.stats,
            isConnected: this.isConnected,
            connectionId: this.connectionId,
            reconnectAttempts: this.reconnectAttempts,
            bufferedEvents: this.eventBuffer.length,
            subscriptionFilters: Array.from(this.subscriptionFilters)
        };
    }
    
    // UI Update Methods
    
    /**
     * Update lead in UI
     */
    updateLeadInUI(data) {
        const leadId = data.lead_id;
        const leadElement = document.querySelector(`[data-lead-id="${leadId}"]`);
        
        if (leadElement) {
            // Update lead data attributes
            if (data.changes) {
                Object.entries(data.changes).forEach(([field, change]) => {
                    const fieldElement = leadElement.querySelector(`[data-field="${field}"]`);
                    if (fieldElement) {
                        fieldElement.textContent = change.new;
                        fieldElement.classList.add('updated');
                        
                        // Remove highlight after animation
                        setTimeout(() => {
                            fieldElement.classList.remove('updated');
                        }, 2000);
                    }
                });
            }
            
            this.log('Updated lead in UI', { leadId, changes: data.changes });
        }
    }
    
    /**
     * Update lead score
     */
    updateLeadScore(data) {
        const leadId = data.lead_id;
        const scoreElement = document.querySelector(`[data-lead-id="${leadId}"] [data-field="hbot_score"]`);
        
        if (scoreElement) {
            const oldScore = parseFloat(scoreElement.textContent) || 0;
            const newScore = data.new_score;
            
            scoreElement.textContent = newScore.toFixed(1);
            scoreElement.classList.add('score-updated');
            
            // Add trend indicator
            if (oldScore && newScore > oldScore) {
                scoreElement.classList.add('score-increased');
            } else if (oldScore && newScore < oldScore) {
                scoreElement.classList.add('score-decreased');
            }
            
            // Show score breakdown tooltip
            if (data.score_breakdown) {
                this.showScoreBreakdown(scoreElement, data.score_breakdown);
            }
            
            setTimeout(() => {
                scoreElement.classList.remove('score-updated', 'score-increased', 'score-decreased');
            }, 3000);
            
            this.log('Updated lead score', { leadId, oldScore, newScore });
        }
    }
    
    /**
     * Update lead status
     */
    updateLeadStatus(data) {
        const leadId = data.lead_id;
        const statusElement = document.querySelector(`[data-lead-id="${leadId}"] [data-field="status"]`);
        
        if (statusElement) {
            statusElement.textContent = data.new_status;
            statusElement.className = `status status-${data.new_status.toLowerCase().replace(' ', '-')}`;
            statusElement.classList.add('status-changed');
            
            setTimeout(() => {
                statusElement.classList.remove('status-changed');
            }, 2000);
            
            this.log('Updated lead status', { leadId, oldStatus: data.old_status, newStatus: data.new_status });
        }
    }
    
    /**
     * Update KPI display
     */
    updateKPI(data) {
        const kpiElement = document.querySelector(`[data-kpi="${data.kpi_type}"]`);
        
        if (kpiElement) {
            const valueElement = kpiElement.querySelector('.kpi-value');
            const trendElement = kpiElement.querySelector('.kpi-trend');
            
            if (valueElement) {
                valueElement.textContent = data.current_value;
                valueElement.classList.add('kpi-updated');
                
                setTimeout(() => {
                    valueElement.classList.remove('kpi-updated');
                }, 2000);
            }
            
            if (trendElement && data.trend) {
                trendElement.className = `kpi-trend trend-${data.trend}`;
                trendElement.textContent = data.change_percentage ? 
                    `${data.change_percentage > 0 ? '+' : ''}${data.change_percentage.toFixed(1)}%` : '';
            }
            
            this.log('Updated KPI', { kpiType: data.kpi_type, value: data.current_value, trend: data.trend });
        }
    }
    
    /**
     * Update chart data
     */
    updateChart(data) {
        const chartElement = document.getElementById(data.chart_id);
        
        if (chartElement && window.Chart) {
            try {
                const chartInstance = Chart.getChart(chartElement);
                
                if (chartInstance) {
                    // Update chart data
                    if (data.labels) {
                        chartInstance.data.labels = data.labels;
                    }
                    
                    if (data.datasets) {
                        chartInstance.data.datasets = data.datasets;
                    } else if (data.data) {
                        chartInstance.data = { ...chartInstance.data, ...data.data };
                    }
                    
                    chartInstance.update('active');
                    
                    this.log('Updated chart', { chartId: data.chart_id, type: data.chart_type });
                }
            } catch (error) {
                this.error('Error updating chart', error);
            }
        }
    }
    
    /**
     * Update ETL progress
     */
    updateETLProgress(data) {
        const progressElement = document.querySelector(`[data-pipeline-id="${data.pipeline_id}"]`);
        
        if (progressElement) {
            const progressBar = progressElement.querySelector('.progress-bar');
            const progressText = progressElement.querySelector('.progress-text');
            const stageText = progressElement.querySelector('.stage-text');
            
            if (progressBar) {
                progressBar.style.width = `${data.progress_percentage}%`;
                progressBar.classList.add('progress-updated');
                
                setTimeout(() => {
                    progressBar.classList.remove('progress-updated');
                }, 1000);
            }
            
            if (progressText) {
                progressText.textContent = `${data.records_processed} / ${data.total_records} (${data.progress_percentage.toFixed(1)}%)`;
            }
            
            if (stageText) {
                stageText.textContent = `Stage ${data.current_stage}/${data.total_stages}: ${data.stage}`;
            }
            
            this.log('Updated ETL progress', { pipelineId: data.pipeline_id, progress: data.progress_percentage });
        }
    }
    
    /**
     * Show alert notification
     */
    showAlert(data) {
        const alertContainer = document.getElementById('alert-container');
        
        if (alertContainer) {
            const alertElement = document.createElement('div');
            alertElement.className = `alert alert-${data.severity}`;
            alertElement.innerHTML = `
                <div class="alert-header">
                    <strong>${data.title}</strong>
                    <button type="button" class="alert-close" onclick="this.parentElement.parentElement.remove()">×</button>
                </div>
                <div class="alert-body">${data.message}</div>
            `;
            
            alertContainer.appendChild(alertElement);
            
            // Auto-remove after delay
            setTimeout(() => {
                if (alertElement.parentElement) {
                    alertElement.remove();
                }
            }, data.severity === 'critical' ? 10000 : 5000);
            
            this.log('Showed alert', { severity: data.severity, title: data.title });
        }
    }
    
    /**
     * Update bulk operation progress
     */
    updateBulkProgress(data) {
        const progressModal = document.getElementById('bulk-progress-modal');
        
        if (progressModal) {
            const progressBar = progressModal.querySelector('.progress-bar');
            const progressText = progressModal.querySelector('.progress-text');
            
            if (progressBar) {
                progressBar.style.width = `${data.progress_percentage}%`;
            }
            
            if (progressText) {
                progressText.textContent = `${data.processed_records} / ${data.total_records} processed`;
            }
        }
        
        this.log('Updated bulk progress', { operationId: data.operation_id, progress: data.progress_percentage });
    }
    
    /**
     * Show bulk operation completed
     */
    showBulkCompleted(data) {
        const progressModal = document.getElementById('bulk-progress-modal');
        
        if (progressModal) {
            const statusElement = progressModal.querySelector('.status-text');
            if (statusElement) {
                statusElement.textContent = `Completed: ${data.processed_records} processed, ${data.failed_records} failed`;
                statusElement.className = data.failed_records > 0 ? 'status-warning' : 'status-success';
            }
        }
        
        // Show notification
        this.showAlert({
            severity: data.failed_records > 0 ? 'warning' : 'info',
            title: 'Bulk Operation Completed',
            message: `${data.processed_records} records processed${data.failed_records > 0 ? `, ${data.failed_records} failed` : ''}`
        });
        
        this.log('Bulk operation completed', data);
    }
    
    /**
     * Show score breakdown tooltip
     */
    showScoreBreakdown(element, breakdown) {
        // Remove existing tooltip
        const existingTooltip = document.querySelector('.score-tooltip');
        if (existingTooltip) {
            existingTooltip.remove();
        }
        
        const tooltip = document.createElement('div');
        tooltip.className = 'score-tooltip';
        tooltip.innerHTML = Object.entries(breakdown)
            .map(([key, value]) => `<div>${key}: ${value}</div>`)
            .join('');
        
        document.body.appendChild(tooltip);
        
        // Position tooltip
        const rect = element.getBoundingClientRect();
        tooltip.style.left = `${rect.left}px`;
        tooltip.style.top = `${rect.bottom + 5}px`;
        
        // Auto-remove after delay
        setTimeout(() => {
            if (tooltip.parentElement) {
                tooltip.remove();
            }
        }, 3000);
    }
    
    /**
     * Update connection status in UI
     */
    updateConnectionStatus(status, delay = null) {
        const statusElement = document.getElementById('sse-status');
        
        if (statusElement) {
            statusElement.className = `sse-status status-${status}`;
            
            let statusText = status;
            if (status === 'reconnecting' && delay) {
                statusText = `reconnecting (${Math.ceil(delay / 1000)}s)`;
            }
            
            statusElement.textContent = statusText;
        }
        
        // Update favicon based on status
        this.updateFavicon(status);
    }
    
    /**
     * Update favicon to reflect connection status
     */
    updateFavicon(status) {
        const favicon = document.querySelector('link[rel="icon"]');
        if (favicon) {
            const color = status === 'connected' ? 'green' : status === 'reconnecting' ? 'yellow' : 'red';
            // This would require pre-generated favicon variants
            // favicon.href = `/static/icons/favicon-${color}.ico`;
        }
    }
    
    // Utility Methods
    
    /**
     * Log debug messages
     */
    log(message, data = null) {
        if (this.debugMode) {
            console.log(`[SSE Client] ${message}`, data || '');
        }
    }
    
    /**
     * Log error messages
     */
    error(message, error = null) {
        console.error(`[SSE Client] ${message}`, error || '');
    }
}

// Export for module usage
if (typeof module !== 'undefined' && module.exports) {
    module.exports = SSEClient;
}

// Global instance for direct usage
window.SSEClient = SSEClient;

// Auto-initialize if configuration is found
document.addEventListener('DOMContentLoaded', () => {
    const config = window.sseConfig || {};
    
    if (config.autoConnect !== false) {
        window.sseClient = new SSEClient(config);
        window.sseClient.connect();
    }
});