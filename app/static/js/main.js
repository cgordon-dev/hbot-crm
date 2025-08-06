/**
 * ClinicLead CRM - Main JavaScript Application
 * 
 * Provides core functionality for HTMX integration, theme management,
 * toast notifications, and interactive components.
 */

'use strict';

// Global application namespace
window.ClinicLead = window.ClinicLead || {};

/**
 * Application Configuration
 */
ClinicLead.config = {
    toastDuration: 5000,
    debounceDelay: 300,
    theme: localStorage.getItem('theme') || 'light',
    apiBaseUrl: '/api/v1',
    csrfToken: null
};

/**
 * Utility Functions
 */
ClinicLead.utils = {
    /**
     * Debounce function calls
     */
    debounce: function(func, wait, immediate = false) {
        let timeout;
        return function executedFunction(...args) {
            const later = () => {
                timeout = null;
                if (!immediate) func(...args);
            };
            const callNow = immediate && !timeout;
            clearTimeout(timeout);
            timeout = setTimeout(later, wait);
            if (callNow) func(...args);
        };
    },

    /**
     * Throttle function calls
     */
    throttle: function(func, limit) {
        let inThrottle;
        return function() {
            const args = arguments;
            const context = this;
            if (!inThrottle) {
                func.apply(context, args);
                inThrottle = true;
                setTimeout(() => inThrottle = false, limit);
            }
        };
    },

    /**
     * Format numbers with locale support
     */
    formatNumber: function(number, options = {}) {
        return new Intl.NumberFormat('en-US', {
            minimumFractionDigits: 0,
            maximumFractionDigits: 2,
            ...options
        }).format(number);
    },

    /**
     * Format currency
     */
    formatCurrency: function(amount, currency = 'USD') {
        return new Intl.NumberFormat('en-US', {
            style: 'currency',
            currency: currency
        }).format(amount);
    },

    /**
     * Format dates
     */
    formatDate: function(date, options = {}) {
        return new Intl.DateTimeFormat('en-US', {
            year: 'numeric',
            month: 'short',
            day: 'numeric',
            ...options
        }).format(new Date(date));
    },

    /**
     * Format relative time
     */
    formatRelativeTime: function(date) {
        const rtf = new Intl.RelativeTimeFormat('en-US', { numeric: 'auto' });
        const now = new Date();
        const past = new Date(date);
        const diffInSeconds = Math.floor((past - now) / 1000);
        const diffInMinutes = Math.floor(diffInSeconds / 60);
        const diffInHours = Math.floor(diffInMinutes / 60);
        const diffInDays = Math.floor(diffInHours / 24);

        if (Math.abs(diffInDays) > 0) {
            return rtf.format(diffInDays, 'day');
        } else if (Math.abs(diffInHours) > 0) {
            return rtf.format(diffInHours, 'hour');
        } else if (Math.abs(diffInMinutes) > 0) {
            return rtf.format(diffInMinutes, 'minute');
        } else {
            return rtf.format(diffInSeconds, 'second');
        }
    },

    /**
     * Generate unique ID
     */
    generateId: function(prefix = 'id') {
        return prefix + '_' + Math.random().toString(36).substr(2, 9);
    },

    /**
     * Copy text to clipboard
     */
    copyToClipboard: async function(text) {
        try {
            await navigator.clipboard.writeText(text);
            ClinicLead.toast.show('Copied to clipboard', 'success');
        } catch (err) {
            console.error('Failed to copy text: ', err);
            ClinicLead.toast.show('Failed to copy text', 'error');
        }
    },

    /**
     * Validate email format
     */
    isValidEmail: function(email) {
        const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
        return emailRegex.test(email);
    },

    /**
     * Validate phone number format
     */
    isValidPhone: function(phone) {
        const phoneRegex = /^\+?[\d\s\-\(\)\.]{10,}$/;
        return phoneRegex.test(phone);
    }
};

/**
 * Theme Management
 */
ClinicLead.theme = {
    init: function() {
        this.apply(ClinicLead.config.theme);
        this.setupToggle();
    },

    apply: function(theme) {
        document.documentElement.setAttribute('data-theme', theme);
        localStorage.setItem('theme', theme);
        ClinicLead.config.theme = theme;
        
        // Update theme toggle icons
        const sunIcon = document.querySelector('.sun-icon');
        const moonIcon = document.querySelector('.moon-icon');
        
        if (sunIcon && moonIcon) {
            if (theme === 'dark') {
                sunIcon.classList.add('hidden');
                moonIcon.classList.remove('hidden');
            } else {
                sunIcon.classList.remove('hidden');
                moonIcon.classList.add('hidden');
            }
        }
    },

    toggle: function() {
        const newTheme = ClinicLead.config.theme === 'light' ? 'dark' : 'light';
        this.apply(newTheme);
    },

    setupToggle: function() {
        const themeToggle = document.getElementById('theme-toggle');
        if (themeToggle) {
            themeToggle.addEventListener('click', () => this.toggle());
        }
    }
};

/**
 * Toast Notification System
 */
ClinicLead.toast = {
    container: null,

    init: function() {
        this.container = document.getElementById('toast-container');
        if (!this.container) {
            this.container = document.createElement('div');
            this.container.id = 'toast-container';
            this.container.className = 'toast-container';
            this.container.setAttribute('aria-live', 'polite');
            this.container.setAttribute('aria-atomic', 'true');
            document.body.appendChild(this.container);
        }
    },

    show: function(message, type = 'info', duration = null) {
        if (!this.container) this.init();

        const toast = document.createElement('div');
        const toastId = ClinicLead.utils.generateId('toast');
        toast.id = toastId;
        toast.className = `toast toast-${type}`;
        toast.setAttribute('role', 'alert');
        toast.setAttribute('aria-live', 'assertive');
        
        const iconMap = {
            success: `<svg class="h-5 w-5 text-green-500" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                        <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 12l2 2 4-4m6 2a9 9 0 11-18 0 9 9 0 0118 0z" />
                      </svg>`,
            error: `<svg class="h-5 w-5 text-red-500" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                     <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M10 14l2-2m0 0l2-2m-2 2l-2-2m2 2l2 2m7-2a9 9 0 11-18 0 9 9 0 0118 0z" />
                   </svg>`,
            warning: `<svg class="h-5 w-5 text-yellow-500" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                       <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M12 9v2m0 4h.01m-6.938 4h13.856c1.54 0 2.502-1.667 1.732-2.5L13.732 4c-.77-.833-1.964-.833-2.732 0L3.34 16.5c-.77.833.192 2.5 1.732 2.5z" />
                     </svg>`,
            info: `<svg class="h-5 w-5 text-blue-500" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                    <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M13 16h-1v-4h-1m1-4h.01M21 12a9 9 0 11-18 0 9 9 0 0118 0z" />
                  </svg>`
        };

        toast.innerHTML = `
            <div class="flex items-center gap-3">
                ${iconMap[type] || iconMap.info}
                <div class="flex-1">
                    <p class="text-sm font-medium text-gray-900">${message}</p>
                </div>
                <button type="button" 
                        class="text-gray-400 hover:text-gray-600 focus:outline-none focus:ring-2 focus:ring-blue-500 rounded-lg p-1"
                        onclick="ClinicLead.toast.remove('${toastId}')"
                        aria-label="Close notification">
                    <svg class="h-4 w-4" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                        <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M6 18L18 6M6 6l12 12" />
                    </svg>
                </button>
            </div>
        `;

        this.container.appendChild(toast);

        // Auto remove after duration
        const timeout = duration || ClinicLead.config.toastDuration;
        setTimeout(() => this.remove(toastId), timeout);

        return toastId;
    },

    remove: function(toastId) {
        const toast = document.getElementById(toastId);
        if (toast) {
            toast.style.transform = 'translateX(100%)';
            toast.style.opacity = '0';
            setTimeout(() => {
                if (toast.parentNode) {
                    toast.parentNode.removeChild(toast);
                }
            }, 200);
        }
    },

    clear: function() {
        if (this.container) {
            this.container.innerHTML = '';
        }
    }
};

/**
 * Form Validation and Enhancement
 */
ClinicLead.forms = {
    init: function() {
        this.setupValidation();
        this.setupEnhancements();
    },

    setupValidation: function() {
        // Real-time validation for email fields
        document.addEventListener('input', function(e) {
            if (e.target.type === 'email') {
                const isValid = ClinicLead.utils.isValidEmail(e.target.value);
                e.target.setCustomValidity(isValid ? '' : 'Please enter a valid email address');
            }
            
            if (e.target.type === 'tel') {
                const isValid = ClinicLead.utils.isValidPhone(e.target.value);
                e.target.setCustomValidity(isValid ? '' : 'Please enter a valid phone number');
            }
        });

        // Form submission handling
        document.addEventListener('submit', function(e) {
            if (e.target.hasAttribute('data-validate')) {
                if (!ClinicLead.forms.validateForm(e.target)) {
                    e.preventDefault();
                    ClinicLead.toast.show('Please correct the errors in the form', 'error');
                }
            }
        });
    },

    setupEnhancements: function() {
        // Auto-resize textareas
        document.addEventListener('input', function(e) {
            if (e.target.tagName === 'TEXTAREA' && e.target.hasAttribute('data-auto-resize')) {
                e.target.style.height = 'auto';
                e.target.style.height = e.target.scrollHeight + 'px';
            }
        });

        // File input enhancements
        document.addEventListener('change', function(e) {
            if (e.target.type === 'file') {
                ClinicLead.forms.handleFileInput(e.target);
            }
        });
    },

    validateForm: function(form) {
        let isValid = true;
        const inputs = form.querySelectorAll('input, select, textarea');
        
        inputs.forEach(input => {
            if (!input.checkValidity()) {
                isValid = false;
                ClinicLead.forms.showFieldError(input, input.validationMessage);
            } else {
                ClinicLead.forms.clearFieldError(input);
            }
        });
        
        return isValid;
    },

    showFieldError: function(field, message) {
        this.clearFieldError(field);
        
        field.classList.add('border-red-500', 'focus:border-red-500', 'focus:ring-red-500');
        
        const errorElement = document.createElement('div');
        errorElement.className = 'form-error text-red-600 text-xs mt-1';
        errorElement.textContent = message;
        errorElement.id = field.id + '_error';
        
        field.parentNode.appendChild(errorElement);
        field.setAttribute('aria-describedby', errorElement.id);
    },

    clearFieldError: function(field) {
        field.classList.remove('border-red-500', 'focus:border-red-500', 'focus:ring-red-500');
        
        const existingError = document.getElementById(field.id + '_error');
        if (existingError) {
            existingError.remove();
        }
        
        field.removeAttribute('aria-describedby');
    },

    handleFileInput: function(input) {
        const files = Array.from(input.files);
        const fileList = input.parentNode.querySelector('.file-list');
        
        if (fileList && files.length > 0) {
            fileList.innerHTML = '';
            files.forEach(file => {
                const fileItem = document.createElement('div');
                fileItem.className = 'flex items-center justify-between p-2 bg-gray-50 rounded border text-sm';
                fileItem.innerHTML = `
                    <span>${file.name}</span>
                    <span class="text-gray-500">${ClinicLead.utils.formatNumber(file.size / 1024, {maximumFractionDigits: 1})} KB</span>
                `;
                fileList.appendChild(fileItem);
            });
        }
    }
};

/**
 * Mobile Menu Management
 */
ClinicLead.mobile = {
    init: function() {
        const menuButton = document.getElementById('mobile-menu-button');
        const mobileMenu = document.getElementById('mobile-menu');
        
        if (menuButton && mobileMenu) {
            menuButton.addEventListener('click', () => {
                mobileMenu.classList.toggle('hidden');
                
                // Update aria-expanded
                const isExpanded = !mobileMenu.classList.contains('hidden');
                menuButton.setAttribute('aria-expanded', isExpanded.toString());
            });
            
            // Close menu when clicking outside
            document.addEventListener('click', (e) => {
                if (!menuButton.contains(e.target) && !mobileMenu.contains(e.target)) {
                    mobileMenu.classList.add('hidden');
                    menuButton.setAttribute('aria-expanded', 'false');
                }
            });
        }
    }
};

/**
 * HTMX Event Handlers and Extensions
 */
ClinicLead.htmx = {
    init: function() {
        this.setupEventHandlers();
        this.setupIndicators();
        this.setupErrorHandling();
    },

    setupEventHandlers: function() {
        // Show toast messages from server responses
        document.body.addEventListener('htmx:afterRequest', function(evt) {
            const response = evt.detail.xhr.responseText;
            try {
                const data = JSON.parse(response);
                if (data.message) {
                    ClinicLead.toast.show(data.message, data.type || 'info');
                }
            } catch (e) {
                // Response is not JSON, ignore
            }
        });

        // Handle confirmation dialogs
        document.body.addEventListener('htmx:confirm', function(evt) {
            evt.preventDefault();
            
            const message = evt.detail.elt.getAttribute('data-confirm') || 'Are you sure?';
            if (confirm(message)) {
                evt.detail.issueRequest();
            }
        });

        // Update URL on successful pushes
        document.body.addEventListener('htmx:pushedIntoHistory', function(evt) {
            console.log('URL updated:', evt.detail.path);
        });
    },

    setupIndicators: function() {
        // Custom loading states
        document.body.addEventListener('htmx:beforeRequest', function(evt) {
            const element = evt.detail.elt;
            const indicator = element.querySelector('.htmx-indicator');
            
            if (indicator) {
                indicator.style.opacity = '1';
            }
            
            // Disable submit buttons
            if (element.tagName === 'BUTTON' || element.type === 'submit') {
                element.disabled = true;
                element.dataset.originalText = element.textContent;
                element.innerHTML = '<div class="loading mr-2"></div>Loading...';
            }
        });

        document.body.addEventListener('htmx:afterRequest', function(evt) {
            const element = evt.detail.elt;
            const indicator = element.querySelector('.htmx-indicator');
            
            if (indicator) {
                indicator.style.opacity = '0';
            }
            
            // Re-enable submit buttons
            if (element.tagName === 'BUTTON' || element.type === 'submit') {
                element.disabled = false;
                if (element.dataset.originalText) {
                    element.textContent = element.dataset.originalText;
                    delete element.dataset.originalText;
                }
            }
        });
    },

    setupErrorHandling: function() {
        document.body.addEventListener('htmx:responseError', function(evt) {
            const status = evt.detail.xhr.status;
            let message = 'An error occurred. Please try again.';
            
            switch (status) {
                case 400:
                    message = 'Invalid request. Please check your input.';
                    break;
                case 401:
                    message = 'Please log in to continue.';
                    window.location.href = '/login';
                    return;
                case 403:
                    message = 'You don\'t have permission to perform this action.';
                    break;
                case 404:
                    message = 'The requested resource was not found.';
                    break;
                case 422:
                    message = 'Validation failed. Please check your input.';
                    break;
                case 500:
                    message = 'Server error. Please try again later.';
                    break;
            }
            
            ClinicLead.toast.show(message, 'error');
        });

        document.body.addEventListener('htmx:timeout', function(evt) {
            ClinicLead.toast.show('Request timed out. Please try again.', 'warning');
        });
    }
};

/**
 * Performance Monitoring
 */
ClinicLead.performance = {
    init: function() {
        this.monitorPageLoad();
        this.monitorUserInteractions();
    },

    monitorPageLoad: function() {
        window.addEventListener('load', function() {
            setTimeout(() => {
                const navigation = performance.getEntriesByType('navigation')[0];
                if (navigation) {
                    console.log('Page load performance:', {
                        domContentLoaded: navigation.domContentLoadedEventEnd - navigation.domContentLoadedEventStart,
                        loadComplete: navigation.loadEventEnd - navigation.loadEventStart,
                        totalTime: navigation.loadEventEnd - navigation.fetchStart
                    });
                }
            }, 0);
        });
    },

    monitorUserInteractions: function() {
        // Track long tasks
        if ('PerformanceObserver' in window) {
            const observer = new PerformanceObserver((list) => {
                for (const entry of list.getEntries()) {
                    if (entry.duration > 50) {
                        console.warn('Long task detected:', entry.duration + 'ms');
                    }
                }
            });
            observer.observe({ entryTypes: ['longtask'] });
        }
    }
};

/**
 * Application Initialization
 */
ClinicLead.init = function() {
    // Wait for DOM to be ready
    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', () => this.initModules());
    } else {
        this.initModules();
    }
};

ClinicLead.initModules = function() {
    try {
        // Initialize core modules
        this.theme.init();
        this.toast.init();
        this.forms.init();
        this.mobile.init();
        this.htmx.init();
        this.performance.init();

        // Set CSRF token if available
        const csrfMeta = document.querySelector('meta[name="csrf-token"]');
        if (csrfMeta) {
            this.config.csrfToken = csrfMeta.getAttribute('content');
        }

        console.log('ClinicLead CRM initialized successfully');
    } catch (error) {
        console.error('Error initializing ClinicLead CRM:', error);
    }
};

// Make toast function globally available for server responses
window.showToast = function(message, type) {
    ClinicLead.toast.show(message, type);
};

// Initialize the application
ClinicLead.init();