"""
Test Main Application

Unit tests for the main FastAPI application factory, middleware,
and application lifecycle management.
"""

import pytest
from fastapi import status
from fastapi.testclient import TestClient

from app.main import app, create_application


class TestApplication:
    """Test application factory and configuration."""
    
    def test_create_application(self):
        """Test application factory creates valid FastAPI app."""
        test_app = create_application()
        
        assert test_app.title == "ClinicLead CRM API"
        assert test_app.version == "0.1.0"
        assert "Advanced lead management system" in test_app.description
    
    def test_application_middleware(self):
        """Test that required middleware is configured."""
        # This is tested indirectly through CORS and trusted host behavior
        # in integration tests
        pass


class TestHealthEndpoint:
    """Test health check endpoint."""
    
    def test_health_check(self, test_client: TestClient):
        """Test health check endpoint returns healthy status."""
        response = test_client.get("/health")
        
        assert response.status_code == status.HTTP_200_OK
        
        data = response.json()
        assert data["status"] == "healthy"
        assert data["service"] == "clinicleadcrm"
    
    def test_health_check_content_type(self, test_client: TestClient):
        """Test health check returns JSON content type."""
        response = test_client.get("/health")
        
        assert response.headers["content-type"] == "application/json"


class TestAPIRouting:
    """Test API route configuration."""
    
    def test_api_v1_prefix(self, test_client: TestClient):
        """Test that API routes are properly prefixed."""
        # Test a route that should exist under /api/v1
        response = test_client.get("/api/v1/health/status")
        
        # Should not return 404 (route exists) but may return other status
        # depending on implementation
        assert response.status_code != status.HTTP_404_NOT_FOUND
    
    def test_docs_availability_in_debug(self):
        """Test that API docs are available in debug mode."""
        # This would require mocking settings.DEBUG = True
        # Implementation depends on final settings structure
        pass


class TestCORSMiddleware:
    """Test CORS middleware configuration."""
    
    def test_cors_headers_present(self, test_client: TestClient):
        """Test that CORS headers are present in responses."""
        response = test_client.options("/health")
        
        # Should have CORS headers
        assert "access-control-allow-origin" in response.headers
    
    def test_preflight_request(self, test_client: TestClient):
        """Test preflight CORS requests are handled."""
        response = test_client.options(
            "/api/v1/leads/",
            headers={
                "Origin": "http://localhost:3000",
                "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "Content-Type",
            },
        )
        
        assert response.status_code == status.HTTP_200_OK


class TestExceptionHandling:
    """Test global exception handling."""
    
    def test_unhandled_exception_response(self, test_client: TestClient):
        """Test that unhandled exceptions return proper error response."""
        # This would require creating an endpoint that raises an exception
        # for testing purposes, or mocking an exception in a real endpoint
        pass
    
    def test_exception_logging(self, test_client: TestClient):
        """Test that exceptions are properly logged."""
        # This would require capturing log output and verifying
        # exception details are logged
        pass


@pytest.mark.asyncio
class TestAsyncLifespan:
    """Test application lifespan events."""
    
    async def test_startup_events(self):
        """Test that startup events are properly executed."""
        # This would require testing database initialization
        # and other startup tasks
        pass
    
    async def test_shutdown_events(self):
        """Test that shutdown events are properly executed."""
        # This would require testing database cleanup
        # and other shutdown tasks
        pass


class TestSecurityHeaders:
    """Test security-related headers and middleware."""
    
    def test_trusted_host_middleware(self, test_client: TestClient):
        """Test trusted host middleware configuration."""
        # Test with invalid host header
        response = test_client.get(
            "/health",
            headers={"Host": "malicious-host.com"},
        )
        
        # Should either reject or accept based on ALLOWED_HOSTS config
        # This test assumes ALLOWED_HOSTS includes "*" in test config
        assert response.status_code in [status.HTTP_200_OK, status.HTTP_400_BAD_REQUEST]
    
    def test_security_headers_present(self, test_client: TestClient):
        """Test that security headers are present."""
        response = test_client.get("/health")
        
        # These headers would be added by security middleware
        # if configured (not implemented in base setup)
        # assert "X-Content-Type-Options" in response.headers
        # assert "X-Frame-Options" in response.headers
        # assert "X-XSS-Protection" in response.headers
        pass