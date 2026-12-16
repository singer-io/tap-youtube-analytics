import unittest
from unittest.mock import patch, MagicMock
from datetime import datetime, timedelta, timezone
from tap_youtube_analytics.client import Client, raise_for_error
from tap_youtube_analytics.exceptions import YoutubeAnalyticsError, YoutubeAnalyticsForbiddenError, YoutubeAnalyticsRateLimitError, YoutubeAnalyticsBackoffError
import requests


class TestForbiddenResponses(unittest.TestCase):
    def test_classifies_google_403_reasons(self):
        cases = [
            ("forbidden", YoutubeAnalyticsForbiddenError),
            ("insufficientPermissions", YoutubeAnalyticsForbiddenError),
            ("rateLimitExceeded", YoutubeAnalyticsRateLimitError),
            ("userRateLimitExceeded", YoutubeAnalyticsRateLimitError),
            ("quotaExceeded", YoutubeAnalyticsError),
            ("dailyLimitExceeded", YoutubeAnalyticsError),
            ("accessNotConfigured", YoutubeAnalyticsError),
            (None, YoutubeAnalyticsError),
        ]
        for reason, expected in cases:
            with self.subTest(reason=reason):
                response = MagicMock(status_code=403)
                response.json.return_value = {
                    "error": {"message": "Google API error", "errors": [{"reason": reason}]}
                }
                with self.assertRaises(expected) as raised:
                    raise_for_error(response)
                self.assertIs(type(raised.exception), expected)
                self.assertIs(raised.exception.response, response)
                self.assertIn("Google API error", str(raised.exception))

    def test_mixed_reasons_do_not_look_like_permission_denial(self):
        response = MagicMock(status_code=403)
        response.json.return_value = {"error": {"errors": [
            {"reason": "forbidden"}, {"reason": "quotaExceeded"}
        ]}}
        with self.assertRaises(YoutubeAnalyticsError) as raised:
            raise_for_error(response)
        self.assertIs(type(raised.exception), YoutubeAnalyticsError)

    def test_unstructured_403_is_not_a_permission_denial(self):
        for payload in (None, [], {"error": "Forbidden"}, {"error": {"errors": [None]}}):
            with self.subTest(payload=payload):
                response = MagicMock(status_code=403)
                response.json.return_value = payload
                with self.assertRaises(YoutubeAnalyticsError) as raised:
                    raise_for_error(response)
                self.assertIs(type(raised.exception), YoutubeAnalyticsError)

class TestClient(unittest.TestCase):
    def setUp(self):
        self.config = {
            "client_id": "test_client_id",
            "client_secret": "test_client_secret",
            "refresh_token": "test_refresh_token",
            "user_agent": "test_user_agent",
            "request_timeout": 300
        }
        # Initialize client with mocked authentication to avoid real API calls
        with patch.object(Client, 'check_api_credentials'):
            self.client = Client(self.config)

    @patch("requests.Session.post")
    def test_check_api_credentials_success(self, mock_post):
        """Test successful API credential check"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "access_token": "test_access_token",
            "expires_in": 3600
        }
        mock_post.return_value = mock_response

        self.client.check_api_credentials()
        self.assertEqual(self.client._Client__access_token, "test_access_token")
        # Use timezone-aware datetime consistently
        current_time = datetime.now(timezone.utc)
        self.assertTrue(self.client._Client__expires > current_time)

    @patch("requests.Session.post")
    def test_check_api_credentials_failure(self, mock_post):
        """Test API credential check failure"""
        mock_response = MagicMock()
        mock_response.status_code = 401
        mock_response.json.return_value = {"error": "invalid_grant"}
        mock_post.return_value = mock_response

        with self.assertRaises(YoutubeAnalyticsError):
            self.client.check_api_credentials()

    @patch("requests.Session.request")
    def test_make_request_success(self, mock_request):
        """Test successful HTTP request"""
        # More consistent approach: don't patch check_api_credentials 
        # and just set up the necessary state directly
        self.client._Client__access_token = "valid_token"
        self.client._Client__expires = datetime.now(timezone.utc) + timedelta(hours=1)
        
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"data": "test_data"}
        mock_request.return_value = mock_response

        result = self.client.get(path="test_path")
        self.assertEqual(result, {"data": "test_data"})

    @patch("requests.Session.request")
    def test_make_request_rate_limit_error(self, mock_request):
        """Test rate limit error handling"""
        # Set up valid token to avoid authentication calls
        self.client._Client__access_token = "valid_token"
        self.client._Client__expires = datetime.now(timezone.utc) + timedelta(hours=1)
        
        mock_response = MagicMock()
        mock_response.status_code = 429
        mock_response.json.return_value = {"error": "Rate limit exceeded"}
        mock_request.return_value = mock_response

        with self.assertRaises(YoutubeAnalyticsRateLimitError):
            self.client._Client__make_request.__wrapped__(self.client, "GET", path="test_path")

    @patch("time.sleep")
    @patch("requests.Session.request")
    def test_google_rate_limit_is_retried(self, mock_request, _mock_sleep):
        self.client._Client__access_token = "valid_token"
        self.client._Client__expires = datetime.now(timezone.utc) + timedelta(hours=1)
        limited = MagicMock(status_code=403)
        limited.json.return_value = {"error": {"errors": [{"reason": "rateLimitExceeded"}]}}
        success = MagicMock(status_code=200)
        success.json.return_value = {"data": "test_data"}
        mock_request.side_effect = [limited, success]

        self.assertEqual(self.client.get(path="test_path"), {"data": "test_data"})
        self.assertEqual(mock_request.call_count, 2)

    @patch("requests.Session.request")
    def test_google_quota_exceeded_is_not_retried(self, mock_request):
        self.client._Client__access_token = "valid_token"
        self.client._Client__expires = datetime.now(timezone.utc) + timedelta(hours=1)
        response = MagicMock(status_code=403)
        response.json.return_value = {"error": {"errors": [{"reason": "quotaExceeded"}]}}
        mock_request.return_value = response

        with self.assertRaises(YoutubeAnalyticsError) as raised:
            self.client.get(path="test_path")
        self.assertIs(type(raised.exception), YoutubeAnalyticsError)
        self.assertIs(raised.exception.response, response)
        mock_request.assert_called_once()

    @patch("requests.Session.request")
    def test_make_request_server_error(self, mock_request):
        """Test server error handling"""
        # Set up valid token to avoid authentication calls
        self.client._Client__access_token = "valid_token"
        self.client._Client__expires = datetime.now(timezone.utc) + timedelta(hours=1)
        
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.json.return_value = {"error": "Internal server error"}
        mock_request.return_value = mock_response

        with self.assertRaises(YoutubeAnalyticsBackoffError):
            self.client._Client__make_request.__wrapped__(self.client, "GET", path="test_path")
