"""Regression coverage for HTTP failures observed during cluster rollouts."""
from email.message import Message
from io import BytesIO
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from demo_workflow import DemoError, request


class RequestTest(unittest.TestCase):
    def test_ingress_error_preserves_status_without_retrying_registration(self):
        headers = Message()
        headers["Content-Type"] = "text/plain; charset=utf-8"
        error = HTTPError("https://localhost/auth/register", 502, "Bad Gateway",
                          headers, BytesIO(b"private error details"))
        with patch("urllib.request.urlopen", side_effect=error) as send:
            with self.assertRaises(DemoError) as failure:
                request("https://localhost", "POST", "/auth/register", body={}, expected=(201,))
        self.assertIn("HTTP 502", str(failure.exception))
        self.assertIn("text/plain", str(failure.exception))
        self.assertNotIn("private error details", str(failure.exception))
        send.assert_called_once()
