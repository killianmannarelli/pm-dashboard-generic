"""Vercel serverless entrypoint — wraps the Flask app as WSGI handler."""
import os, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app import app  # noqa: E402  exposed as the WSGI handler
