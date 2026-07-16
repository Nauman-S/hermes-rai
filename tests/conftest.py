"""Shared pytest fixtures and gateway-stub bootstrap.

The stub is installed at import time (before any test module — and therefore
``adapter`` — is imported) so that ``adapter``'s module-level
``from gateway... import ...`` statements resolve against the stub.
"""

import os
import sys

import pytest

# Make the plugin package importable (repo root is the package dir).
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from tests import _gateway_stub  # noqa: E402

_gateway_stub.install()


@pytest.fixture(autouse=True)
def _clean_relay_env(monkeypatch):
    """Ensure relay env vars never leak between tests."""
    monkeypatch.delenv("CLOUD_RELAY_URL", raising=False)
    monkeypatch.delenv("CLOUD_RELAY_TOKEN", raising=False)
    yield


class FakeConfig:
    """Mimics ``gateway.config.Platform`` config objects (has ``.extra``)."""

    def __init__(self, extra=None):
        self.extra = extra or {}


@pytest.fixture
def make_config():
    return FakeConfig
