"""Unit tests for the plugin entry point (``__init__.register``)."""

import importlib.util
import os
import sys

from tests.conftest import FakeConfig

_PKG_NAME = "cloud_relay_plugin"
_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_plugin():
    """Load the repo root as a real package so ``register``'s relative
    ``from .adapter import ...`` resolves (the plugin dir is the package)."""
    if _PKG_NAME in sys.modules:
        return sys.modules[_PKG_NAME]
    spec = importlib.util.spec_from_file_location(
        _PKG_NAME,
        os.path.join(_ROOT, "__init__.py"),
        submodule_search_locations=[_ROOT],
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules[_PKG_NAME] = module
    spec.loader.exec_module(module)
    return module


class RecordingCtx:
    def __init__(self):
        self.registered = None

    def register_platform(self, **kwargs):
        self.registered = kwargs


def test_register_registers_cloud_relay_platform():
    plugin = _load_plugin()
    ctx = RecordingCtx()
    plugin.register(ctx)

    reg = ctx.registered
    assert reg is not None
    assert reg["name"] == "cloud-relay"
    assert reg["label"] == "Cloud Relay"
    assert reg["required_env"] == ["CLOUD_RELAY_URL", "CLOUD_RELAY_TOKEN"]
    assert callable(reg["check_fn"])
    assert callable(reg["validate_config"])
    assert callable(reg["is_connected"])


def test_adapter_factory_builds_configured_adapter():
    plugin = _load_plugin()
    ctx = RecordingCtx()
    plugin.register(ctx)

    factory = ctx.registered["adapter_factory"]
    cfg = FakeConfig(extra={"relay_url": "https://r.example.com/", "token": "tok"})
    adapter = factory(cfg)
    assert adapter.relay_url == "https://r.example.com"
    assert adapter.token == "tok"


def test_registered_callbacks_reflect_config():
    plugin = _load_plugin()
    ctx = RecordingCtx()
    plugin.register(ctx)

    good = FakeConfig(extra={"relay_url": "https://r", "token": "t"})
    bad = FakeConfig()
    assert ctx.registered["validate_config"](good) is True
    assert ctx.registered["is_connected"](bad) is False
    assert ctx.registered["check_fn"]() is True
