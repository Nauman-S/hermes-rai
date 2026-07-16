"""Minimal stand-in for the Hermes Agent ``gateway`` package.

The real ``gateway`` package ships with Hermes Agent and is not installed in
this plugin's test environment. ``adapter.py`` only needs a handful of symbols
from ``gateway.platforms.base`` and ``gateway.config``; this module recreates
just enough of them (with the same public shape) so the adapter can be
imported and unit-tested in isolation.

Call :func:`install` once before importing ``adapter`` to register the stub
modules in ``sys.modules``.
"""

import enum
import sys
import types
from dataclasses import dataclass, field
from typing import Any, Dict, Optional


class Platform(enum.Enum):
    WEBHOOK = "webhook"


class MessageType(enum.Enum):
    TEXT = "text"


@dataclass
class SendResult:
    success: bool
    message_id: Optional[str] = None
    error: Optional[str] = None
    retryable: bool = False


@dataclass
class MessageEvent:
    text: str
    message_type: "MessageType"
    source: Any
    raw_message: Any = None


class BasePlatformAdapter:
    """Records interactions so tests can assert on adapter behaviour."""

    supports_code_blocks = False

    def __init__(self, config, platform: "Platform" = Platform.WEBHOOK):
        self.config = config
        self.platform = platform
        self._running = False
        self.handled_events = []

    def build_source(self, **kwargs) -> Dict[str, Any]:
        return dict(kwargs)

    async def handle_message(self, event: "MessageEvent") -> None:
        self.handled_events.append(event)


def install() -> None:
    """Register the fake ``gateway`` modules in ``sys.modules`` (idempotent)."""
    if "gateway" in sys.modules and getattr(
        sys.modules["gateway"], "_hermes_rai_stub", False
    ):
        return

    gateway = types.ModuleType("gateway")
    gateway._hermes_rai_stub = True
    gateway.__path__ = []  # mark as a package

    platforms = types.ModuleType("gateway.platforms")
    platforms.__path__ = []

    base = types.ModuleType("gateway.platforms.base")
    base.BasePlatformAdapter = BasePlatformAdapter
    base.SendResult = SendResult
    base.MessageEvent = MessageEvent
    base.MessageType = MessageType

    config = types.ModuleType("gateway.config")
    config.Platform = Platform

    sys.modules["gateway"] = gateway
    sys.modules["gateway.platforms"] = platforms
    sys.modules["gateway.platforms.base"] = base
    sys.modules["gateway.config"] = config
