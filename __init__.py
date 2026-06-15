"""Cloud Relay — Hermes platform plugin entry point.

Discovered by hermes_cli.plugins.discover_plugins(): a directory under
~/.hermes/plugins/ containing plugin.yaml + this __init__.py with register(ctx).
"""


def register(ctx):
    """Called by the Hermes plugin system at startup."""
    from .adapter import (
        CloudRelayAdapter,
        check_requirements,
        validate_config,
        is_connected,
    )

    ctx.register_platform(
        name="cloud-relay",
        label="Cloud Relay",
        adapter_factory=lambda cfg: CloudRelayAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["CLOUD_RELAY_URL", "CLOUD_RELAY_TOKEN"],
        install_hint="pip install aiohttp  (bundled with Hermes messaging extra)",
        emoji="🛰️",
        platform_hint=(
            "You are reached via the Cloud Relay browser UI. Replies are "
            "rendered as markdown chat bubbles and may be spoken aloud via TTS."
        ),
    )
