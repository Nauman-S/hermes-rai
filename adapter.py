"""Cloud Relay adapter for Hermes Agent.

Outbound HTTP long-poll bridge: dials out to a remote relay server, receives
browser chat requests, and streams the agent's replies back.

Config (config.yaml)::

    platforms:
      cloud-relay:
        enabled: true
        extra:
          relay_url: https://relay.example.com
          token: <token>

Or via env (overrides config.yaml): CLOUD_RELAY_URL, CLOUD_RELAY_TOKEN.
"""

import asyncio
import base64
import ipaddress
import json
import logging
import os
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

from gateway.platforms.base import (
    BasePlatformAdapter,
    SendResult,
    MessageEvent,
    MessageType,
)
from gateway.config import Platform

logger = logging.getLogger(__name__)

# Reconnect backoff schedule (seconds).
RECONNECT_DELAYS = [1, 2, 4, 8, 16, 30]
POLL_PATH = "/api/poll"
RESPOND_PATH = "/api/respond"
PUSH_PATH = "/api/push"
MAX_RELAY_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_FRAME_BYTES = 1024 * 1024
MAX_ENCODED_FRAME_CHARS = ((MAX_FRAME_BYTES + 2) // 3) * 4
MAX_MESSAGE_CHARS = 256 * 1024
MAX_MESSAGES = 1000
MAX_IDENTIFIER_CHARS = 1024


class RelayResponseError(Exception):
    pass


def _cfg(config) -> dict:
    return getattr(config, "extra", {}) or {}


def _is_secure_relay_url(value: Any) -> bool:
    if not isinstance(value, str) or not value or value != value.strip():
        return False
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        return False
    try:
        parsed = urlsplit(value)
        parsed.port
    except ValueError:
        return False
    if (
        not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        return False
    if parsed.scheme == "https":
        return True
    if parsed.scheme != "http":
        return False
    if parsed.hostname.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        return False


def _is_valid_token(value: Any) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 4096
        and not any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in value)
    )


def _is_valid_identifier(value: Any) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= MAX_IDENTIFIER_CHARS
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )


def check_requirements() -> bool:
    """Verify dependencies are importable (called before instantiation)."""
    try:
        import aiohttp  # noqa: F401
        return True
    except ImportError:
        return False


def validate_config(config) -> bool:
    extra = _cfg(config)
    relay_url = os.getenv("CLOUD_RELAY_URL") or extra.get("relay_url")
    token = os.getenv("CLOUD_RELAY_TOKEN") or extra.get("token")
    return _is_secure_relay_url(relay_url) and _is_valid_token(token)


async def _read_json_response(resp) -> Any:
    if (
        resp.content_length is not None
        and resp.content_length > MAX_RELAY_RESPONSE_BYTES
    ):
        raise RelayResponseError("relay response exceeds size limit")
    try:
        body = await resp.content.readexactly(MAX_RELAY_RESPONSE_BYTES + 1)
    except asyncio.IncompleteReadError as err:
        body = err.partial
    if len(body) > MAX_RELAY_RESPONSE_BYTES:
        raise RelayResponseError("relay response exceeds size limit")
    try:
        return json.loads(body)
    except (UnicodeError, ValueError) as err:
        raise RelayResponseError("relay returned invalid JSON") from err


def is_connected(config) -> bool:
    return validate_config(config)


class CloudRelayAdapter(BasePlatformAdapter):
    # Browser UI renders markdown.
    supports_code_blocks = True

    def __init__(self, config, platform: "Platform" = Platform.WEBHOOK):
        super().__init__(config, platform)
        extra = _cfg(config)
        relay_url = os.getenv("CLOUD_RELAY_URL") or extra.get("relay_url", "")
        token = os.getenv("CLOUD_RELAY_TOKEN") or extra.get("token", "")
        self.relay_url = relay_url.rstrip("/") if isinstance(relay_url, str) else ""
        self.token = token if isinstance(token, str) else ""
        self.username: Optional[str] = None
        self._session = None
        self._poll_task: Optional[asyncio.Task] = None
        self._reconnect_attempt = 0

    # ── lifecycle ────────────────────────────────────────────────────────
    async def connect(self) -> bool:
        if not _is_secure_relay_url(self.relay_url) or not _is_valid_token(self.token):
            logger.error("[cloud-relay] invalid relay_url/token")
            return False
        import aiohttp

        self._session = aiohttp.ClientSession()
        self._running = True
        self._poll_task = asyncio.create_task(self._poll_loop())
        logger.info("[cloud-relay] connected, polling %s", self.relay_url)
        return True

    async def disconnect(self) -> None:
        self._running = False
        if self._poll_task:
            self._poll_task.cancel()
        if self._session:
            await self._session.close()

    # ── inbound: outbound long-poll loop ─────────────────────────────────
    async def _poll_loop(self) -> None:
        import aiohttp

        while self._running:
            try:
                url = f"{self.relay_url}{POLL_PATH}"
                params = {"username": self.username} if self.username else None
                async with self._session.get(
                    url,
                    params=params,
                    headers={"Authorization": f"Bearer {self.token}"},
                    allow_redirects=False,
                ) as resp:
                    if resp.status == 204:  # long-poll timeout, re-poll
                        self._reconnect_attempt = 0
                        continue
                    if resp.status in (401, 403):
                        logger.error(
                            "[cloud-relay] %s — authentication rejected, stopping",
                            resp.status,
                        )
                        self._running = False
                        return
                    if resp.status != 200:
                        raise RelayResponseError(
                            f"unexpected poll status {resp.status}"
                        )
                    if not self.username:
                        username = resp.headers.get("x-username")
                        if username is not None and _is_valid_identifier(username):
                            self.username = username
                    msg = await _read_json_response(resp)
                    self._reconnect_attempt = 0
                    await self._dispatch(msg)
            except asyncio.CancelledError:
                return
            except (aiohttp.ClientError, OSError, RelayResponseError) as err:
                delay = RECONNECT_DELAYS[
                    min(self._reconnect_attempt, len(RECONNECT_DELAYS) - 1)
                ]
                self._reconnect_attempt += 1
                logger.warning("[cloud-relay] poll error: %s, retry in %ss", err, delay)
                await asyncio.sleep(delay)

    async def _dispatch(self, msg: Any) -> None:
        """Decode a relay frame and hand it to the Hermes agent."""
        if not isinstance(msg, dict):
            logger.warning("[cloud-relay] bad frame: expected an object")
            return
        encoded_body = msg.get("body")
        if (
            not isinstance(encoded_body, str)
            or len(encoded_body) > MAX_ENCODED_FRAME_CHARS
        ):
            logger.warning("[cloud-relay] bad frame: invalid body")
            return
        try:
            decoded_body = base64.b64decode(encoded_body, validate=True)
            if len(decoded_body) > MAX_FRAME_BYTES:
                raise ValueError("decoded body exceeds size limit")
            payload = json.loads(decoded_body)
        except (TypeError, ValueError) as err:
            logger.warning("[cloud-relay] bad frame: %s", err)
            return

        if not isinstance(payload, dict):
            logger.warning("[cloud-relay] bad frame: expected payload object")
            return
        messages = payload.get("messages", [])
        user_id = payload.get("user")
        run_id = msg.get("runId")
        session_key = msg.get("sessionKey")
        if (
            not isinstance(messages, list)
            or len(messages) > MAX_MESSAGES
            or not _is_valid_identifier(user_id)
            or not _is_valid_identifier(run_id)
            or not _is_valid_identifier(session_key)
        ):
            logger.warning("[cloud-relay] bad frame: invalid routing or messages")
            return
        if any(
            not isinstance(message, dict)
            or (
                message.get("role") in ("system", "user")
                and (
                    not isinstance(message.get("content"), str)
                    or len(message["content"]) > MAX_MESSAGE_CHARS
                )
            )
            for message in messages
        ):
            logger.warning("[cloud-relay] bad frame: invalid message")
            return
        text = next(
            (m.get("content", "") for m in reversed(messages) if m.get("role") == "user"),
            "",
        )
        # Voice/system context is prepended as [system]\n\n
        system = next((m.get("content") for m in messages if m.get("role") == "system"), None)
        if system:
            text = f"[{system}]\n\n{text}"
        if not text:
            return

        # Stash routing for send() to reply on the right request.
        self._active_request = {
            "runId": run_id,
            "userId": user_id,
            "sessionKey": session_key,
        }

        source = self.build_source(
            chat_id=user_id, chat_name=user_id, chat_type="dm",
            user_id=user_id, user_name=user_id,
        )
        event = MessageEvent(
            text=text, message_type=MessageType.TEXT, source=source, raw_message=msg,
        )
        await self.handle_message(event)

    # ── outbound ─────────────────────────────────────────────────────────
    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        ctx = getattr(self, "_active_request", None)
        try:
            if ctx and ctx.get("userId") == chat_id:
                body = {"type": "end", "text": content, "userId": chat_id,
                        "runId": ctx["runId"], "sessionKey": ctx["sessionKey"]}
                await self._post(RESPOND_PATH, body)
            else:  # out-of-band (e.g. cron) → async push
                await self._post(PUSH_PATH, {
                    "userId": chat_id, "event": "chat",
                    "payload": {"state": "final",
                                "message": {"role": "assistant", "content": content}},
                })
            return SendResult(success=True, message_id=f"relay-{chat_id}")
        except Exception as err:  # noqa: BLE001
            return SendResult(success=False, error=str(err), retryable=True)

    async def _post(self, path: str, body: dict) -> None:
        async with self._session.post(
            f"{self.relay_url}{path}",
            headers={"Authorization": f"Bearer {self.token}",
                     "Content-Type": "application/json"},
            json=body,
            allow_redirects=False,
        ) as resp:
            if not 200 <= resp.status < 300:
                raise RuntimeError(f"{path} -> {resp.status}")

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": chat_id, "type": "dm"}
