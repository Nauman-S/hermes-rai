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
import json
import logging
import os
from typing import Any, Dict, Optional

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


def _cfg(config) -> dict:
    return getattr(config, "extra", {}) or {}


def check_requirements() -> bool:
    """Verify dependencies are importable (called before instantiation)."""
    try:
        import aiohttp  # noqa: F401
        return True
    except ImportError:
        return False


def validate_config(config) -> bool:
    extra = _cfg(config)
    return bool(os.getenv("CLOUD_RELAY_URL") or extra.get("relay_url")) and bool(
        os.getenv("CLOUD_RELAY_TOKEN") or extra.get("token")
    )


def is_connected(config) -> bool:
    return validate_config(config)


class CloudRelayAdapter(BasePlatformAdapter):
    # Browser UI renders markdown.
    supports_code_blocks = True

    def __init__(self, config, platform: "Platform" = Platform.WEBHOOK):
        super().__init__(config, platform)
        extra = _cfg(config)
        self.relay_url = (
            os.getenv("CLOUD_RELAY_URL") or extra.get("relay_url", "")
        ).rstrip("/")
        self.token = os.getenv("CLOUD_RELAY_TOKEN") or extra.get("token", "")
        self.username: Optional[str] = None
        self._session = None
        self._poll_task: Optional[asyncio.Task] = None
        self._reconnect_attempt = 0

    # ── lifecycle ────────────────────────────────────────────────────────
    async def connect(self) -> bool:
        if not self.relay_url or not self.token:
            logger.error("[cloud-relay] missing relay_url/token")
            return False
        import aiohttp

        self._session = aiohttp.ClientSession()
        self._running = True
        self._poll_task = asyncio.create_task(self._poll_loop())
        self._poll_task.add_done_callback(self._on_poll_done)
        logger.info("[cloud-relay] connected, polling %s", self.relay_url)
        return True

    def _on_poll_done(self, task: "asyncio.Task") -> None:
        """Surface a crashed poll task instead of letting it die silently."""
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error(
                "[cloud-relay] poll loop terminated unexpectedly: %r", exc, exc_info=exc
            )

    async def disconnect(self) -> None:
        self._running = False
        if self._poll_task:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
        if self._session:
            await self._session.close()

    # ── inbound: outbound long-poll loop ─────────────────────────────────
    async def _poll_loop(self) -> None:
        import aiohttp

        while self._running:
            try:
                url = f"{self.relay_url}{POLL_PATH}"
                if self.username:
                    url += f"?username={self.username}"
                async with self._session.get(
                    url, headers={"Authorization": f"Bearer {self.token}"}
                ) as resp:
                    if resp.status == 204:  # long-poll timeout, re-poll
                        self._reconnect_attempt = 0
                        continue
                    if resp.status == 401:
                        logger.error("[cloud-relay] 401 — bad token, stopping")
                        self._running = False
                        return
                    if resp.status != 200:
                        # Any other status is unexpected; back off and retry
                        # rather than mis-parsing the body as a request frame.
                        detail = (await resp.text())[:200]
                        raise aiohttp.ClientResponseError(
                            resp.request_info,
                            resp.history,
                            status=resp.status,
                            message=detail,
                        )
                    if not self.username:
                        self.username = resp.headers.get("x-username")
                    msg = await resp.json()
                    self._reconnect_attempt = 0
            except asyncio.CancelledError:
                return
            except (aiohttp.ClientError, OSError) as err:
                delay = self._next_backoff()
                logger.warning("[cloud-relay] poll error: %s, retry in %ss", err, delay)
                await asyncio.sleep(delay)
                continue

            # Handle the frame outside the network try-block: a failure in the
            # agent handler must not trigger a reconnect or kill the loop.
            try:
                await self._dispatch(msg)
            except asyncio.CancelledError:
                return
            except Exception:  # noqa: BLE001
                logger.exception(
                    "[cloud-relay] failed to handle relay message; continuing"
                )

    def _next_backoff(self) -> int:
        delay = RECONNECT_DELAYS[
            min(self._reconnect_attempt, len(RECONNECT_DELAYS) - 1)
        ]
        self._reconnect_attempt += 1
        return delay

    async def _dispatch(self, msg: Dict[str, Any]) -> None:
        """Decode a relay frame and hand it to the Hermes agent."""
        try:
            payload = json.loads(base64.b64decode(msg["body"]).decode())
        except Exception as err:  # noqa: BLE001
            logger.warning("[cloud-relay] bad frame: %s", err)
            return

        messages = payload.get("messages", [])
        user_id = payload.get("user", "anon")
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
        self._active_request = {"runId": msg.get("runId", ""), "userId": user_id,
                                "sessionKey": msg.get("sessionKey", "")}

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
            logger.warning("[cloud-relay] send to %s failed: %s", chat_id, err)
            return SendResult(success=False, error=str(err), retryable=True)

    async def _post(self, path: str, body: dict) -> None:
        async with self._session.post(
            f"{self.relay_url}{path}",
            headers={"Authorization": f"Bearer {self.token}",
                     "Content-Type": "application/json"},
            json=body,
        ) as resp:
            if resp.status >= 400:
                raise RuntimeError(f"{path} -> {resp.status}")

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": chat_id, "type": "dm"}
