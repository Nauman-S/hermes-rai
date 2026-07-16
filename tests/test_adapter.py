"""Unit tests for ``adapter.py`` (the CloudRelayAdapter long-poll bridge)."""

import asyncio
import base64
import builtins
import importlib
import json

import aiohttp
import pytest

import adapter as adapter_mod
from adapter import (
    CloudRelayAdapter,
    POLL_PATH,
    PUSH_PATH,
    RECONNECT_DELAYS,
    RESPOND_PATH,
    _cfg,
    check_requirements,
    is_connected,
    validate_config,
)
from tests.conftest import FakeConfig
from tests.fakes import FakeResponse, FakeSession


def _b64_frame(payload: dict) -> str:
    return base64.b64encode(json.dumps(payload).encode()).decode()


# ── module-level helpers ─────────────────────────────────────────────────
class TestCfg:
    def test_returns_extra_dict(self):
        assert _cfg(FakeConfig(extra={"a": 1})) == {"a": 1}

    def test_missing_extra_returns_empty(self):
        class NoExtra:
            pass

        assert _cfg(NoExtra()) == {}

    def test_none_extra_returns_empty(self):
        assert _cfg(FakeConfig(extra=None)) == {}


class TestCheckRequirements:
    def test_true_when_aiohttp_importable(self):
        assert check_requirements() is True

    def test_false_when_aiohttp_missing(self, monkeypatch):
        real_import = builtins.__import__

        def fake_import(name, *args, **kwargs):
            if name == "aiohttp":
                raise ImportError("no aiohttp")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", fake_import)
        assert check_requirements() is False


class TestValidateConfig:
    def test_true_from_extra(self):
        cfg = FakeConfig(extra={"relay_url": "https://r", "token": "t"})
        assert validate_config(cfg) is True

    def test_true_from_env(self, monkeypatch):
        monkeypatch.setenv("CLOUD_RELAY_URL", "https://r")
        monkeypatch.setenv("CLOUD_RELAY_TOKEN", "t")
        assert validate_config(FakeConfig()) is True

    def test_false_when_url_missing(self):
        assert validate_config(FakeConfig(extra={"token": "t"})) is False

    def test_false_when_token_missing(self):
        assert validate_config(FakeConfig(extra={"relay_url": "https://r"})) is False

    def test_env_supplies_missing_extra_value(self, monkeypatch):
        monkeypatch.setenv("CLOUD_RELAY_TOKEN", "t")
        cfg = FakeConfig(extra={"relay_url": "https://r"})
        assert validate_config(cfg) is True

    def test_is_connected_delegates_to_validate(self):
        cfg = FakeConfig(extra={"relay_url": "https://r", "token": "t"})
        assert is_connected(cfg) is True
        assert is_connected(FakeConfig()) is False


# ── construction ─────────────────────────────────────────────────────────
class TestInit:
    def test_reads_from_extra_and_strips_trailing_slash(self):
        cfg = FakeConfig(extra={"relay_url": "https://r.example.com/", "token": "tok"})
        a = CloudRelayAdapter(cfg)
        assert a.relay_url == "https://r.example.com"
        assert a.token == "tok"
        assert a.username is None
        assert a._session is None
        assert a._poll_task is None
        assert a._reconnect_attempt == 0

    def test_env_overrides_extra(self, monkeypatch):
        monkeypatch.setenv("CLOUD_RELAY_URL", "https://env.example.com")
        monkeypatch.setenv("CLOUD_RELAY_TOKEN", "envtok")
        cfg = FakeConfig(extra={"relay_url": "https://cfg", "token": "cfgtok"})
        a = CloudRelayAdapter(cfg)
        assert a.relay_url == "https://env.example.com"
        assert a.token == "envtok"

    def test_defaults_empty_when_unset(self):
        a = CloudRelayAdapter(FakeConfig())
        assert a.relay_url == ""
        assert a.token == ""

    def test_supports_code_blocks(self):
        assert CloudRelayAdapter.supports_code_blocks is True


# ── connect / disconnect ─────────────────────────────────────────────────
@pytest.mark.asyncio
class TestConnectDisconnect:
    async def test_connect_returns_false_without_credentials(self):
        a = CloudRelayAdapter(FakeConfig())
        assert await a.connect() is False

    async def test_connect_starts_session_and_poll_task(self, monkeypatch):
        # Keep the poll loop from doing real network I/O: make it a no-op.
        async def noop(self):
            return None

        monkeypatch.setattr(CloudRelayAdapter, "_poll_loop", noop)
        created = {}

        class DummySession:
            def __init__(self):
                created["made"] = True

            async def close(self):
                created["closed"] = True

        monkeypatch.setattr(aiohttp, "ClientSession", DummySession)

        cfg = FakeConfig(extra={"relay_url": "https://r", "token": "t"})
        a = CloudRelayAdapter(cfg)
        assert await a.connect() is True
        assert created.get("made") is True
        assert a._running is True
        assert a._poll_task is not None
        await a.disconnect()
        assert a._running is False
        assert created.get("closed") is True

    async def test_disconnect_is_safe_without_connect(self):
        a = CloudRelayAdapter(FakeConfig(extra={"relay_url": "https://r", "token": "t"}))
        await a.disconnect()  # no session/task; must not raise
        assert a._running is False


# ── _poll_loop ───────────────────────────────────────────────────────────
@pytest.mark.asyncio
class TestPollLoop:
    def _adapter(self):
        return CloudRelayAdapter(
            FakeConfig(extra={"relay_url": "https://r", "token": "t"})
        )

    async def test_204_resets_backoff_and_repolls(self):
        a = self._adapter()
        a._reconnect_attempt = 5
        a._running = True
        session = FakeSession(
            get_results=[FakeResponse(status=204), FakeResponse(status=204)],
            on_get_exhausted=lambda: setattr(a, "_running", False),
        )
        a._session = session
        await a._poll_loop()
        assert a._reconnect_attempt == 0
        assert len(session.get_calls) == 2

    async def test_401_stops_loop(self):
        a = self._adapter()
        a._running = True
        session = FakeSession(get_results=[FakeResponse(status=401)])
        a._session = session
        await a._poll_loop()
        assert a._running is False
        assert len(session.get_calls) == 1

    async def test_captures_username_and_dispatches(self):
        a = self._adapter()
        a._running = True
        frame = {"body": _b64_frame({"messages": [{"role": "user", "content": "hi"}]})}
        session = FakeSession(
            get_results=[FakeResponse(status=200, json_data=frame,
                                      headers={"x-username": "alice"})],
            on_get_exhausted=lambda: setattr(a, "_running", False),
        )
        a._session = session
        await a._poll_loop()
        assert a.username == "alice"
        assert len(a.handled_events) == 1
        assert a.handled_events[0].text == "hi"

    async def test_username_appended_to_poll_url_once_known(self):
        a = self._adapter()
        a.username = "bob"
        a._running = True
        session = FakeSession(
            get_results=[FakeResponse(status=204)],
            on_get_exhausted=lambda: setattr(a, "_running", False),
        )
        a._session = session
        await a._poll_loop()
        assert session.get_calls[0]["url"] == f"https://r{POLL_PATH}?username=bob"

    async def test_client_error_triggers_backoff_sleep(self, monkeypatch):
        a = self._adapter()
        a._running = True
        slept = []

        async def fake_sleep(delay):
            slept.append(delay)
            a._running = False  # break out after one backoff

        monkeypatch.setattr(asyncio, "sleep", fake_sleep)
        session = FakeSession(get_results=[aiohttp.ClientError("boom")])
        a._session = session
        await a._poll_loop()
        assert slept == [RECONNECT_DELAYS[0]]
        assert a._reconnect_attempt == 1

    async def test_backoff_delay_is_capped(self, monkeypatch):
        a = self._adapter()
        a._reconnect_attempt = 99
        a._running = True
        slept = []

        async def fake_sleep(delay):
            slept.append(delay)
            a._running = False

        monkeypatch.setattr(asyncio, "sleep", fake_sleep)
        a._session = FakeSession(get_results=[OSError("down")])
        await a._poll_loop()
        assert slept == [RECONNECT_DELAYS[-1]]

    async def test_cancelled_error_returns_cleanly(self):
        a = self._adapter()
        a._running = True

        class CancellingSession:
            def __init__(self):
                self.get_calls = []

            def get(self, url, headers=None):
                self.get_calls.append(url)
                raise asyncio.CancelledError()

        a._session = CancellingSession()
        await a._poll_loop()  # must swallow CancelledError and return


# ── _dispatch ────────────────────────────────────────────────────────────
@pytest.mark.asyncio
class TestDispatch:
    def _adapter(self):
        return CloudRelayAdapter(
            FakeConfig(extra={"relay_url": "https://r", "token": "t"})
        )

    async def test_extracts_last_user_message(self):
        a = self._adapter()
        frame = {
            "runId": "R1",
            "sessionKey": "S1",
            "body": _b64_frame({
                "user": "u1",
                "messages": [
                    {"role": "user", "content": "first"},
                    {"role": "assistant", "content": "reply"},
                    {"role": "user", "content": "second"},
                ],
            }),
        }
        await a._dispatch(frame)
        event = a.handled_events[0]
        assert event.text == "second"
        assert a._active_request == {"runId": "R1", "userId": "u1", "sessionKey": "S1"}
        assert event.source["user_id"] == "u1"

    async def test_system_message_is_prepended(self):
        a = self._adapter()
        frame = {"body": _b64_frame({
            "messages": [
                {"role": "system", "content": "voice"},
                {"role": "user", "content": "hello"},
            ],
        })}
        await a._dispatch(frame)
        assert a.handled_events[0].text == "[voice]\n\nhello"

    async def test_defaults_user_to_anon(self):
        a = self._adapter()
        frame = {"body": _b64_frame({"messages": [{"role": "user", "content": "x"}]})}
        await a._dispatch(frame)
        assert a._active_request["userId"] == "anon"

    async def test_empty_text_is_dropped(self):
        a = self._adapter()
        frame = {"body": _b64_frame({"messages": [{"role": "assistant", "content": "a"}]})}
        await a._dispatch(frame)
        assert a.handled_events == []

    async def test_bad_frame_is_ignored(self):
        a = self._adapter()
        await a._dispatch({"body": "!!!not-base64!!!"})
        assert a.handled_events == []

    async def test_missing_body_key_is_ignored(self):
        a = self._adapter()
        await a._dispatch({})
        assert a.handled_events == []


# ── send / _post ─────────────────────────────────────────────────────────
@pytest.mark.asyncio
class TestSend:
    def _adapter(self):
        return CloudRelayAdapter(
            FakeConfig(extra={"relay_url": "https://r", "token": "t"})
        )

    async def test_reply_uses_respond_endpoint_for_active_request(self):
        a = self._adapter()
        a._active_request = {"runId": "R", "userId": "u1", "sessionKey": "S"}
        session = FakeSession(post_result=FakeResponse(status=200))
        a._session = session
        result = await a.send("u1", "answer")
        assert result.success is True
        assert result.message_id == "relay-u1"
        call = session.post_calls[0]
        assert call["url"] == f"https://r{RESPOND_PATH}"
        assert call["json"]["type"] == "end"
        assert call["json"]["text"] == "answer"

    async def test_out_of_band_uses_push_endpoint(self):
        a = self._adapter()
        # No active request → push branch.
        session = FakeSession(post_result=FakeResponse(status=200))
        a._session = session
        result = await a.send("u2", "cron ping")
        assert result.success is True
        call = session.post_calls[0]
        assert call["url"] == f"https://r{PUSH_PATH}"
        assert call["json"]["payload"]["message"]["content"] == "cron ping"

    async def test_mismatched_userid_falls_back_to_push(self):
        a = self._adapter()
        a._active_request = {"runId": "R", "userId": "someone-else", "sessionKey": "S"}
        session = FakeSession(post_result=FakeResponse(status=200))
        a._session = session
        await a.send("u3", "hi")
        assert session.post_calls[0]["url"] == f"https://r{PUSH_PATH}"

    async def test_http_error_returns_retryable_failure(self):
        a = self._adapter()
        session = FakeSession(post_result=FakeResponse(status=500))
        a._session = session
        result = await a.send("u4", "boom")
        assert result.success is False
        assert result.retryable is True
        assert "500" in result.error

    async def test_post_sends_auth_header(self):
        a = self._adapter()
        session = FakeSession(post_result=FakeResponse(status=200))
        a._session = session
        await a.send("u5", "hi")
        assert session.post_calls[0]["headers"]["Authorization"] == "Bearer t"


# ── misc ─────────────────────────────────────────────────────────────────
@pytest.mark.asyncio
async def test_get_chat_info():
    a = CloudRelayAdapter(FakeConfig(extra={"relay_url": "https://r", "token": "t"}))
    assert await a.get_chat_info("c1") == {"name": "c1", "type": "dm"}


def test_module_constants():
    assert POLL_PATH == "/api/poll"
    assert RESPOND_PATH == "/api/respond"
    assert PUSH_PATH == "/api/push"
    assert RECONNECT_DELAYS == [1, 2, 4, 8, 16, 30]


def test_adapter_module_reimportable():
    # Guard against import-time side effects breaking re-import.
    importlib.reload(adapter_mod)
