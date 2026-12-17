import asyncio
import hashlib
import json
import os
import secrets

import httpx
import pytest
import teamup_harnesses
from teamup_harnesses import zcode


@pytest.mark.parametrize(
    "admission,delivery,expected",
    [
        ("accepted", "start_now", True),
        ("accepted", "queued", True),
        ("rejected", "none", False),
        ("unknown", "unknown", None),
        ("accepted", "unknown", None),
        ("garbage", "queued", None),
    ],
)
def test_zcode_receipt_preserves_admission(
    tmp_path, monkeypatch, admission, delivery, expected
):
    state = tmp_path / "bridge.json"
    state.write_text(
        json.dumps(
            {
                "version": 1,
                "lifecycleStatus": "running",
                "pid": os.getpid(),
                "url": "http://127.0.0.1:12345/wake",
                "port": 12345,
                "token": "s" * 43,
            }
        )
    )
    original = httpx.AsyncClient

    def handle(request):
        assert request.headers["Authorization"] == "Bearer " + "s" * 43
        body = json.loads(request.content)
        assert body == {
            "sessionId": "sess_a",
            "text": "event 42",
            "requestId": hashlib.sha256(b"sess_a\0event 42").hexdigest(),
        }
        return httpx.Response(
            200,
            json={
                "sessionId": body["sessionId"],
                "requestId": body["requestId"],
                "admission": admission,
                "delivery": delivery,
            },
        )

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(**kw, transport=httpx.MockTransport(handle)),
    )
    assert (
        asyncio.run(zcode.submit_zcode(str(state), "sess_a", None, "event 42"))
        is expected
    )
    assert "zcode" in teamup_harnesses.drivers((), zcode_state=str(state))
    assert (
        asyncio.run(zcode.submit_zcode(str(state), "../other", None, "event 42"))
        is False
    )


def test_zcode_driver_respects_permission_guard_before_sending_body(
    tmp_path, monkeypatch
):
    state = tmp_path / "bridge.json"
    state.write_text(
        json.dumps(
            {
                "version": 1,
                "lifecycleStatus": "running",
                "pid": os.getpid(),
                "url": "http://127.0.0.1:12345/wake",
                "port": 12345,
                "token": "s" * 43,
            }
        )
    )
    original = httpx.AsyncClient
    sent = []

    async def scenario():
        connecting = asyncio.Event()
        connected = asyncio.Event()
        allowed = True

        class Transport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request):
                connecting.set()
                await connected.wait()
                async for chunk in request.stream:
                    sent.append(chunk)
                return httpx.Response(200, json={})

        monkeypatch.setattr(
            httpx,
            "AsyncClient",
            lambda **kw: original(**kw, transport=Transport()),
        )
        # Denied before connect: never hits transport.
        assert (
            await zcode.submit_zcode(
                str(state), "sess_a", None, "secret dm", permitted=lambda: False
            )
            is False
        )
        assert not connecting.is_set()
        assert sent == []

        # Denied after connect before body bytes stream: aborts without sending body.
        task = asyncio.create_task(
            zcode.submit_zcode(
                str(state), "sess_a", None, "secret dm", permitted=lambda: allowed
            )
        )
        await connecting.wait()
        allowed = False
        connected.set()
        assert await task is False
        assert sent == []

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "mode,expected",
    [
        ("connect_error", False),
        ("read_timeout", None),
        ("bad_json", None),
        ("wrong_session", None),
        ("wrong_request", None),
        ("server_error", None),
        ("unauthorized", False),
        ("conflict", None),
        ("rate_limited", None),
        ("request_timeout", None),
        ("redirect", None),
    ],
)
def test_zcode_transport_failures_do_not_claim_delivery(
    tmp_path, monkeypatch, mode, expected
):
    state = tmp_path / "bridge.json"
    state.write_text(
        json.dumps(
            {
                "version": 1,
                "lifecycleStatus": "running",
                "pid": os.getpid(),
                "url": "http://127.0.0.1:12345/wake",
                "port": 12345,
                "token": "s" * 43,
            }
        )
    )
    original = httpx.AsyncClient
    calls = []

    def handle(request):
        calls.append(request)
        if mode == "connect_error":
            raise httpx.ConnectError("not connected", request=request)
        if mode == "read_timeout":
            raise httpx.ReadTimeout("outcome unknown", request=request)
        if mode == "bad_json":
            return httpx.Response(200, text="invalid json")
        if mode == "server_error":
            return httpx.Response(500)
        if mode == "unauthorized":
            return httpx.Response(401)
        if mode == "conflict":
            return httpx.Response(409, json={"error": "request_conflict"})
        if mode == "rate_limited":
            return httpx.Response(429)
        if mode == "request_timeout":
            return httpx.Response(408)
        if mode == "redirect":
            return httpx.Response(
                307, headers={"Location": "https://example.invalid/wake"}
            )
        body = json.loads(request.content)
        receipt = {
            "sessionId": body["sessionId"],
            "requestId": body["requestId"],
            "admission": "accepted",
            "delivery": "queued",
        }
        receipt["sessionId" if mode == "wrong_session" else "requestId"] = "wrong"
        return httpx.Response(200, json=receipt)

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(**kw, transport=httpx.MockTransport(handle)),
    )
    assert (
        asyncio.run(zcode.submit_zcode(str(state), "sess_native", None, "event"))
        is expected
    )
    assert len(calls) == 1


def test_zcode_driver_accepts_full_length_native_id_and_rejects_remote_descriptor(
    tmp_path, monkeypatch
):
    state = tmp_path / "bridge.json"
    data = {
        "version": 1,
        "lifecycleStatus": "running",
        "pid": os.getpid(),
        "port": 12345,
        "url": "http://127.0.0.1:12345/wake",
        "token": "s" * 43,
    }
    state.write_text(json.dumps(data))
    native = "sess_" + "a" * 123
    original = httpx.AsyncClient

    def handle(request):
        body = json.loads(request.content)
        assert body["sessionId"] == native
        return httpx.Response(
            200,
            json={
                "sessionId": native,
                "requestId": body["requestId"],
                "admission": "accepted",
                "delivery": "queued",
            },
        )

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: original(**kw, transport=httpx.MockTransport(handle)),
    )
    assert asyncio.run(zcode.submit_zcode(str(state), native, None, "event")) is True
    assert (
        asyncio.run(zcode.submit_zcode(str(state), native + "a", None, "event"))
        is False
    )
    state.write_text(json.dumps({**data, "url": "http://example.invalid:12345/wake"}))
    assert (
        asyncio.run(zcode.submit_zcode(str(state), native, None, "event")) is False
    )
    assert "zcode" not in teamup_harnesses.drivers((), zcode_state=str(state))


@pytest.mark.parametrize("value", [None, "", "relative.json", 12, "bad\0path"])
def test_zcode_configuration_validates_optional_descriptor_path(tmp_path, value):
    from teamup_client._config import ConfigError, read_config

    path = tmp_path / "client.json"
    profile = {
        "server_url": "http://127.0.0.1:8765",
        "socket_path": str(tmp_path / "client.sock"),
        "account_token": secrets.token_urlsafe(32),
        "bindings": [],
        "zcode_state": value,
    }
    path.write_text(json.dumps(profile))
    path.chmod(0o600)
    if value is None or value == "":
        assert read_config(path).zcode_state == value
    else:
        with pytest.raises(ConfigError, match="zcode_state"):
            read_config(path)
    profile["zcode_state"] = str(tmp_path / "wake.json")
    path.write_text(json.dumps(profile))
    assert read_config(path).zcode_state == str(tmp_path / "wake.json")


def test_windows_one_shot_capability_respects_bridge_limits():
    driver = zcode.WindowsZcodeDriver("fixture")
    assert driver.one_shot_batch_available is True
    assert driver.batch_fits("sess_a", "x" * (256 * 1024))
    assert not driver.batch_fits("sess_a", "x" * (256 * 1024 + 1))
    assert driver.batch_fits("sess_a", "😀" * 80_000)
    assert not driver.batch_fits("sess_a", "😀" * 90_000)
    assert not driver.batch_fits("sess_a", "😀" * (128 * 1024 + 1))
    assert not driver.batch_fits("bad/session", "hello")
    assert not driver.batch_fits("sess_a", " ")


def test_windows_one_shot_rechecks_authorization_at_body_write(tmp_path, monkeypatch):
    state = tmp_path / "bridge.json"
    state.write_text(json.dumps({
        "version": 1, "lifecycleStatus": "running", "pid": os.getpid(),
        "url": "http://127.0.0.1:12345/wake", "port": 12345, "token": "s" * 43,
    }))
    original = httpx.AsyncClient
    sent = []
    checks = []

    async def handle(request):
        async for chunk in request.stream:
            sent.append(chunk)
        return httpx.Response(500)

    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: original(
        **kw, transport=httpx.MockTransport(handle),
    ))
    def permitted():
        checks.append(True)
        return len(checks) == 1

    driver = zcode.WindowsZcodeDriver(str(state))
    assert asyncio.run(driver("sess_a", None, "event one and two", permitted=permitted)) is False
    assert len(checks) == 2
    assert not sent


def test_one_shot_capability_only_enabled_on_windows(monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(zcode, "_zcode_endpoint", lambda _: ("http://127.0.0.1:12345/wake", "s" * 43))
    monkeypatch.setattr(zcode, "sys", SimpleNamespace(platform="linux"))
    other = zcode.zcode_driver("fixture")
    assert callable(other)
    assert not getattr(other, "one_shot_batch_available", False)
    monkeypatch.setattr(zcode, "sys", SimpleNamespace(platform="win32"))
    windows = zcode.zcode_driver("fixture")
    assert getattr(windows, "one_shot_batch_available", False) is True


def test_batch_size_uses_actual_guarded_encoded_bytes_for_escaped_unicode(tmp_path, monkeypatch):
    state = tmp_path / "bridge.json"
    state.write_text(json.dumps({
        "version": 1, "lifecycleStatus": "running", "pid": os.getpid(),
        "url": "http://127.0.0.1:12345/wake", "port": 12345, "token": "s" * 43,
    }))
    original = httpx.AsyncClient
    received = []
    text = '引号" 斜线\\ 换行\n😀'
    async def handle(request):
        payload = await request.aread()
        received.append(payload)
        body = json.loads(payload)
        return httpx.Response(200, json={
            "sessionId": body["sessionId"], "requestId": body["requestId"],
            "admission": "accepted", "delivery": "queued",
        })
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: original(
        **kw, transport=httpx.MockTransport(handle),
    ))
    driver = zcode.WindowsZcodeDriver(str(state))
    assert driver.batch_fits("sess_a", text)
    assert asyncio.run(driver("sess_a", None, text, permitted=lambda: True)) is True
    expected = zcode._encode_wake_body(zcode._wake_body("sess_a", text))
    assert received == [expected]
    assert b"\\u5f15" in received[0] and b"\\ud83d\\ude00" in received[0]
    assert len(expected) <= 1024 * 1024
