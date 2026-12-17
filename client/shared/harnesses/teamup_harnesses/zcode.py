"""ZCode Desktop extension loopback wake adapter."""

import ctypes
import hashlib
import json
import os
import re
import sys
from collections.abc import AsyncIterator, Callable
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from teamup_client.wake_driver import WakeDriver

ZCODE_TIMEOUT = 25
ZCODE_SESSION = re.compile(r"(?:sess|session)_[A-Za-z0-9._-]+")


def default_zcode_state():
    return str(Path.home() / ".zcode/teamup-wake.state.json")


def _pid_alive(pid):
    """True when process `pid` is currently running."""
    if pid <= 0 or pid > 2**31 - 1:
        return False
    if sys.platform == "win32":
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [ctypes.c_uint32, ctypes.c_int, ctypes.c_uint32]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        kernel32.GetExitCodeProcess.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint32)]
        kernel32.GetExitCodeProcess.restype = ctypes.c_int
        kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
        kernel32.CloseHandle.restype = ctypes.c_int
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            return ctypes.get_last_error() == 5  # ERROR_ACCESS_DENIED -> alive
        try:
            exit_code = ctypes.c_uint32()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except PermissionError:
        return True
    except (OSError, OverflowError):
        return False
    return True


def _zcode_endpoint(state_path: str) -> tuple[str, str]:
    path = Path(state_path)
    if path.stat().st_size > 1_000_000:
        raise ValueError("Oversized ZCode wake state")
    data = json.loads(path.read_text(encoding="utf-8"))
    url_raw = data["url"]
    token = data["token"]
    port = data["port"]
    pid = data["pid"]
    if not isinstance(url_raw, str):
        raise TypeError("ZCode wake endpoint URL must be a string")
    url = urlsplit(url_raw)
    if not (
        data.get("version") == 1
        and data.get("lifecycleStatus") == "running"
        and isinstance(token, str) and len(token) >= 32
        and url.scheme == "http"
        and url.hostname in {"127.0.0.1", "localhost", "::1"}
        and url.path == "/wake"
        and not url.query and not url.fragment
        and url.username is None and url.password is None
        and type(port) is int and 1 <= port <= 65535
        and url.port == port
        and type(pid) is int and 0 < pid <= 2**31 - 1
    ):
        raise ValueError("Invalid ZCode wake endpoint")
    if not _pid_alive(pid):
        raise ValueError("ZCode wake process is not running")
    return url.geturl(), token


class _BlockedSubmission(Exception):
    pass


class _GuardedBody(httpx.AsyncByteStream):
    def __init__(self, content: bytes, permitted: Callable[[], bool]):
        self._content = content
        self._permitted = permitted

    async def __aiter__(self) -> AsyncIterator[bytes]:
        if not self._permitted():
            raise _BlockedSubmission
        yield self._content


def _wake_body(address: str, text: str) -> dict[str, str]:
    request_id = hashlib.sha256((address + "\0" + text).encode()).hexdigest()
    return {"sessionId": address, "text": text, "requestId": request_id}


def _encode_wake_body(body: dict[str, str]) -> bytes:
    return json.dumps(body).encode("utf-8")


async def _post(client, url, token, body, permitted):
    if permitted is not None:
        if not permitted():
            raise _BlockedSubmission
        payload = _encode_wake_body(body)
        request = client.build_request(
            "POST",
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Content-Length": str(len(payload)),
            },
            content=_GuardedBody(payload, permitted),
        )
        return await client.send(request)
    return await client.post(
        url, headers={"Authorization": f"Bearer {token}"}, json=body,
    )


async def submit_zcode(state_path, address, token, text, *, permitted=None):
    """Submit to ZCode's authorized extension; preserve uncertain delivery."""
    if (
        not state_path
        or not isinstance(address, str)
        or len(address) > 128
        or ZCODE_SESSION.fullmatch(address) is None
    ):
        return False
    try:
        url, bearer = _zcode_endpoint(state_path)
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError, RecursionError):
        return False
    body = _wake_body(address, text)
    request_id = body["requestId"]
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=ZCODE_TIMEOUT) as client:
            response = await _post(
                client,
                url,
                bearer,
                body,
                permitted,
            )
    except (_BlockedSubmission, httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
        return False
    except httpx.HTTPError:
        return None
    if response.status_code in (400, 401, 403, 404, 405, 413):
        return False
    if response.status_code != 200:
        return None
    try:
        receipt = response.json()
    except (ValueError, RecursionError):
        return None
    if (
        not isinstance(receipt, dict)
        or receipt.get("sessionId") != address
        or receipt.get("requestId") != request_id
    ):
        return None
    admission = receipt.get("admission")
    delivery = receipt.get("delivery")
    if admission == "accepted" and delivery in ("start_now", "queued"):
        return True
    if admission == "rejected" and delivery == "none":
        return False
    return None


class WindowsZcodeDriver:
    """Submit one ordered prefix with an admission receipt, without turn tracking."""

    one_shot_batch_available = True

    def __init__(self, state_path: str):
        self._state_path = state_path

    def batch_fits(self, address: str, text: str) -> bool:
        if not isinstance(address, str) or len(address) > 128 or not ZCODE_SESSION.fullmatch(address):
            return False
        if not isinstance(text, str) or not text.strip():
            return False
        try:
            units = len(text.encode("utf-16-le")) // 2
            payload = _encode_wake_body(_wake_body(address, text))
        except (UnicodeError, ValueError):
            return False
        return units <= 256 * 1024 and len(payload) <= 1024 * 1024

    async def __call__(self, address, token, text, *, permitted=None):
        return await submit_zcode(self._state_path, address, token, text, permitted=permitted)

def zcode_driver(state_path: str) -> WakeDriver | None:
    if not state_path:
        return None
    try:
        _zcode_endpoint(state_path)
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError, RecursionError):
        return None
    if sys.platform == "win32":
        return WindowsZcodeDriver(state_path)
    return partial(submit_zcode, state_path)
