"""Native Windows Client IPC, locking, config, and end-to-end tests."""

import asyncio
import json
import os
import secrets
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
import uvicorn
from teamup_client._config import (
    locked_config,
    read_config,
    save_account_token,
)
from teamup_client._daemon import handle
from teamup_client._local import LocalError, listen, lock_endpoint
from teamup_client.ipc import ClientError, attach, call
from teamup_server.main import create_app

from tests._source import CLIENT_PYTHONPATH


def _secret() -> str:
    return secrets.token_urlsafe(32)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _write_config(tmp_path: Path, socket_path: Path, *, enrollment_key=None, account_token=None):
    data = {
        "server_url": "http://127.0.0.1:8765",
        "socket_path": str(socket_path),
        "bindings": [
            {
                "binding_key": _secret(),
                "member_token": _secret(),
                "harness_instance_id": "win-codex",
                "session_key": "00000000-0000-4000-8000-000000000001",
                "harness": "codex",
            }
        ],
    }
    if enrollment_key is not None:
        data["enrollment_key"] = enrollment_key
    if account_token is not None:
        data["account_token"] = account_token
    config_path = tmp_path / "client.json"
    config_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    if sys.platform != "win32":
        config_path.chmod(0o600)
        tmp_path.chmod(0o700)
    return config_path, data


class _FakeCoordinator:
    def __init__(self):
        self.calls = []
        self.attached = []
        self.released = 0

    async def execute(self, key, method, params, session):
        self.calls.append((key, method, params, session))
        if method == "boom":
            raise ClientError("forbidden", "Denied")
        return {"echo": method, "params": params, "session": session}

    def attach(self, key, session, params):
        self.attached.append((key, session, params))

        def release():
            self.released += 1

        return release


def test_ipc_roundtrip_and_attach(short_socket_dir):
    socket_path = short_socket_dir / "client.sock"
    coordinator = _FakeCoordinator()
    binding_key = _secret()
    session = {"id": "00000000-0000-4000-8000-000000000001", "kind": "codex"}

    async def scenario():
        with lock_endpoint(socket_path, remove_stale_socket=True):
            async with listen(socket_path, lambda r, w: handle(r, w, coordinator)):
                result = await call(
                    socket_path, binding_key, "find_members", {"q": "jun"}, session=session
                )
                assert result == {
                    "echo": "find_members",
                    "params": {"q": "jun"},
                    "session": session,
                }
                with pytest.raises(ClientError) as exc:
                    await call(socket_path, binding_key, "boom", {})
                assert exc.value.code == "forbidden"

                async with attach(
                    socket_path, binding_key, session, "addr-1", "tok-1"
                ) as closed:
                    assert not closed.is_set()
                    assert len(coordinator.attached) == 1
            assert not socket_path.exists()

    asyncio.run(scenario())
    assert coordinator.released == 1


def test_windows_ipc_lock_and_token_validation(short_socket_dir):
    socket_path = short_socket_dir / "client.sock"
    coordinator = _FakeCoordinator()

    async def scenario():
        if sys.platform == "win32":
            socket_path.write_text(
                json.dumps({"version": 1, "port": 65432, "token": "x" * 43}) + "\n",
                encoding="utf-8",
            )
        with lock_endpoint(socket_path, remove_stale_socket=True):
            assert not socket_path.exists()
            with (
                pytest.raises(LocalError, match="already in use"),
                lock_endpoint(socket_path, remove_stale_socket=False),
            ):
                pass

            async with listen(socket_path, lambda r, w: handle(r, w, coordinator)):
                if sys.platform == "win32":
                    descriptor = json.loads(socket_path.read_text(encoding="utf-8"))
                    assert descriptor["version"] == 1
                    reader, writer = await asyncio.open_connection(
                        "127.0.0.1", descriptor["port"]
                    )
                    try:
                        writer.write(b'{"ipc_token":"wrong-token"}\n')
                        await writer.drain()
                        data = await asyncio.wait_for(reader.read(), timeout=2)
                        assert data == b""
                    finally:
                        writer.close()
                        await writer.wait_closed()
                    assert coordinator.calls == []

    asyncio.run(scenario())


def test_config_read_and_save_account_token(tmp_path):
    socket_path = tmp_path / "client.sock"
    enrollment = _secret()
    config_path, _ = _write_config(tmp_path, socket_path, enrollment_key=enrollment)

    cfg = read_config(config_path)
    assert cfg.server_url == "http://127.0.0.1:8765"
    assert cfg.bindings[0].harness == "codex"

    new_token = _secret()
    with locked_config(config_path, remove_stale_socket=True) as (config, data, contents):
        save_account_token(config_path, config, data, contents, new_token)

    reloaded = read_config(config_path)
    assert reloaded.account_token == new_token
    assert reloaded.enrollment_key is None


def test_end_to_end_native_client_serve_and_console(tmp_path, short_socket_dir):
    """Boot real teamup-server + teamup-client serve --console and verify IPC."""
    enrollment_key = _secret()
    port = _free_port()
    app = create_app(str(tmp_path / "server.db"), {"alice": enrollment_key})
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started:
            assert time.monotonic() < deadline
            time.sleep(0.05)

        socket_path = short_socket_dir / "client.sock"
        console_port = _free_port()
        sender_key, sender_token = _secret(), _secret()
        config_data = {
            "server_url": f"http://127.0.0.1:{port}",
            "socket_path": str(socket_path),
            "enrollment_key": enrollment_key,
            "console_port": console_port,
            "notify_command": [],
            "bindings": [
                {
                    "binding_key": sender_key,
                    "member_token": sender_token,
                    "harness_instance_id": "win-sender",
                    "session_key": "sender-1",
                },
            ],
        }
        config_path = tmp_path / "client.json"
        config_path.write_text(json.dumps(config_data, indent=2) + "\n", encoding="utf-8")
        if sys.platform != "win32":
            config_path.chmod(0o600)
            tmp_path.chmod(0o700)

        daemon = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "teamup_client.main",
                "serve",
                "--config",
                str(config_path),
                "--console",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env={**os.environ, "PYTHONPATH": CLIENT_PYTHONPATH},
        )
        try:
            assert daemon.stdout is not None
            console_url = daemon.stdout.readline().strip()
            assert console_url.startswith(f"http://127.0.0.1:{console_port}/#")

            member = asyncio.run(
                call(
                    socket_path,
                    sender_key,
                    "register",
                    {"name": "Lead", "description": "Coordinates tests"},
                )
            )
            assert member["name"] == "Lead"
        finally:
            daemon.terminate()
            daemon.wait(timeout=10)
    finally:
        server.should_exit = True
        thread.join(timeout=10)
