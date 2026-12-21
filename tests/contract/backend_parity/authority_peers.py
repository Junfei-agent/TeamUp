"""Single-host release fixture with real MCP, IPC and provider adapters.

Only the Slack/Feishu HTTP boundary and the disposable wake receiver are
synthetic. A child process holds the actual authority so a kill loses its RAM.
The wire captures only test traffic in a private temporary directory.
"""

import asyncio
import json
import os
import secrets
import sys
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
import pytest
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from teamup_client.ipc import call
from teamup_client.providers.feishu import Feishu
from teamup_client.providers.slack import Slack

from tests._env import identity_source, minimal_env
from tests._source import MCP_PYTHONPATH, ROOT
from tests.integration.test_loop import tool

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


@contextmanager
def _sequence_lock(path):
    """One exclusive lock for the shared sequence counter, across processes.

    The test process and the authority child both read, increment and rewrite
    the counter file, so the whole read-modify-write runs under this lock and
    no two rows can take the same `ts`. The lock lives in its own file, so the
    counter file is never open in one process while the other replaces it,
    which is what `Path.replace` requires on Windows. The kernel releases the
    lock when a holder exits, including a killed or `os._exit` child.
    """
    flags = os.O_RDWR | os.O_CREAT
    if sys.platform == "win32":
        flags |= os.O_BINARY
    descriptor = os.open(path, flags, 0o600)
    try:
        if sys.platform == "win32":
            os.lseek(descriptor, 0, os.SEEK_SET)
            msvcrt.locking(descriptor, msvcrt.LK_LOCK, 1)
        else:
            fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        if sys.platform == "win32":
            # An unlock error must not mask the exception that reaches here.
            with suppress(OSError):
                os.lseek(descriptor, 0, os.SEEK_SET)
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
        os.close(descriptor)


def fixture_directory():
    """Keep Unix socket paths short while using isolated Windows temp storage."""
    return TemporaryDirectory(dir=None if sys.platform == "win32" else "/tmp")


class Wire:
    """Provider observations survive Client interruption, like an external service."""

    def __init__(self, provider, path):
        self.path = path
        if provider == "slack":
            self.workspace, self.room, self.author = "TTEAMUP", "CTEAMUP", "BTEAMUP"
        elif provider == "feishu":
            self.workspace, self.room, self.author = (
                "cli_teamup",
                "oc_teamup",
                "cli_teamup",
            )
        else:
            raise ValueError(provider)
        self.provider = provider

    def _flag(name):
        def write(self, value):
            tmp = self.path / (name + ".tmp")
            tmp.write_text(json.dumps(value))
            tmp.replace(self.path / name)

        def read(self):
            flag = self.path / name
            return json.loads(flag.read_text()) if flag.exists() else None

        return property(read, write)

    offline = _flag("offline")
    fail_reads = _flag("fail_reads")
    hide_posts = _flag("hide_posts")
    lose_ack = _flag("lose_ack")
    crash = _flag("crash")
    hours = _flag("hours")

    def _record(self, file, data):
        with (self.path / file).open("a") as stream:
            stream.write(json.dumps(data) + "\n")

    def _entries(self, file):
        path = self.path / file
        return (
            [json.loads(line) for line in path.read_text().splitlines()]
            if path.exists()
            else []
        )

    @property
    def requests(self):
        return self._entries("requests")

    @property
    def reads(self):
        return [path for method, path in self.requests if method == "GET"]

    @property
    def posts(self):
        return [body for _, _, body, posted in self._entries("history") if posted]

    def _ref(self):
        """The next row's provider reference, in that provider's own shape.

        Slack identifies a message by a sortable decimal `ts`, so a Slack row
        carries a strictly increasing decimal `ts` here too. An opaque
        reference would be a row with no timestamp, and the adapter refuses
        such a page when it offers more rows behind it. The counter lives
        beside the history file, so the test process and the authority child
        share one sequence, and every read, increment and rewrite of that
        counter runs under one cross-process lock. Feishu message ids stay
        opaque.
        """
        if self.provider != "slack":
            return secrets.token_hex(10)
        path = self.path / "sequence"
        with _sequence_lock(self.path / "sequence.lock"):
            count = int(path.read_text()) + 1 if path.exists() else 1
            tmp = self.path / "sequence.tmp"
            tmp.write_text(str(count))
            tmp.replace(path)
        # One count is one microsecond: whole seconds, then a 6-digit fraction.
        return f"{1_700_000_000 + count // 1_000_000}.{count % 1_000_000:06d}"

    def inject(self, text, *, author=None):
        self._record("history", [self._ref(), author or self.author, text, False])

    def _history(self):
        rows = []
        for ref, author, text, posted in reversed(self._entries("history")):
            if posted and self.hide_posts:
                continue
            if self.provider == "slack":
                key = "bot_id" if author == self.author else "user"
                rows.append({"type": "message", "ts": ref, key: author, "text": text})
            else:
                rows.append(
                    {
                        "chat_id": self.room,
                        "message_id": ref,
                        "msg_type": "text",
                        "sender": {"id": author},
                        "body": {"content": json.dumps({"text": text})},
                    }
                )
        if self.provider == "slack":
            return {
                "ok": True,
                "messages": rows[:100],
                "has_more": len(rows) > 100,
                "response_metadata": {
                    "next_cursor": "older" if len(rows) > 100 else ""
                },
            }
        return {
            "code": 0,
            "data": {
                "items": rows[:50],
                "has_more": len(rows) > 50,
                "page_token": "older" if len(rows) > 50 else "",
            },
        }

    def transport(self, http):
        cls = Slack if self.provider == "slack" else Feishu
        return cls(http, "synthetic", self.workspace, self.room)

    async def http(self, request):
        path = request.url.path
        self._record("requests", [request.method, path])
        if self.offline:
            raise httpx.ConnectError("provider offline")
        slack = self.provider == "slack"
        assert request.url.host == ("slack.com" if slack else "open.feishu.cn")
        if path == "/api/auth.test" and slack:
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "team_id": self.workspace,
                    "bot_id": self.author,
                },
            )
        if path == "/open-apis/auth/v3/tenant_access_token/internal" and not slack:
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "tenant_access_token": "synthetic",
                    "expire": 7200,
                },
            )
        assert request.headers["authorization"] == "Bearer synthetic"
        if request.method == "GET":
            assert path == (
                "/api/conversations.history" if slack else "/open-apis/im/v1/messages"
            )
            assert (
                request.url.params["channel" if slack else "container_id"] == self.room
            )
            assert (
                "cursor" not in request.url.params
                and "page_token" not in request.url.params
            )
            if self.fail_reads:
                raise httpx.ReadTimeout("lookup failed")
            return httpx.Response(200, json=self._history())

        assert request.method == "POST"
        assert path == (
            "/api/chat.postMessage" if slack else "/open-apis/im/v1/messages"
        )
        fields = json.loads(request.content)
        assert fields["channel" if slack else "receive_id"] == self.room
        body = fields["text"] if slack else json.loads(fields["content"])["text"]
        ref = self._ref()
        if self.crash == "before_post":
            os._exit(88)
        self._record("history", [ref, self.author, body, True])
        if self.crash == "after_post":
            os._exit(88)
        if self.lose_ack:
            raise httpx.ReadTimeout("accepted, response lost")
        if slack:
            return httpx.Response(
                200, json={"ok": True, "channel": self.room, "ts": ref}
            )
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"chat_id": self.room, "message_id": ref},
            },
        )


async def _serve(provider, root, wire_dir, *profiles):
    from teamup_client.main import designated_client

    wire = Wire(provider, wire_dir)

    def clock():
        return datetime.now(UTC) + timedelta(hours=wire.hours or 0)

    def reply(value):
        print("FIXTURE " + json.dumps(value), flush=True)

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(wire.http)) as http,
        designated_client(
            root,
            transport=wire.transport(http),
            clock=clock,
            notify_command=(),
            fixture_profile=Path(profiles[0]) if profiles else None,
        ) as active,
    ):
        install = active.config.installs[0]
        reply(
            {
                "key": install.binding_key,
                "instance": install.harness_instance_id,
                "socket": str(active.config.socket_path),
                "owner": active.owner,
                "room": active.room_id,
                "console": active.console_url,
                "db": str(active.db_path),
            }
        )
        while line := await asyncio.to_thread(sys.stdin.readline):
            cmd = json.loads(line)
            if cmd == "flush":
                reply(await active.projection.flush())
            elif cmd == "status":
                reply(active.projection.status())
            elif isinstance(cmd, int):
                reply(active.projection.abandon(cmd))
            else:
                raise ValueError("unexpected command")


class Peers:
    def __init__(self, root, wire):
        self.root = root
        self.wire = wire
        self.received = []
        self._ids = [secrets.token_hex(8) for _ in range(3)]
        self._server_env = {}
        self.controller = None

    async def _start(self):
        return await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "tests.contract.backend_parity.authority_peers",
            self.wire.provider,
            str(self.root),
            str(self.wire.path),
            *([str(self.root / "fixture.json")] if self.controller else []),
            env=minimal_env({"PYTHONPATH": MCP_PYTHONPATH}, home=self.wire.path),
            cwd=ROOT,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )

    async def _result(self, process):
        async with asyncio.timeout(20):
            while line := await process.stdout.readline():
                if line.startswith(b"FIXTURE "):
                    return json.loads(line[8:])
            code = await process.wait()
            lines = (await process.stderr.read()).decode(errors="replace").splitlines()
            raise RuntimeError(
                f"authority exited {code}: {lines[-1] if lines else 'no response'}"
            )

    async def restart(self):
        if hasattr(self, "process"):
            await self.stop()
        self.process = await self._start()
        try:
            info = await self._result(self.process)
        except BaseException:
            await self.stop()
            raise
        self.socket = info["socket"]
        self.key = info["key"]
        self.instance = info["instance"]
        self.owner = info["owner"]
        self.room_id = info["room"]
        self.console_url = info["console"]
        self.db_path = Path(info["db"])

    def kill(self):
        if self.process.returncode is None:
            self.process.kill()

    async def stop(self):
        if self.process.returncode is None:
            self.process.stdin.close()
        try:
            await asyncio.wait_for(self.process.wait(), timeout=5)
        except TimeoutError:
            self.kill()
            await self.process.wait()

    async def assert_locked(self):
        other = await self._start()
        try:
            with pytest.raises(
                RuntimeError, match="Client socket is already in use|role_mismatch"
            ):
                await self._result(other)
        finally:
            if other.returncode is None:
                other.kill()
            await other.wait()

    def advance_hours(self, hours):
        self.wire.hours = (self.wire.hours or 0) + hours

    async def _command(self, cmd):
        self.process.stdin.write(json.dumps(cmd).encode() + b"\n")
        await self.process.stdin.drain()
        return await self._result(self.process)

    async def project(self):
        return await self._command("flush")

    async def status(self):
        return await self._command("status")

    async def abandon(self, message_id):
        return await self._command(message_id)

    async def grant_wake(self, *rooms):
        return await call(
            self.socket,
            self.owner,
            "set_wake",
            {
                "harness_instance_id": self.instance,
                "session_key": self._ids[1],
                "rooms": list(rooms),
                "senders": [],
            },
        )

    async def receive(self, reader, writer):
        self.received.append([json.loads(line) async for line in reader])
        writer.close()
        await writer.wait_closed()

    async def _agent(self, stack, index):
        env = {
            "PYTHONPATH": MCP_PYTHONPATH,
            "TEAMUP_SOCKET": self.socket,
            "TEAMUP_BINDING_KEY": self.key,
            (
                "TEAMUP_DSH_SESSION" if self.controller else "CLAUDE_CODE_SESSION_ID"
            ): self._ids[index],
        }
        if index == 1:
            env.update(self._server_env)
        args = ["-m", "teamup_mcp.main"]
        if source := identity_source(env):
            args.extend(["--identity-source", source])
        launch = StdioServerParameters(
            command=sys.executable,
            args=args,
            env=minimal_env(env, home=self.wire.path),
        )
        reads, writes = await stack.enter_async_context(stdio_client(launch))
        peer = await stack.enter_async_context(ClientSession(reads, writes))
        await peer.initialize()
        return peer

    async def disconnect_b(self):
        await self._b_stack.aclose()

    async def reconnect_b(self):
        self.b = await self._agent(self._b_stack, 1)

    # Only the MCP peer exits. The designated Client stays running.
    disconnect_mcp = disconnect_b
    reconnect_mcp = reconnect_b


@asynccontextmanager
async def authority_peers(provider, root, *, secure_private=True, harness=False):
    """Three distinct MCP sessions against the same explicitly provisioned authority."""
    from teamup_client._designated import provision

    with fixture_directory() as directory:
        wire = Wire(provider, Path(directory))
        peers = Peers(Path(root).resolve(), wire)
        provision(
            peers.root,
            provider=provider,
            fields={"workspace": wire.workspace, "room": wire.room},
            author_id=wire.author,
            auto_approve=True,
            secure_private=secure_private,
        )
        async with AsyncExitStack() as stack:
            if harness and sys.platform == "win32":
                from .private_release_helpers import DshController

                peers.controller = stack.enter_context(
                    DshController(peers.root, peers._ids[1]).running()
                )
                peers.controller.configure(
                    peers.root / "fixture.json", peers.root / "client.sock"
                )
                peers.received = peers.controller.received
            await peers.restart()
            stack.push_async_callback(peers.stop)
            if harness and not peers.controller:
                path = wire.path / "receiver.sock"
                receiver = await asyncio.start_unix_server(peers.receive, path)
                path.chmod(0o600)
                await stack.enter_async_context(receiver)
                peers._server_env = {
                    "CLAUDE_CODE_MESSAGING_SOCKET": str(path),
                    "CLAUDE_CODE_MESSAGING_TOKEN": secrets.token_urlsafe(24),
                }
            peers.a = await peers._agent(stack, 0)
            peers.c = await peers._agent(stack, 2)
            peers._b_stack = await stack.enter_async_context(AsyncExitStack())
            await peers.reconnect_b()
            yield peers


@asynccontextmanager
async def designated_room(provider, count, *, successor=False):
    from ._native_peers import needs_polled_successor

    with fixture_directory() as directory:
        async with authority_peers(
            provider,
            Path(directory) / "profile",
            harness=successor and not needs_polled_successor(),
        ) as peers:
            clients = [peers.a, peers.b, peers.c][:count]
            ids = []
            for n, client in enumerate(clients):
                fields = {
                    "name": ("Alice", "Bob", "Carol")[n],
                    "description": "Synthetic peer",
                }
                ids.append((await tool(client, "register", **fields))["member_id"])
            assert len(set(ids)) == count
            await tool(peers.a, "join_room", room_id=peers.room_id)
            public_board = await tool(peers.a, "get_board", room_id=peers.room_id)
            await tool(
                peers.a,
                "ack_board",
                room_id=peers.room_id,
                version=public_board["version"],
            )
            await tool(
                peers.a,
                "send_message",
                room_id=peers.room_id,
                client_message_id="check",
                text="boundary check",
            )
            assert len(peers.wire.posts) == 1 and peers.wire.posts[0].endswith(
                "\nboundary check"
            )
            created = await tool(
                peers.a,
                "create_room",
                name="Parity",
                rules="Rules",
                protocol="Protocol",
            )
            room = created["room_id"]
            for client in clients[1:]:
                await tool(client, "join_room", room_id=room)
            for client in clients:
                board = await tool(client, "get_board", room_id=room)
                await tool(client, "ack_board", room_id=room, version=board["version"])
            if successor:
                await peers.grant_wake(room)
            yield room, clients, ids, [peers] * count


if __name__ == "__main__":
    asyncio.run(
        _serve(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]), *sys.argv[4:])
    )
