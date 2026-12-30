"""Reproduction of #871: two upstream connection pool faults in the Client.

Step 1 only (no fix): measures through ``_upstream.connect(config)`` and
``upstream.request(...)`` against local loopback test servers whether:

1. A cancelled caller leaves a connection stuck in the pool, reducing usable
   connections without recovery and filling the pool completely.
2. An unsolicited second HTTP/1.1 response on a kept connection is read as the
   answer to the next request, and whether waiting bytes are noticed at the
   #859 reuse check before the next request is written.
"""

import asyncio
import select
import ssl
import sys
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest
from httpcore._async import http11
from teamup_client import _upstream
from teamup_client.ipc import ClientError

from tests._tls import Authority

LIMIT = _upstream.POOL_CONNECTIONS
MESSAGES = "/rooms/00000000-0000-4000-8000-000000000001/messages"
ANSWER_OK = b'HTTP/1.1 200 OK\r\ncontent-length: 11\r\n\r\n{"ok":true}'
RESP_FIRST = b'HTTP/1.1 200 OK\r\ncontent-length: 18\r\n\r\n{"answer":"first"}'
RESP_UNASKED = b'HTTP/1.1 200 OK\r\ncontent-length: 27\r\n\r\n{"answer":"unasked-second"}'
RESP_REAL_SECOND = b'HTTP/1.1 200 OK\r\ncontent-length: 24\r\n\r\n{"answer":"real-second"}'
RESP_REAL_THIRD = b'HTTP/1.1 200 OK\r\ncontent-length: 23\r\n\r\n{"answer":"real-third"}'


def pool_of(upstream, token="token"):
    clients = upstream._request_clients
    return clients[hash(token) % len(clients)]._transport._pool


async def until(ready, *, timeout=20):
    async with asyncio.timeout(timeout):
        while not ready():
            await asyncio.sleep(0.005)


class PoolLocalServer:
    """Real loopback HTTP/1.1 server for Fault 1 pool capacity measurements."""

    def __init__(self):
        self.opened = 0
        self.received = 0
        self.writers = []
        self.hold = False
        self.release = asyncio.Event()
        self.release.set()

    def hold_requests(self):
        self.hold = True
        self.release = asyncio.Event()

    def release_requests(self):
        self.hold = False
        self.release.set()

    async def serve(self, reader, writer):
        self.opened += 1
        self.writers.append(writer)
        try:
            while True:
                head = await reader.readuntil(b"\r\n\r\n")
                length = [
                    int(line.split(b":")[1])
                    for line in head.split(b"\r\n")
                    if line.lower().startswith(b"content-length:")
                ]
                if length:
                    await reader.readexactly(sum(length))
                self.received += 1
                if self.hold:
                    await self.release.wait()
                writer.write(ANSWER_OK)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


@asynccontextmanager
async def connected_pool_server():
    local = PoolLocalServer()
    server = await asyncio.start_server(local.serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    config = SimpleNamespace(
        managed_ssh=None,
        server_socket=None,
        tls=True,
        server_url=f"http://127.0.0.1:{port}",
    )
    try:
        async with _upstream.connect(config) as upstream:
            yield local, upstream
    finally:
        local.release_requests()
        server.close()


async def measure_usable_connections(local, upstream, token="token", *, settle_seconds=0.25):
    """Count how many simultaneous requests can reach the Server through upstream.request()."""
    local.received = 0
    local.hold_requests()
    tasks = [
        asyncio.create_task(upstream.request("GET", f"/probe-{i}", token))
        for i in range(LIMIT)
    ]
    try:
        # Wait until either all LIMIT requests arrive or the count stabilizes.
        deadline = asyncio.get_running_loop().time() + settle_seconds
        last_count = -1
        while local.received < LIMIT:
            now = asyncio.get_running_loop().time()
            if local.received != last_count:
                last_count = local.received
                deadline = now + settle_seconds
            elif now >= deadline:
                break
            await asyncio.sleep(0.01)
        usable = local.received
    finally:
        local.release_requests()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return usable


@pytest.fixture
def clock(monkeypatch):
    """Monotonic clock read by httpcore's HTTP/1.1 connection expiry."""
    state = SimpleNamespace(now=1000.0, readings=0)

    def monotonic():
        state.readings += 1
        return state.now

    monkeypatch.setattr(http11, "time", SimpleNamespace(monotonic=monotonic))
    return state


async def _leak_one_via_closed_idle_cleanup(local, upstream, label, token="token"):
    """Trigger Path 1B: cancel a caller while it closes an expired/server-closed idle connection."""
    pool = pool_of(upstream, token)
    await upstream.request("GET", f"/warm-{label}", token)
    idle = [c for c in pool.connections if c.is_idle()]
    assert idle
    target = idle[-1]
    port = target._network.stream.get_extra_info("client_addr")[1]
    for writer in list(local.writers):
        peer = writer.get_extra_info("peername")
        if peer is not None and peer[1] == port:
            writer.close()
            await writer.wait_closed()
            break
    # Wait deterministically for the peer FIN so has_expired() schedules cleanup.
    await until(lambda: target._network.stream.get_extra_info("is_readable"))
    task = asyncio.create_task(upstream.request("GET", f"/cancel-{label}", token))
    # One loop turn lets AsyncConnectionPool._assign_requests_to_connections() create and assign
    # a new CONNECTING connection and suspend inside await _close_connections(closing).
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_fault1_cancel_during_expired_cleanup_reduces_usable_connections_and_fills_pool():
    """Fault 1 (Path 1B): cancelling during expired-connection cleanup leaks slots to 0/32
    and the pool never recovers, even past IDLE_REUSE_SECONDS."""

    async def scenario():
        async with connected_pool_server() as (local, upstream):
            pool = pool_of(upstream)

            baseline = await measure_usable_connections(local, upstream)
            assert baseline == LIMIT

            # Close idle connections from the baseline probe before starting clean leak rounds.
            for writer in list(local.writers):
                writer.close()
            await asyncio.sleep(0.05)

            # Leak 4 connections via cancelled callers during cleanup.
            for i in range(4):
                await _leak_one_via_closed_idle_cleanup(local, upstream, f"part-{i}")

            stuck_after_4 = sum(c.info() == "CONNECTING" for c in pool.connections)
            usable_after_4 = await measure_usable_connections(local, upstream)
            assert stuck_after_4 == 4
            assert usable_after_4 == LIMIT - 4

            # Leak the remaining 28 connections so all 32/32 slots are occupied.
            for writer in list(local.writers):
                writer.close()
            await asyncio.sleep(0.05)
            for i in range(LIMIT - 4):
                await _leak_one_via_closed_idle_cleanup(local, upstream, f"fill-{i}")

            stuck_full = sum(c.info() == "CONNECTING" for c in pool.connections)
            assert len(pool.connections) == LIMIT
            assert stuck_full == LIMIT

            # Wait past IDLE_REUSE_SECONDS (2.0 s) to verify the stuck slots never expire/recover.
            await asyncio.sleep(_upstream.IDLE_REUSE_SECONDS + 0.5)

            local.received = 0
            with pytest.raises(_upstream.NoTurn) as get_failed:
                await upstream.request("GET", "/after-full", "token")
            assert get_failed.value.code == "unavailable"

            with pytest.raises(ClientError) as post_failed:
                await upstream.request("POST", MESSAGES, "token", body={"text": "x"})
            assert post_failed.value.code == "not_sent"

            assert local.received == 0
            assert sum(c.info() == "CONNECTING" for c in pool.connections) == LIMIT
            print(
                f"\n[Fault 1 / Path 1B] baseline={baseline}/{LIMIT}, "
                f"after_4_cancels={usable_after_4}/{LIMIT} (stuck={stuck_after_4}), "
                f"after_{LIMIT}_cancels=0/{LIMIT} (stuck={stuck_full}), "
                f"recovered_after_{_upstream.IDLE_REUSE_SECONDS + 0.5:.1f}s=False, "
                f"post_full_GET={type(get_failed.value).__name__}({get_failed.value.code}), "
                f"post_full_POST={post_failed.value.code}, server_received_after_full={local.received}"
            )

    asyncio.run(scenario())


def test_fault1_cancel_during_keepalive_expiry_cleanup_leaks_connection(clock):
    """Fault 1 (Path 1B via keepalive_expiry): ordinary 2 s idle expiry opens the same window."""

    async def scenario():
        async with connected_pool_server() as (local, upstream):
            pool = pool_of(upstream)
            await upstream.request("GET", "/warm", "token")
            assert len(pool.connections) == 1
            clock.now += _upstream.IDLE_REUSE_SECONDS + 0.5

            task = asyncio.create_task(upstream.request("GET", "/after-expiry", "token"))
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            stuck = sum(c.info() == "CONNECTING" for c in pool.connections)
            usable = await measure_usable_connections(local, upstream)
            assert clock.readings > 0
            assert stuck == 1
            assert usable == LIMIT - 1
            print(
                f"\n[Fault 1 / Path 1B keepalive-expiry] stuck={stuck}/{LIMIT}, "
                f"usable={usable}/{LIMIT}"
            )

    asyncio.run(scenario())


def test_fault1_queued_callers_cancelled_after_assignment_fill_pool_in_one_wave():
    """Fault 1 (Path 1A): queued callers cancelled after being assigned newly created
    connections fill all 32/32 slots in a single wave and never recover."""

    async def scenario():
        async with connected_pool_server() as (local, upstream):
            pool = pool_of(upstream)
            local.hold_requests()

            active = [
                asyncio.create_task(upstream.request("GET", f"/active-{i}", "token"))
                for i in range(LIMIT)
            ]
            await until(lambda: local.received == LIMIT)

            queued = [
                asyncio.create_task(upstream.request("GET", f"/queued-{i}", "token"))
                for i in range(LIMIT)
            ]
            for _ in range(5):
                await asyncio.sleep(0)

            for task in active:
                task.cancel()

            # As active requests close their connections, _assign_requests_to_connections()
            # creates new CONNECTING connections and assigns them to the queued callers.
            # Cancelling the queued callers before they resume wait_for_connection() orphans all 32.
            assigned_step = None
            for step in range(50):
                if sum(c.info() == "CONNECTING" for c in pool.connections) == LIMIT:
                    assigned_step = step
                    for task in queued:
                        task.cancel()
                    break
                await asyncio.sleep(0)

            assert assigned_step is not None, "Pool did not assign new connections to queued callers"
            await asyncio.gather(*active, *queued, return_exceptions=True)

            stuck = sum(c.info() == "CONNECTING" for c in pool.connections)
            assert stuck == LIMIT
            local.release_requests()

            local.received = 0
            with pytest.raises(_upstream.NoTurn) as failed:
                await upstream.request("GET", "/after-wave", "token")
            assert failed.value.code == "unavailable"
            assert local.received == 0
            assert sum(c.info() == "CONNECTING" for c in pool.connections) == LIMIT
            print(
                f"\n[Fault 1 / Path 1A single-wave] assigned_at_step={assigned_step}, "
                f"stuck={stuck}/{LIMIT}, usable=0/{LIMIT}, "
                f"follow_up_GET={type(failed.value).__name__}({failed.value.code})"
            )

    asyncio.run(scenario())


def test_fault1_control_inflight_cancel_without_cleanup_or_queue_does_not_leak():
    """Control: cancelling in-flight requests once inside AsyncHTTP11Connection cleans up."""

    async def scenario():
        async with connected_pool_server() as (local, upstream):
            pool = pool_of(upstream)
            local.hold_requests()
            active = [
                asyncio.create_task(upstream.request("GET", f"/inflight-{i}", "token"))
                for i in range(LIMIT)
            ]
            await until(lambda: local.received == LIMIT)
            for task in active:
                task.cancel()
            await asyncio.gather(*active, return_exceptions=True)

            assert len(pool.connections) == 0
            local.release_requests()
            usable = await measure_usable_connections(local, upstream)
            assert usable == LIMIT
            print(f"\n[Fault 1 / Control] stuck=0/{LIMIT}, usable={usable}/{LIMIT}")

    asyncio.run(scenario())


@asynccontextmanager
async def double_answer_server(tmp_path, *, scheme, coalesced):
    """Server that sends an unsolicited second HTTP/1.1 response after /first."""
    state = SimpleNamespace(opened=0, paths=[], writers=[])

    async def serve(reader, writer):
        state.opened += 1
        state.writers.append(writer)
        try:
            while True:
                head = await reader.readuntil(b"\r\n\r\n")
                length = [
                    int(line.split(b":")[1])
                    for line in head.split(b"\r\n")
                    if line.lower().startswith(b"content-length:")
                ]
                if length:
                    await reader.readexactly(sum(length))
                path = head.split(b" ", 2)[1].decode()
                state.paths.append(path)
                if path == "/v1/first":
                    writer.write(RESP_FIRST + RESP_UNASKED if coalesced else RESP_FIRST)
                elif path in ("/v1/second", f"/v1{MESSAGES}"):
                    writer.write(RESP_REAL_SECOND)
                else:
                    writer.write(RESP_REAL_THIRD)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    server_tls = None
    client_tls = True
    if scheme == "https":
        authority = Authority(tmp_path)
        server_tls = authority.server_context()
        client_tls = ssl.create_default_context(cafile=authority.ca_file)

    server = await asyncio.start_server(serve, "127.0.0.1", 0, ssl=server_tls)
    port = server.sockets[0].getsockname()[1]
    config = SimpleNamespace(
        managed_ssh=None,
        server_socket=None,
        tls=client_tls,
        server_url=f"{scheme}://127.0.0.1:{port}",
    )
    try:
        async with _upstream.connect(config) as upstream:
            yield state, upstream
    finally:
        server.close()


def stall_before_use(connection):
    """Hold the request assigned to this connection before it starts handle_async_request."""
    begin = connection.handle_async_request
    waiting, go = asyncio.Event(), asyncio.Event()

    async def held(request):
        waiting.set()
        await go.wait()
        return await begin(request)

    connection.handle_async_request = held
    return waiting, go


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize(
    ("next_method", "next_path", "next_body"),
    [
        ("GET", "/second", None),
        ("POST", MESSAGES, {"text": "hello"}),
    ],
    ids=["next-GET", "next-POST"],
)
def test_fault2_coalesced_second_answer_poisons_next_request_and_evades_reuse_check(
    tmp_path, scheme, next_method, next_path, next_body
):
    """Fault 2 (Sub-case 2A): when the unsolicited second answer arrives in the same
    read(65536) as the first, it sits in h11's receive buffer; is_readable at the #859
    check is False, so the next request (GET or POST) gets the wrong answer and later
    requests shift off-by-one."""

    trials = 5

    async def scenario():
        wrong_second = 0
        shifted_third = 0
        noticed_by_is_readable = 0
        h11_buffered_bytes = []

        for _ in range(trials):
            async with double_answer_server(tmp_path, scheme=scheme, coalesced=True) as (
                state,
                upstream,
            ):
                pool = pool_of(upstream)
                first = await upstream.request("GET", "/first", "token")
                assert first == {"answer": "first"}

                [conn] = pool.connections
                # Exact check performed by _Connection.handle_async_request (#859):
                if conn._network.stream.get_extra_info("is_readable"):
                    noticed_by_is_readable += 1
                trailing, _ = conn._connection._h11_state.trailing_data
                h11_buffered_bytes.append(len(trailing))

                second = await upstream.request(next_method, next_path, "token", body=next_body)
                if second == {"answer": "unasked-second"}:
                    wrong_second += 1
                assert state.opened == 1

                third = await upstream.request("GET", "/third", "token")
                if third == {"answer": "real-second"}:
                    shifted_third += 1
                assert state.opened == 1

        assert noticed_by_is_readable == 0
        assert all(size == len(RESP_UNASKED) for size in h11_buffered_bytes)
        assert wrong_second == trials
        assert shifted_third == trials
        print(
            f"\n[Fault 2 / 2A coalesced {scheme} {next_method}] "
            f"wrong_second={wrong_second}/{trials}, shifted_third={shifted_third}/{trials}, "
            f"noticed_by_is_readable={noticed_by_is_readable}/{trials}, "
            f"h11_trailing_bytes={h11_buffered_bytes[0]}"
        )

    asyncio.run(scenario())


@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("timing", ["before-assignment", "before-writing"])
def test_fault2_delayed_second_answer_selector_loop_is_noticed_by_reuse_check(
    tmp_path, scheme, timing
):
    """Fault 2 (Sub-case 2B/2C on SelectorEventLoop): when the unsolicited second answer
    arrives AFTER /first finishes, the bytes stay in the kernel socket buffer under
    SelectorEventLoop; is_readable is True, so has_expired() / #859's _WRITING check
    notices them and routes /second onto a fresh connection."""

    trials = 5

    async def scenario():
        noticed = 0
        right_second = 0

        for _ in range(trials):
            async with double_answer_server(tmp_path, scheme=scheme, coalesced=False) as (
                state,
                upstream,
            ):
                pool = pool_of(upstream)
                assert await upstream.request("GET", "/first", "token") == {"answer": "first"}
                [conn] = pool.connections
                raw_sock = conn._network.stream.get_extra_info("socket")

                if timing == "before-assignment":
                    state.writers[0].write(RESP_UNASKED)
                    await state.writers[0].drain()
                    assert select.select([raw_sock], [], [], 5)[0]
                    if conn._network.stream.get_extra_info("is_readable"):
                        noticed += 1
                    second = await upstream.request("GET", "/second", "token")
                else:
                    # Stall right after pool assignment (past has_expired()) so #859's
                    # _WRITING trace check is the one that must catch the waiting bytes.
                    waiting, go = stall_before_use(conn)
                    task = asyncio.create_task(upstream.request("GET", "/second", "token"))
                    await waiting.wait()
                    state.writers[0].write(RESP_UNASKED)
                    await state.writers[0].drain()
                    assert select.select([raw_sock], [], [], 5)[0]
                    if conn._network.stream.get_extra_info("is_readable"):
                        noticed += 1
                    go.set()
                    second = await task

                assert state.opened == 2
                assert conn.is_closed()
                if second == {"answer": "real-second"}:
                    right_second += 1

        assert noticed == trials
        assert right_second == trials
        print(
            f"\n[Fault 2 / 2B-2C SelectorEventLoop {scheme} {timing}] "
            f"noticed_by_is_readable={noticed}/{trials}, right_second={right_second}/{trials}"
        )

    loop_factory = asyncio.SelectorEventLoop if sys.platform == "win32" else None
    with asyncio.Runner(loop_factory=loop_factory) as runner:
        runner.run(scenario())


def _proactor_transport(connection):
    stream = connection._network.stream._stream
    inner = getattr(stream, "transport_stream", stream)
    return inner._transport


@pytest.mark.skipif(sys.platform != "win32", reason="ProactorEventLoop is Windows-only")
@pytest.mark.parametrize("scheme", ["http", "https"])
@pytest.mark.parametrize("timing", ["before-assignment", "before-writing"])
def test_fault2_delayed_second_answer_windows_proactor_evades_reuse_check(
    tmp_path, scheme, timing
):
    """Fault 2 (Sub-case 2B/2C on Windows ProactorEventLoop): even when the unsolicited
    second answer arrives AFTER /first finishes, IOCP drains the kernel socket buffer into
    _ProactorSocketTransport._data while paused; is_readable is False, so neither
    has_expired() nor #859's _WRITING check notices it and /second gets the wrong answer."""

    trials = 5

    async def scenario():
        assert type(asyncio.get_running_loop()).__name__ == "ProactorEventLoop"
        noticed = 0
        wrong_second = 0

        for _ in range(trials):
            async with double_answer_server(tmp_path, scheme=scheme, coalesced=False) as (
                state,
                upstream,
            ):
                pool = pool_of(upstream)
                assert await upstream.request("GET", "/first", "token") == {"answer": "first"}
                [conn] = pool.connections
                transport = _proactor_transport(conn)

                if timing == "before-assignment":
                    state.writers[0].write(RESP_UNASKED)
                    await state.writers[0].drain()
                    await until(lambda transport=transport: transport._pending_data_length > 0)
                    if conn._network.stream.get_extra_info("is_readable"):
                        noticed += 1
                    second = await upstream.request("GET", "/second", "token")
                else:
                    waiting, go = stall_before_use(conn)
                    task = asyncio.create_task(upstream.request("GET", "/second", "token"))
                    await waiting.wait()
                    state.writers[0].write(RESP_UNASKED)
                    await state.writers[0].drain()
                    await until(lambda transport=transport: transport._pending_data_length > 0)
                    if conn._network.stream.get_extra_info("is_readable"):
                        noticed += 1
                    go.set()
                    second = await task

                assert state.opened == 1
                assert not conn.is_closed()
                if second == {"answer": "unasked-second"}:
                    wrong_second += 1

        assert noticed == 0
        assert wrong_second == trials
        print(
            f"\n[Fault 2 / 2B-2C Windows ProactorEventLoop {scheme} {timing}] "
            f"noticed_by_is_readable={noticed}/{trials}, wrong_second={wrong_second}/{trials}"
        )

    asyncio.run(scenario())
