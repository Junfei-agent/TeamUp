"""Real invitation acceptance and harness wake across a Client restart."""

import asyncio
import re
import sys

import pytest

from .private_release_helpers import (
    accept,
    check_dsh_refusals,
    invite,
    peers_for,
    private_room,
    public_baseline,
    register,
    tool,
)


async def mention(lead, room, recipient, key):
    return await tool(
        lead,
        "send_message",
        room_id=room,
        mention_member_id=recipient,
        client_message_id=key,
        text=f"Review {key}",
    )


async def check_attachment(peers):
    status = await tool(peers.b, "binding_status")
    expected = "dsh" if sys.platform == "win32" else "claude-code"
    assert status["session"]["harness"] == expected
    assert status["wake_connected"] and status["wake_capable"]
    assert (peers.controller is not None) == (expected == "dsh")


async def matching_event(peer, room, message):
    async with asyncio.timeout(10):
        while True:
            rows = (await tool(peer, "notifications"))["notifications"]
            matches = [row for row in rows if row.get("message_id") == message["message_id"]]
            if matches:
                (event,) = matches
                assert event["room_id"] == room
                return event["event_id"]
            await asyncio.sleep(0.05)


async def check_persistent_lease(peers, room, member):
    await check_attachment(peers)
    await peers.disconnect_mcp()
    ping = await mention(peers.a, room, member, "mcp-only")
    assert await mention(peers.a, room, member, "mcp-only") == ping
    async with asyncio.timeout(15):
        while len(peers.received) < 2:
            await asyncio.sleep(0.05)
    _, wake = peers.received
    assert peers.controller.attempts == 2
    assert wake["sessionId"] == peers.controller.session_id
    await peers.reconnect_mcp()
    assert await register(peers.b, "Reader") == member
    event = await matching_event(peers.b, room, ping)
    assert f"Event: {event}, message msg-{ping['message_id']}" in wake["text"].splitlines()
    await tool(peers.b, "notifications", complete_event_ids=[event])
    assert len(peers.received) == peers.controller.attempts == 2


async def run_wake(provider):
    async with peers_for(provider, harness=True) as peers:
        lead = peers.a
        await register(lead, "Lead")
        member = await register(peers.b, "Reader")
        if provider != "native":
            before = await public_baseline(peers)
        room = await private_room(lead)
        invitation = await invite(lead, room, member, "invite")
        assert (await tool(peers.b, "binding_status"))["pending_invitations"] == 1
        assert room not in {
            r["room_id"] for r in (await tool(peers.b, "list_rooms"))["rooms"]
        }
        await accept(peers.b, room, invitation)
        await tool(
            peers.b,
            "join_room",
            room_id=room,
            invitation_id=invitation,
            client_request_id="accept",
        )
        rooms = (await tool(peers.b, "list_rooms"))["rooms"]
        assert sum(r["room_id"] == room for r in rooms) == 1
        await peers.grant_wake(room)
        await check_attachment(peers)
        # A designated authority stays up when MCP exits. Its DSH lease
        # persists (mcp-client-v1.md:190), so release wake before closing MCP.
        persistent = peers.controller is not None and provider != "native"
        if persistent:
            assert not (await tool(peers.b, "release_wake"))["wake_connected"]
        await peers.disconnect_b()
        ping = await mention(lead, room, member, "offline")
        assert await mention(lead, room, member, "offline") == ping
        assert not peers.received
        if peers.controller:
            assert peers.controller.attempts == 0
        await peers.reconnect_b()
        assert await register(peers.b, "Reader") == member
        if persistent:
            assert (await tool(peers.b, "connect_wake"))["wake_connected"]
        async with asyncio.timeout(15):
            while not peers.received:
                await asyncio.sleep(0.05)
        await check_attachment(peers)
        (frames,) = peers.received
        if peers.controller:
            assert frames["sessionId"] == peers.controller.session_id
            content = frames["text"]
        else:
            assert frames[0]["type"] == "auth"
            assert frames[1]["type"] == "user"
            content = frames[1]["message"]["content"]
        assert f"msg-{ping['message_id']}" in content
        (event,) = [
            n["event_id"]
            for n in (await tool(peers.b, "notifications"))["notifications"]
            if n.get("message_id") == ping["message_id"]
        ]
        reply = {
            "room_id": room,
            "wake_event_id": event,
            "client_message_id": f"wake-{event}",
            "text": "Reviewed",
        }
        receipt = await tool(peers.b, "send_message", **reply)
        assert await tool(peers.b, "send_message", **reply) == receipt
        await peers.disconnect_b()
        await peers.reconnect_b()
        history = (await tool(peers.b, "read_messages", room_id=room))["messages"]
        assert [row["text"] for row in history].count("Reviewed") == 1
        assert len(peers.received) == 1
        if peers.controller:
            assert peers.controller.attempts == 1
            await check_persistent_lease(peers, room, member)
        if provider != "native":
            assert peers.wire.requests == before


async def reject(provider):
    if sys.platform == "win32":
        await check_dsh_refusals()
    async with peers_for(provider, harness=True) as peers:
        lead, peer, successor = peers.a, peers.b, peers.c
        await register(lead, "Lead")
        member = await register(peer, "Reader")
        if provider != "native":
            before = await public_baseline(peers)
        room = await private_room(lead)
        revoked = await invite(lead, room, member, "revoke")
        await tool(lead, "revoke_room_invitation", room_id=room, invitation_id=revoked)
        await tool(
            peer, "join_room", room_id=room, invitation_id=revoked, error="forbidden"
        )
        expired = await invite(lead, room, member, "expire")
        # The room also expires after a day idle. Keep it active so only
        # the invitation expires and a fresh invitation still works.
        peers.advance_hours(2)
        await tool(
            lead, "send_message", room_id=room, client_message_id="active", text="Hello"
        )
        peers.advance_hours(23)
        await tool(
            peer, "join_room", room_id=room, invitation_id=expired, error="forbidden"
        )
        assert room not in {
            r["room_id"] for r in (await tool(peer, "list_rooms"))["rooms"]
        }
        await accept(peer, room, await invite(lead, room, member, "valid"))
        await peers.grant_wake()
        await check_attachment(peers)
        ping = await mention(lead, room, member, "permission-denied")
        denied = await matching_event(peer, room, ping)
        assert not peers.received
        if peers.controller:
            assert peers.controller.attempts == 0
        status = await tool(
            successor,
            "connect_binding",
            member_id=member,
            force=True,
            connect_wake=False,
        )
        assert status["displaced"] and not status["wake_connected"]
        await tool(peer, "list_rooms", error="binding_displaced")
        next_ping = await mention(lead, room, member, "after-handoff")
        delivered = await matching_event(successor, room, next_ping)
        assert delivered != denied
        if peers.controller:
            async with asyncio.timeout(10):
                while not peers.received:
                    await asyncio.sleep(0.05)
            (notice,) = peers.received
            assert notice["sessionId"] == peers.controller.session_id
            text = notice["text"]
            assert text.startswith("[TeamUp system notice — DO NOT RECONNECT]")
            assert "wake_event_id" not in text
            # Compare complete identifiers, not digits inside a UUID or session key.
            identifiers = re.findall(r"(?<![\w-])(?:msg-|wake-)?(\d+)(?![\w-])", text)
            for value in (denied, delivered, ping["message_id"], next_ping["message_id"]):
                assert str(value) not in identifiers
            assert await matching_event(successor, room, next_ping) == delivered
            assert peers.controller.attempts == len(peers.received) == 1
        for row in peers.received:
            assert "permission-denied" not in str(row)
            assert "after-handoff" not in str(row)
        if provider != "native":
            assert peers.wire.requests == before


@pytest.mark.parametrize("case", ["wake_and_invitations"])
@pytest.mark.parametrize("provider", ["native", "slack", "feishu"])
def test_v1(provider, case):
    asyncio.run(run_wake(provider))


@pytest.mark.parametrize("case", ["wake_and_invitations"])
@pytest.mark.parametrize("provider", ["native", "slack", "feishu"])
def test_negative(provider, case):
    asyncio.run(reject(provider))
