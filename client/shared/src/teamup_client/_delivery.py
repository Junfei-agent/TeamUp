"""Member-scoped message delivery queue, rebinding hold barrier, and wake dispatch.

This module owns unprocessed mention/room-notice queueing, the rebinding
hold-and-verification gate, per-session `max_in_flight = 1` tracking for
queue-mode harnesses, eligibility rechecks, desktop announcements, and
one-shot displaced-binding notifications. It never imports `_bindings` or
`_coordinator`; it interacts with binding state solely through `BindingView`
and `BindingTransition` in `_binding_types`.
"""

from __future__ import annotations

import asyncio
import copy
import sqlite3
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from functools import partial
from typing import TYPE_CHECKING, Any, cast
from weakref import WeakValueDictionary

from ._binding_types import (
    BindingTransition,
    BindingView,
    DispatchKey,
    DisplacedNotice,
    Lease,
    WakeTarget,
)
from ._catch_up import Contact, select_rooms
from ._desktop import PREVIEW_LIMIT, TITLE_LIMIT, clean
from ._notices import DispatchSlot
from ._protocol import is_integer, is_string, is_uuid, wake_event_from_key
from ._room_control_notices import (
    GRANT_ONLY_KINDS,
    LEADER_KINDS,
    OBSOLETE_CODES,
    ROLE_GRANT_KINDS,
    leadership_notice_is_current,
    wake_text,
    wakes_harness,
)
from ._upstream import unavailable
from ._wake_batch import MAX_MENTIONS, BatchBuilder, WakeBatch, WakeMention
from ._wake_prompt import displaced_prompt, dm_prompt, wake_prompt
from .ipc import ClientError
from .wake_driver import (
    BatchWakeDriver,
    EditableBatchWakeDriver,
    OneShotBatchWakeDriver,
    TrackedWakeDriver,
    WakeDriver,
    WakeObservation,
    wake_input_digest,
)

if TYPE_CHECKING:
    from ._binding_types import DeliverySession

ONE_SHOT_COALESCE_SECONDS = 1.25
LOOKUP_TIMEOUT = 2
ROOM_NAME_RETRY_DELAY = 5
IN_FLIGHT_POLL_SECONDS = 0.5
WAKE_UNCONFIRMED_SECONDS = 60
DEFAULT_REBIND_HOLD_SECONDS = 0.05
BOARD_TEXT = partial(is_string, limit=8_000)
ROLE = partial(is_string, limit=200)


@dataclass
class _ConcurrentHandling:
    """Handling receipts observed while the Server's unprocessed page was in transit."""

    completed: set[int] = field(default_factory=set)
    replies: dict[tuple[int, str], int] = field(default_factory=dict)

    def covers(self, event_id: int, room_id: str, source_message: int) -> bool:
        return (
            event_id in self.completed
            or self.replies.get((event_id, room_id), 0) > source_message
        )


def _observed_revision(slot: DispatchSlot, observation: WakeObservation) -> str | None:
    digests = (observation.digest, observation.digest_without_final_lf)
    confirmed = slot.confirmed is not None and slot.confirmed[1] in digests
    candidate = slot.candidate is not None and slot.candidate[1] in digests
    if confirmed == candidate:
        return None
    if confirmed:
        return "confirmed"
    # A reservation can persist before the process ever calls the harness.
    initial_write = slot.confirmed is None and slot.phase in ("submitting", "in_flight")
    return "candidate" if initial_write or slot.candidate_writing else None


class DeliveryManager:
    """Authoritative Client owner of notice queues, in-flight wake tracking, and dispatch."""

    def __init__(
        self,
        binding_view: BindingView,
        upstream: Any,
        notices: Any,
        notice_output: Any,
        notifier: Any,
        drivers: dict[str, WakeDriver],
        *,
        transport_ready: Callable[[], bool] | None = None,
        clock: Callable[[], float] = time.time,
        rebind_hold_seconds: float = DEFAULT_REBIND_HOLD_SECONDS,
    ):
        self._bindings = binding_view
        self._upstream = upstream
        self._notices = notices
        self._notice_output = notice_output
        self._notifier = notifier
        self._drivers = drivers
        self._transport_ready = transport_ready
        self._clock = clock
        self._rebind_hold_seconds = rebind_hold_seconds
        self._scope_owners: dict[str, tuple[tuple[str, str], int]] = {}
        self._held_scopes: dict[str, int] = {}
        self._hold_until: dict[str, float] = {}
        self._synced_epochs: dict[str, int] = {}
        self._requeue_keys: dict[str, tuple] = {}
        self._sync_generation: dict[str, object] = {}
        self._page_handling: dict[str, _ConcurrentHandling] = {}
        self._contacts: dict[str, Contact] = {}
        self._name_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._room_retries: dict[str, dict[str, float]] = {}
        self._dispatch_locks: WeakValueDictionary[DispatchKey, asyncio.Lock] = (
            WeakValueDictionary()
        )
        self._batch_checks: dict[DispatchKey, tuple[tuple[str, int, tuple[int, ...]], float]] = {}
        self._sync_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._background_tasks: set[asyncio.Task] = set()

    async def close(self) -> None:
        tasks = tuple(self._background_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for scope, (identity, epoch) in tuple(self._scope_owners.items()):
            self.forget_session(identity, scope, epoch)

    def _remember_owner(
        self, scope: str, identity: tuple[str, str], epoch: int
    ) -> None:
        previous = self._scope_owners.get(scope)
        if previous is None or previous[1] <= epoch:
            self._scope_owners[scope] = identity, epoch

    def forget_session(self, identity: tuple[str, str], scope: str, epoch: int) -> None:
        """Drop detached session caches while preserving an already active successor."""
        owner = self._scope_owners.get(scope)
        if owner is not None and (owner[0] != identity or owner[1] > epoch):
            return
        self._scope_owners.pop(scope, None)
        self._held_scopes.pop(scope, None)
        self._hold_until.pop(scope, None)
        self._synced_epochs.pop(scope, None)
        self._sync_generation.pop(scope, None)
        self._contacts.pop(scope, None)
        self._room_retries.pop(scope, None)
        # Weak lock registries keep an active lock shared with all of its waiters.
        # The lock disappears after its last user exits, even across a transfer.

    def on_binding_transition(self, transition: BindingTransition) -> None:
        scope, epoch = transition.scope, transition.binding_epoch
        if transition.identity is not None:
            previous = self._scope_owners.get(scope)
            if (
                previous is not None
                and epoch < previous[1]
                and transition.kind in ("hold", "verified", "wake_changed")
            ):
                return
            if transition.kind in ("released", "displaced"):
                self.forget_session(transition.identity, scope, epoch)
            elif transition.kind in ("hold", "verified"):
                self._remember_owner(scope, transition.identity, epoch)
        if transition.kind == "hold":
            self._held_scopes[scope] = max(epoch, self._held_scopes.get(scope, 0))
        elif transition.kind == "wake_changed":
            self._invalidate_sync(scope)
        elif transition.kind == "verified" and epoch >= self._held_scopes.get(scope, 0):
            self._held_scopes.pop(scope, None)
            self._invalidate_sync(scope)
            if self._rebind_hold_seconds > 0:
                self._hold_until[scope] = time.monotonic() + self._rebind_hold_seconds
        elif transition.kind == "displaced" and transition.displaced is not None:
            task = asyncio.create_task(
                self._deliver_displaced(transition.displaced, epoch)
            )
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

    def _target(self, session: DeliverySession) -> WakeTarget:
        target = self._bindings.wake_target(session.identity)
        if target is None:
            self._bindings.require_session_binding(session.identity)
            raise unavailable()
        self._remember_owner(target.scope, target.identity, target.binding_epoch)
        return target

    def _requeue_denied(self, session: DeliverySession, scope: str, epoch: int) -> None:
        """Replay denied mentions only when the wake policy may have changed.

        A mention recorded `not_allowed` was checked against the current policy, so
        the backlog needs another scan only after the policy key changes.
        """
        key = (epoch, self._bindings.wake_policy_key(session.identity))
        if self._requeue_keys.get(scope) == key:
            return
        self._notices.requeue_not_allowed(
            scope, epoch, partial(self._bindings.wake_allowed, session.identity)
        )
        self._requeue_keys[scope] = key

    def _invalidate_sync(self, scope: str) -> None:
        self._synced_epochs.pop(scope, None)
        self._sync_generation[scope] = object()

    def wake_policy_changed(self, session: DeliverySession) -> None:
        target = self._bindings.wake_target(session.identity)
        if target is not None:
            if target.lease is not None:
                self._batch_checks.pop(target.lease.dispatch_key, None)
            self._invalidate_sync(target.scope)
            session.harness_changed.set()

    def contact_for(self, scope: str) -> Contact:
        contact = self._contacts.get(scope)
        if contact is None:
            contact = self._contacts[scope] = Contact(
                last_contact=self._notices.last_contact(scope)
            )
        return contact

    async def prepare_unbind(self, target: WakeTarget) -> None:
        """Drain an ongoing submission and retract only this binding's exact queued input."""
        self._held_scopes[target.scope] = target.binding_epoch
        lease = target.lease
        if lease is None:
            return
        async with self._dispatch_locks.setdefault(lease.dispatch_key, asyncio.Lock()):
            slot = self._notices.dispatch_slot(lease.dispatch_key)
            if slot is not None and (slot.scope, slot.epoch) == (
                target.scope,
                target.binding_epoch,
            ):
                # The Server still records this attempt as ambiguous if the old
                # harness is unavailable. A dead incumbent cannot veto takeover.
                with suppress(ClientError, OSError, TimeoutError):
                    await self._reconcile_slot(target, slot, retract=True)

    async def _deliver_displaced(
        self, displaced: DisplacedNotice, new_epoch: int
    ) -> None:
        self._notice_output.emit(
            {
                "kind": "binding_displaced",
                "member_id": displaced.member_id,
                "displaced_by_harness": displaced.displaced_by_harness,
                "displaced_by_session_key": displaced.displaced_by_session_key,
            }
        )
        lease = displaced.lease
        if lease is None:
            return
        driver = self._drivers.get(lease.kind)
        if driver is None:
            return
        if getattr(driver, "delivery_mode", "steer") == "queue":
            async with self._dispatch_locks.setdefault(lease.dispatch_key, asyncio.Lock()):
                slot = self._notices.dispatch_slot(lease.dispatch_key)
                if slot and slot.scope == displaced.scope and slot.epoch < new_epoch:
                    # The successor already revoked the old credential. Retract at
                    # the harness only, without touching the successor's Server slot.
                    with suppress(OSError, ClientError, TimeoutError):
                        if slot.kind == "mention-batch":
                            await self._retract_displaced_batch(driver, lease, slot)
                        else:
                            outcome = await self._inspect_single_slot(
                                driver, lease.address, slot, retract=True
                            )
                            if outcome in ("retracted", "completed"):
                                state = (
                                    "waiting" if outcome == "retracted" else "submitted"
                                )
                                self._notices.clear_dispatch_slot(
                                    lease.dispatch_key, slot, state
                                )
            driver = getattr(driver, "submit_notice", None)
            if driver is None:
                return
        prompt = displaced_prompt(
            displaced.member_name,
            displaced.member_id,
            displaced.displaced_by_harness,
            displaced.displaced_by_session_key,
            cooldown_remaining_seconds=displaced.cooldown_remaining_seconds,
        )
        with suppress(Exception):
            await driver(lease.address, lease.token, prompt)

    async def _retract_displaced_batch(
        self, driver: WakeDriver, lease: Lease, slot: DispatchSlot
    ) -> None:
        inspector = getattr(driver, "inspect_batch", None)
        if inspector is None:
            return
        observation = await inspector(
            lease.address, slot.marker, slot.submission_id, retract=True
        )
        dispatch_key = lease.dispatch_key
        self._batch_checks.pop(dispatch_key, None)
        if observation.status == "retracted":
            self._notices.clear_dispatch_slot(dispatch_key, slot, "waiting")
        elif observation.status == "completed":
            revision = _observed_revision(slot, observation)
            if revision == "candidate":
                slot = self._notices.confirm_batch(dispatch_key, slot, "submitted")
            if revision is not None and slot is not None:
                self._notices.clear_dispatch_slot(dispatch_key, slot, "submitted")

    async def deliver_departure(
        self, session: DeliverySession, room_id: str, event_id: int
    ) -> None:
        target = self._bindings.wake_target(session.identity)
        if (
            target is None
            or not session.identity_ready.is_set()
            or target.lease is None
        ):
            return
        driver = self._drivers.get(target.lease.kind)
        if driver is None:
            return
        # The owner authorized a single, best-effort status message. An
        # occupied thread keeps the typed notice in its local notifications.
        text = f"TeamUp: Your owner removed this session from room {room_id}."
        await self._submit(
            target, driver, "departure", event_id, text, permitted=lambda: True
        )

    def note_session_activity(
        self,
        session: DeliverySession,
        method: str,
        params: dict,
        result: dict | None = None,
    ) -> None:
        """Only a committed reply in the original room proves handling."""
        if method == "send_message" and isinstance(result, dict):
            key = result.get("client_message_id")
            room = result.get("room_id")
            reply_id = result.get("message_id")
            event_id = wake_event_from_key(key)
            if (
                event_id is not None
                and type(reply_id) is int
                and 1 <= reply_id <= 2**63 - 1
                and key == params.get("client_message_id")
                and isinstance(room, str)
                and is_uuid(room)
                and room == params.get("room_id")
            ):
                scope = self._target(session).scope
                self._notices.mark_wake_reply(
                    scope, event_id, room_id=room, reply_id=reply_id
                )
                handling = self._page_handling.get(scope)
                if handling is not None:
                    reply_key = (event_id, room)
                    handling.replies[reply_key] = max(
                        reply_id, handling.replies.get(reply_key, 0)
                    )
                session.harness_changed.set()
        elif method == "send_dm" and isinstance(result, dict):
            event_id = wake_event_from_key(result.get("client_message_id"))
            dm_id, reply_id = result.get("dm_id"), result.get("message_id")
            if (
                event_id is not None
                and params.get("client_message_id") == result.get("client_message_id")
                and dm_id == params.get("dm_id")
                and is_uuid(dm_id)
                and is_integer(reply_id, 1, 2**63 - 1)
            ):
                target = self._target(session)
                self._notices.note_dm_reply(
                    target.scope, target.binding_epoch, event_id, dm_id, reply_id
                )
                session.harness_changed.set()
        elif method == "turn_settled":
            session.harness_changed.set()
        elif method in ("ack_board", "join_room"):
            # A previous recovery scan could only include rooms readable at the time.
            self._invalidate_sync(self._target(session).scope)
            session.harness_changed.set()

    def read_notifications(
        self,
        session: DeliverySession,
        after: int,
        limit: int,
        *,
        codex_thread: str | None = None,
        rooms: frozenset[str] | None = None,
    ) -> dict:
        """One page of the session's notices.

        ``rooms`` is the owner's room allowlist while the session polls instead of
        being woken (mcp-client-v1.md#polling-when-wake-cannot-reach-the-harness): room
        notices outside it are withheld, not returned and not marked read.
        """
        target = self._target(session)
        if rooms is None:
            notices = self._notices.page(target.scope, after, limit)
        else:
            # Filtered in the store query, so excluded notices never crowd out allowed ones.
            notices = self._notices.page(target.scope, after, limit, rooms=rooms)
            if notices:
                # Withheld notices the reader's cursor now passes stay readable later.
                self._notices.withhold_outside(
                    target.scope, after, notices[-1]["event_id"], rooms
                )
        self._notices.mark_delivered(
            target.scope, [n["event_id"] for n in notices], after
        )
        controls = [
            n["event_id"]
            for n in notices
            if n.get("kind") in ("room_left", "dm") or wakes_harness(n.get("kind"))
        ]
        if controls and codex_thread is not None:
            self._notices.note_control_read(
                target.scope, target.binding_epoch, codex_thread, controls
            )
            session.harness_changed.set()
        return {"notifications": notices}

    def _record_completion(self, scope: str, event_id: int) -> None:
        self._notices.mark_handled(scope, event_id)
        handling = self._page_handling.get(scope)
        if handling is not None:
            handling.completed.add(event_id)

    async def complete_mentions(
        self, session: DeliverySession, event_ids: list[int]
    ) -> None:
        """Preserve the Server's idempotent result even if an earlier response was lost."""
        self._bindings.require_session_binding(session.identity)
        target = self._target(session)
        token, scope, revision = target.member_token, target.scope, target.revision
        for event_id in dict.fromkeys(event_ids):
            self._bindings.require_session_binding(session.identity, revision)
            receipt = await self._upstream.request(
                "POST", f"/inbox/{event_id}/complete", token
            )
            if receipt.get("event_id") != event_id:
                raise unavailable()
            self._record_completion(scope, event_id)
            session.harness_changed.set()

    def unread_status(self, scope: str) -> dict:
        counts = {"unread_mentions": self._notices.unread(scope)}
        if departures := self._notices.unread_departures(scope):
            counts["unread_room_departures"] = departures
        if room_notices := self._notices.unread_room_notices(scope):
            counts["unread_room_notices"] = room_notices
        return counts

    def enqueue_mention(
        self, session: DeliverySession, notice: dict, preview: str
    ) -> bool:
        target = self._target(session)
        if not self._notices.record(
            target.scope, notice, preview, epoch=target.binding_epoch
        ):
            return False
        self._notice_output.emit(notice)
        session.notices_changed.set()
        session.harness_changed.set()
        return True

    def enqueue_dm(self, session: DeliverySession, notice: dict) -> None:
        target = self._target(session)
        allowed = self._bindings.dm_allowed(target.identity, notice)
        if self._notices.record(
            target.scope, notice, epoch=target.binding_epoch, deliver_dm=allowed
        ):
            self._notice_output.emit(notice)
            if allowed:
                session.notices_changed.set()
                session.harness_changed.set()

    def enqueue_room_notice(self, session: DeliverySession, notice: dict) -> bool:
        if notice["kind"] in ROLE_GRANT_KINDS:
            # Granted at most once per notice, even if a failed ack delivers it again.
            self._bindings.grant_room_wake(session.identity, notice["room_id"], notice["event_id"])
            if notice["kind"] in GRANT_ONLY_KINDS:
                return False
        if not self._notices.record_room_notice(self._target(session).scope, notice):
            return False
        self._notice_output.emit(
            {key: value for key, value in notice.items() if key != "text"}
        )
        session.harness_changed.set()
        return True

    async def sync_notifications(self, session: DeliverySession) -> None:
        # An initial binding uses the ordinary inbox. At every later epoch the
        # Server is the only source for which old, acknowledged pings still need work.
        target = self._target(session)
        scope, epoch = target.scope, target.binding_epoch
        if epoch <= 1 or self._synced_epochs.get(scope) == epoch:
            return
        async with self._sync_locks.setdefault(scope, asyncio.Lock()):
            if self._synced_epochs.get(scope) == epoch:
                return
            token, revision = target.member_token, target.revision
            generation = self._sync_generation.setdefault(scope, object())
            after, limit = 0, 100
            while True:
                self._bindings.require_session_binding(session.identity, revision)
                handling = _ConcurrentHandling()
                self._page_handling[scope] = handling
                try:
                    page = await self._upstream.request(
                        "GET",
                        "/inbox",
                        token,
                        query={
                            "after": after,
                            "limit": limit,
                            "kinds": "mention",
                            "unprocessed": "true",
                        },
                    )
                finally:
                    del self._page_handling[scope]
                self._bindings.require_session_binding(session.identity, revision)
                events = page.get("events")
                if not isinstance(events, list) or len(events) > limit:
                    raise unavailable()
                for event in events:
                    if not (
                        isinstance(event, dict)
                        and event.get("kind") == "mention"
                        and is_integer(event.get("event_id"), after + 1, 2**63 - 1)
                    ):
                        raise unavailable()
                    after = event["event_id"]
                    message = event.get("message")
                    if not (
                        isinstance(message, dict)
                        and is_uuid(message.get("room_id"))
                        and is_uuid(message.get("sender_member_id"))
                        and is_integer(message.get("message_id"), 1, 2**63 - 1)
                    ):
                        raise unavailable()
                    if handling.covers(
                        after, message["room_id"], message["message_id"]
                    ):
                        continue
                    notice = {
                        "event_id": after,
                        "room_id": message["room_id"],
                        "message_id": message["message_id"],
                        "sender_member_id": message["sender_member_id"],
                    }
                    text = message.get("text")
                    preview = clean(text, PREVIEW_LIMIT) if BOARD_TEXT(text) else ""
                    arrived, dispatch_changed = self._notices.recover_mention(
                        scope,
                        notice,
                        preview,
                        epoch,
                        event.get("wake_ambiguous") is True,
                        wake_allowed=self._bindings.wake_allowed(
                            session.identity, notice
                        ),
                    )
                    if arrived:
                        self._notice_output.emit(notice)
                        session.notices_changed.set()
                    if dispatch_changed:
                        session.harness_changed.set()
                if len(events) < limit:
                    if self._sync_generation.get(scope) is generation:
                        self._synced_epochs[scope] = epoch
                    return

    def remember_room(self, scope: str, room: dict) -> None:
        if is_uuid(room.get("room_id")) and ROLE(room.get("name")):
            self._notices.remember_room(scope, room["room_id"], room["name"])

    def remember_members(self, scope: str, members: list) -> None:
        self._notices.remember_members(
            scope,
            [
                member
                for member in members
                if isinstance(member, dict)
                and is_uuid(member.get("member_id"))
                and ROLE(member.get("role_description"))
            ],
        )

    def _require_delivery_transport(self) -> None:
        if self._transport_ready is not None and not self._transport_ready():
            raise unavailable()

    # Desktop Announcements -------------------------------------------------

    async def announce_loop(self, binding: Any, session: DeliverySession) -> None:
        """Show one desktop notice per eligible event, in event order."""
        while True:
            try:
                await session.identity_ready.wait()
                self._notices.abandon_unsettled(self._target(session).scope)
                while session.identity_ready.is_set():
                    target = self._target(session)
                    scope, token = target.scope, target.member_token
                    session.notices_changed.clear()
                    while notice := self._notices.next_pending(scope, epoch=target.binding_epoch):
                        kind = notice.get("kind")
                        if target.member_id is not None:
                            await self._bindings.verify_session_member(session.identity)
                        revision = target.revision
                        title, subtitle, body = await self._describe(
                            token, session, notice
                        )
                        self._bindings.require_session_binding(
                            session.identity, revision
                        )
                        event_id = notice["event_id"]
                        if kind == "dm" and not self._bindings.dm_allowed(target.identity, notice):
                            self._notices.settle(scope, event_id, False, kind=kind)
                            continue
                        self._notices.begin_attempt(scope, event_id, kind=kind)
                        if kind == "dm":
                            shown = await self._notifier.show(title, subtitle, body, dm=True)
                        else:
                            shown = await self._notifier.show(title, subtitle, body)
                        self._notices.settle(scope, event_id, shown, kind=kind)
                    await session.notices_changed.wait()
            except (ClientError, OSError, sqlite3.Error):
                await asyncio.sleep(1)

    async def _describe(self, token: str, session: DeliverySession, notice: dict):
        if notice.get("kind") == "dm":
            role = await self._sender_role(token, session, notice)
            return clean(f"{role} sent you a direct message", TITLE_LIMIT), "", "New direct message"
        role, room = await self._names(token, session, notice)
        title = clean(f"{role} mentioned you", TITLE_LIMIT)
        return title, clean(room, TITLE_LIMIT), notice["preview"] or "New mention"

    async def _names(self, token: str, session: DeliverySession, notice: dict):
        role = await self._sender_role(token, session, notice)
        room_id = notice["room_id"]
        room_name = await self._lookup_room_name(token, session, room_id)
        return role, room_name or f"Room {room_id[:8]}"

    async def _sender_role(self, token: str, session: DeliverySession, notice: dict) -> str:
        target = self._target(session)
        if token != target.member_token:
            raise ClientError(
                "binding_changed", "The session changed during name lookup"
            )
        scope = target.scope
        sender = notice["sender_member_id"]
        role = self._notices.member_role(scope, sender)
        if role is None:
            try:
                async with asyncio.timeout(LOOKUP_TIMEOUT):
                    page = await self._upstream.request(
                        "GET", "/members", token, query={"q": ""}
                    )
                if isinstance(page, dict) and isinstance(page.get("members"), list):
                    self.remember_members(scope, page["members"])
                    role = self._notices.member_role(scope, sender)
            except (ClientError, OSError, OverflowError, TimeoutError):
                pass
        return role or "A teammate"

    async def _lookup_room_name(
        self, token: str, session: DeliverySession, room_id: str
    ):
        target = self._target(session)
        if token != target.member_token:
            raise ClientError(
                "binding_changed", "The session changed during name lookup"
            )
        scope = target.scope
        if name := self._notices.room_name(scope, room_id):
            return name
        async with self._name_locks.setdefault(scope, asyncio.Lock()):
            if name := self._notices.room_name(scope, room_id):
                return name
            loop = asyncio.get_running_loop()
            retry_at = self._room_retries.setdefault(scope, {})
            if retry_at.get(room_id, 0) > loop.time():
                return None
            self._bindings.require_session_binding(session.identity, target.revision)
            revision = target.revision
            detail = None
            with suppress(ClientError, OSError, OverflowError, TimeoutError):
                async with asyncio.timeout(LOOKUP_TIMEOUT):
                    detail = await self._upstream.request(
                        "GET", f"/rooms/{room_id}", token
                    )
            self._bindings.require_session_binding(session.identity, revision)
            if isinstance(detail, dict) and detail.get("room_id") == room_id:
                self.remember_room(scope, detail)
                if name := self._notices.room_name(scope, room_id):
                    return name
            failed_at = loop.time()
            self._room_retries[scope] = {
                room: deadline
                for room, deadline in retry_at.items()
                if deadline > failed_at
            }
            self._room_retries[scope][room_id] = failed_at + ROOM_NAME_RETRY_DELAY
            return None

    # Harness Wake Delivery & Queue Gating ----------------------------------

    def _held(self, scope: str) -> bool:
        return (
            scope in self._held_scopes
            or self._hold_until.get(scope, 0) > time.monotonic()
        )

    def wake_unconfirmed(self, identity: tuple[str, str]) -> bool:
        target = self._bindings.wake_target(identity)
        if target is None or target.lease is None:
            return False
        slot = self._notices.dispatch_slot(target.lease.dispatch_key)
        return (
            slot is not None and slot.unresolved_since is not None
            and slot.phase in ("submitting", "in_flight", "queued")
            and self._clock() - slot.unresolved_since >= WAKE_UNCONFIRMED_SECONDS
        )

    def _keep_dispatch_slot(
        self, dispatch_key: DispatchKey, slot: DispatchSlot, status: str = "ambiguous"
    ) -> bool:
        since = slot.unresolved_since
        if status in ("queued", "in_progress"):
            since = None
        elif since is None:
            since = self._clock()
        if since != slot.unresolved_since:
            self._notices.note_dispatch_wait(dispatch_key, slot, since)
        return True

    async def _wake_attempt(
        self, target: WakeTarget, slot: DispatchSlot, action: str
    ) -> None:
        receipt = await self._upstream.request(
            "POST",
            f"/inbox/{slot.event_id}/wake-attempt",
            target.member_token,
            body={
                "binding_epoch": target.binding_epoch,
                "attempt": slot.attempt,
                "action": action,
            },
        )
        if receipt.get("event_id") != slot.event_id:
            raise unavailable()

    async def _wake_batch_attempt(
        self, target: WakeTarget, slot: DispatchSlot, action: str
    ) -> None:
        coordinates = {"batch_number": slot.attempt, "revision": slot.batch_revision}
        body: dict[str, Any] = {
            "binding_epoch": slot.epoch, **coordinates, "action": action,
        }
        if action == "reserve":
            assert slot.candidate is not None
            body["event_ids"] = list(slot.candidate[0])
        receipt = await self._upstream.request(
            "POST", "/inbox/wake-batch", target.member_token, body=body
        )
        if any(receipt.get(key) != value for key, value in coordinates.items()):
            raise unavailable()

    async def _finish_batch(
        self, target: WakeTarget, slot: DispatchSlot, state: str
    ) -> None:
        assert target.lease is not None
        dispatch_key = target.lease.dispatch_key
        if not self._notices.update_dispatch_slot(dispatch_key, slot, state):
            return
        if (slot.scope, slot.epoch) == (target.scope, target.binding_epoch):
            try:
                await self._wake_batch_attempt(target, slot, "finish")
            except ClientError as exc:
                if exc.code != "not_found":
                    raise
                # An older Server restored from before the feature has no batch to finish.
        self._batch_checks.pop(dispatch_key, None)
        self._notices.clear_dispatch_slot(dispatch_key, slot, state)

    async def _reconcile_batch(
        self, target: WakeTarget, slot: DispatchSlot, *, retract: bool
    ) -> bool:
        assert target.lease is not None
        lease = target.lease
        if slot.phase in ("submitted", "failed", "waiting", "reserving", "unknown"):
            state = "waiting" if slot.phase == "reserving" else slot.phase
            await self._finish_batch(target, slot, state)
            return False
        inspector = getattr(self._drivers.get(lease.kind), "inspect_batch", None)
        if inspector is None:
            return self._keep_dispatch_slot(lease.dispatch_key, slot)
        observation = await inspector(
            lease.address, slot.marker, slot.submission_id, retract=retract
        )
        status, submission_id = observation.status, observation.submission_id
        if status == "retracted":
            await self._finish_batch(target, slot, "waiting")
            return False
        revision = _observed_revision(slot, observation)
        if revision is None:
            # An observer may miss a turn that was just steered. Never release a
            # different submission in the gap between queue and turn reads.
            if slot.phase == "queued":
                self._notices.update_dispatch_slot(lease.dispatch_key, slot, "in_flight")
            return self._keep_dispatch_slot(lease.dispatch_key, slot)
        if revision == "candidate":
            slot = self._notices.confirm_batch(
                lease.dispatch_key, slot, "submitted" if status == "completed" else status,
                submission_id,
            )
            if slot is None:
                return True
        elif status == "queued" and slot.candidate is not None and not slot.candidate_writing:
            # The server reserve may have run, but the harness update could not
            # have started. Keep the fencing revision for the next candidate.
            self._notices.discard_batch_candidate(lease.dispatch_key, slot)
        if status == "completed":
            await self._finish_batch(target, slot, "submitted")
            return False
        if status == "failed_turn" and (slot.scope, slot.epoch) != (
            target.scope, target.binding_epoch
        ):
            await self._finish_batch(target, slot, "waiting")
            return False
        if status == "failed_turn" and slot.confirmed is not None and all(
            self._notices.mention_handled(slot.scope, event) for event in slot.confirmed[0]
        ):
            await self._finish_batch(target, slot, "submitted")
            return False
        phase = "queued" if status == "queued" else "in_flight"
        if slot.phase != phase or (submission_id is not None and slot.submission_id is None):
            self._notices.update_dispatch_slot(lease.dispatch_key, slot, phase, submission_id)
        return self._keep_dispatch_slot(lease.dispatch_key, slot, status)

    async def _finish_slot(
        self, target: WakeTarget, slot: DispatchSlot, state: str
    ) -> None:
        # Persist the known outcome before sending the idempotent release. A
        # restart can retry the receipt without sending the prompt a second time.
        assert target.lease is not None
        dispatch_key = target.lease.dispatch_key
        if not self._notices.update_dispatch_slot(dispatch_key, slot, state):
            return
        if slot.server_tracked and (slot.scope, slot.epoch) == (
            target.scope,
            target.binding_epoch,
        ):
            action = "settle" if state == "submitted" else "retract"
            try:
                await self._wake_attempt(target, slot, action)
            except ClientError as exc:
                if exc.code != "not_found":
                    raise
        self._notices.clear_dispatch_slot(dispatch_key, slot, state)

    async def _inspect_single_slot(self, driver, address: str, slot: DispatchSlot, *, retract: bool) -> str:
        inspector = getattr(driver, "inspect_in_flight", None)
        if inspector is None:
            return "unsupported"
        control_digest = slot.control_digest
        if slot.kind == "control" and slot.submission_id is None and control_digest is None:
            notice = self._notices.legacy_liveness_check(slot.scope, slot.event_id)
            if notice is not None:
                message_id = notice.get("message_id")
                if is_integer(message_id, 1) and f"msg-{message_id} from " in notice["text"]:
                    control_digest = wake_input_digest(wake_text(notice, None))
        return await inspector(
            address, slot.marker, slot.submission_id, retract=retract,
            control_digest=control_digest,
        )

    async def _reconcile_slot(
        self, target: WakeTarget, slot: DispatchSlot, *, retract: bool = False
    ) -> bool:
        """Return whether the physical thread still has an outstanding TeamUp input."""
        if slot.kind == "mention-batch":
            return await self._reconcile_batch(target, slot, retract=retract)
        assert target.lease is not None
        if slot.phase in ("submitted", "failed", "waiting"):
            await self._finish_slot(target, slot, slot.phase)
            return False
        if slot.phase == "reserving":
            # The external write never began. Retraction fences even a delayed
            # original reserve of this number, leaving any newer attempt intact.
            await self._finish_slot(target, slot, "waiting")
            return False
        driver = self._drivers.get(target.lease.kind)
        mention_handled = (
            slot.kind == "mention"
            and self._notices.mention_handled(slot.scope, slot.event_id)
        )
        untracked = slot.submission_id is None
        check_remote_handling = (
            untracked and slot.server_tracked and slot.kind == "mention"
            and slot.scope == target.scope and slot.epoch < target.binding_epoch
        )
        queue_empty = getattr(driver, "untracked_queue_empty", None)
        empty_queue = (
            untracked and (slot.notice_read or mention_handled or check_remote_handling)
            and queue_empty is not None
            and await queue_empty(target.lease.address)
        )
        if empty_queue and mention_handled:
            await self._finish_slot(target, slot, "submitted")
            return False
        status = await self._inspect_single_slot(driver, target.lease.address, slot, retract=retract)
        different_binding = (slot.scope, slot.epoch) != (
            target.scope,
            target.binding_epoch,
        )
        if status == "retracted" or (different_binding and status == "failed_turn"):
            await self._finish_slot(target, slot, "waiting")
            return False
        untracked_observation = untracked and (
            status in ("unsupported", "untracked_empty") or (empty_queue and status == "ambiguous")
        )
        if not mention_handled and check_remote_handling and untracked_observation:
            # A different machine may have handled this ping before the member
            # returned to its original thread. Absence from the readable inbox
            # could also mean that the room or Board changed.
            try:
                receipt = await self._upstream.request(
                    "GET",
                    f"/inbox/{slot.event_id}/completion",
                    target.member_token,
                )
            except (ClientError, OSError):
                return self._keep_dispatch_slot(target.lease.dispatch_key, slot)
            mention_handled = (
                receipt.get("event_id") == slot.event_id
                and receipt.get("handled") is True
            )
            if mention_handled:
                self._record_completion(slot.scope, slot.event_id)
        if status == "completed" or (slot.kind == "dm" and status == "failed_turn") or (
            (slot.notice_read or mention_handled)
            and (status == "failed_turn" or untracked_observation)
        ):
            await self._finish_slot(target, slot, "submitted")
            return False
        return self._keep_dispatch_slot(target.lease.dispatch_key, slot, status)

    async def _settle_in_flight(self, session: DeliverySession) -> bool:
        target = self._bindings.wake_target(session.identity)
        if target is None or target.lease is None:
            return False
        dispatch_key = target.lease.dispatch_key
        if self._notices.dispatch_slot(dispatch_key) is None:
            return False
        async with self._dispatch_locks.setdefault(dispatch_key, asyncio.Lock()):
            slot = self._notices.dispatch_slot(dispatch_key)
            if slot is None:
                return False
            retract = False
            if slot.kind == "dm":
                sender = self._notices.dm_sender(slot.scope, slot.event_id)
                retract = (slot.scope, slot.epoch) != (target.scope, target.binding_epoch) or (
                    not self._bindings.dm_allowed(target.identity, {"kind": "dm", "sender_member_id": sender})
                )
            return await self._reconcile_slot(target, slot, retract=retract)

    async def _submit(
        self,
        target: WakeTarget,
        driver: WakeDriver,
        kind: str,
        event_id: int,
        text: str,
        *,
        permitted: Callable[[], bool],
        server_tracked: bool = False,
        dm_reference: str | None = None,
    ) -> str:
        """Serialize every external work submission against hold, including control prompts."""
        assert target.lease is not None
        lease = target.lease

        def can_write() -> bool:
            return permitted() and self._can_submit(target)

        async with self._dispatch_locks.setdefault(lease.dispatch_key, asyncio.Lock()):
            if not can_write():
                return "waiting"
            if getattr(driver, "delivery_mode", "steer") != "queue":
                self._mark_attempt(target, kind, event_id)
                if kind == "control":
                    self._notices.mark_room_notice_attempted(target.scope, event_id)
                if dm_reference is None:
                    accepted = await driver(lease.address, lease.token, text)
                else:
                    prompt = dm_reference if lease.kind == "antigravity" else text
                    accepted = await driver(lease.address, lease.token, prompt, permitted=can_write)
                    if accepted is False and not can_write():
                        return "waiting"
                return (
                    "unknown"
                    if accepted is None
                    else ("submitted" if accepted else "failed")
                )

            slot = self._notices.begin_dispatch_slot(
                lease.dispatch_key,
                target.scope,
                target.binding_epoch,
                kind,
                event_id,
                server_tracked,
            )
            if slot is None:
                return "busy"
            if server_tracked:
                try:
                    await self._wake_attempt(target, slot, "reserve")
                except ClientError as exc:
                    if exc.code in ("not_found", "wake_in_flight", "binding_changed"):
                        state = "failed" if exc.code == "not_found" else "waiting"
                        self._notices.clear_dispatch_slot(lease.dispatch_key, slot, state)
                        return "busy" if state == "waiting" else state
                    raise
            if not can_write():
                await self._finish_slot(target, slot, "waiting")
                return "waiting"
            control_digest = None
            if kind in ("control", "dm"):
                text += f"\n\n[TeamUp wake reference: {slot.marker}]"
                control_digest = wake_input_digest(text)
            def begin_private_write() -> bool:
                if not can_write() or not self._notices.update_dispatch_slot(
                    lease.dispatch_key, slot, "submitting", control_digest=control_digest,
                ):
                    return False
                self._mark_attempt(target, kind, event_id)
                return True

            tracked = cast(TrackedWakeDriver, driver)
            if dm_reference is None:
                if not begin_private_write():
                    return "waiting"
                result = await tracked.submit_tracked(lease.address, slot.marker, text)
            else:
                def begin_fallback_write() -> bool:
                    # CLI submission has no correlation ID. Persist the conservative
                    # outcome before spawning it, so an interrupted Client never retries it.
                    return can_write() and self._notices.clear_dispatch_slot(
                        lease.dispatch_key, slot, "unknown"
                    )

                result = await tracked.submit_tracked(
                    lease.address, slot.marker, text, permitted=begin_private_write,
                    fallback_text=dm_reference, begin_fallback_write=begin_fallback_write,
                )
            status = result.get("status")
            if status in ("submitted", "unknown_untracked"):
                state = "submitted" if status == "submitted" else "unknown"
                self._notices.clear_dispatch_slot(lease.dispatch_key, slot, state)
                return state
            if status == "untracked_notice" and kind == "catch-up":
                self._notices.clear_dispatch_slot(lease.dispatch_key, slot, "waiting")
                return "skipped"
            if status == "busy" or status == "failed":
                await self._finish_slot(
                    target, slot, "waiting" if status == "busy" else "failed"
                )
                return status
            self._notices.update_dispatch_slot(
                lease.dispatch_key, slot, "in_flight", result.get("submission_id")
            )
            return "in_flight"

    async def _submit_new_batch(
        self, target: WakeTarget, driver: BatchWakeDriver, batch: WakeBatch, notices: list[dict]
    ) -> str:
        assert target.lease is not None
        dispatch_key = target.lease.dispatch_key
        async with self._dispatch_locks.setdefault(dispatch_key, asyncio.Lock()):
            if not self._batch_permitted(target, notices):
                return "waiting"
            slot = self._notices.begin_dispatch_slot(
                dispatch_key, target.scope, target.binding_epoch, "mention-batch",
                batch.event_ids[0], True, (batch.event_ids, batch.digest),
            )
            if slot is None:
                return "busy"
            try:
                await self._wake_batch_attempt(target, slot, "reserve")
            except ClientError as exc:
                if exc.code in ("not_found", "board_ack_required", "forbidden"):
                    self._notices.clear_dispatch_slot(dispatch_key, slot, "waiting")
                    return "fallback"
                if exc.code in ("wake_in_flight", "binding_changed"):
                    self._notices.clear_dispatch_slot(dispatch_key, slot, "waiting")
                    return "busy"
                raise
            if not self._batch_permitted(target, notices):
                await self._finish_batch(target, slot, "waiting")
                return "waiting"
            def start_batch_write() -> bool:
                return self._batch_permitted(target, notices) and self._notices.update_dispatch_slot(
                    dispatch_key, slot, "submitting"
                )

            result = await driver.submit_batch(
                target.lease.address, slot.marker, batch.text,
                permitted=start_batch_write,
            )
            status = result["status"]
            if status in ("busy", "failed", "unsupported"):
                await self._finish_batch(target, slot, "waiting")
                return "fallback" if status == "unsupported" else status
            if status == "in_flight":
                confirmed = self._notices.confirm_batch(
                    dispatch_key, slot, "in_flight", result["submission_id"]
                )
                if confirmed is not None and batch.full:
                    self._notices.seal_batch(dispatch_key, confirmed)
            return "in_flight"

    async def _submit_one_shot_batch(
        self, target: WakeTarget, driver: OneShotBatchWakeDriver, batch: WakeBatch, notices: list[dict]
    ) -> str:
        assert target.lease is not None
        lease = target.lease
        async with self._dispatch_locks.setdefault(lease.dispatch_key, asyncio.Lock()):
            if not self._batch_permitted(target, notices):
                return "waiting"
            slot = self._notices.begin_dispatch_slot(
                lease.dispatch_key, target.scope, target.binding_epoch, "mention-batch",
                batch.event_ids[0], True, (batch.event_ids, batch.digest),
            )
            if slot is None:
                return "busy"
            try:
                await self._wake_batch_attempt(target, slot, "reserve")
            except ClientError as exc:
                if exc.code in ("not_found", "board_ack_required", "forbidden"):
                    self._notices.clear_dispatch_slot(lease.dispatch_key, slot, "waiting")
                    return "fallback"
                if exc.code in ("wake_in_flight", "binding_changed"):
                    self._notices.clear_dispatch_slot(lease.dispatch_key, slot, "waiting")
                    return "busy"
                raise
            fenced = None
            refused = False
            def permitted() -> bool:
                nonlocal fenced, refused
                if not self._batch_permitted(target, notices):
                    refused = True
                    return False
                if fenced is None:
                    fenced = self._notices.mark_one_shot_unknown(lease.dispatch_key, slot)
                return fenced is not None

            if not permitted():
                await self._finish_batch(target, slot, "waiting")
                return "waiting"
            accepted = await driver(lease.address, lease.token, batch.text, permitted=permitted)
            assert fenced is not None
            state = "unknown" if accepted is None else ("submitted" if accepted else "failed")
            if refused:
                state = "waiting" if accepted is False else "unknown"
            await self._finish_batch(target, fenced, state)
            return state

    def _batch_permitted(self, target: WakeTarget, notices: list[dict]) -> bool:
        if self._transport_ready is not None and not self._transport_ready():
            return False
        return self._can_submit(target) and all(
            not self._notices.mention_handled(target.scope, notice["event_id"])
            and self._bindings.wake_allowed(target.identity, notice)
            for notice in notices
        )

    async def _grow_queued_batch(
        self, session: DeliverySession, target: WakeTarget, pending: list[dict]
    ) -> None:
        lease = target.lease
        if lease is None or self._held(target.scope):
            return
        driver = self._drivers.get(lease.kind)
        if driver is None or not getattr(driver, "batch_updates_available", False):
            return
        dispatch_key = lease.dispatch_key
        async with self._dispatch_locks.setdefault(dispatch_key, asyncio.Lock()):
            slot = self._notices.dispatch_slot(dispatch_key)
            if (
                slot is None or slot.kind != "mention-batch" or not slot.submission_id
                or (slot.scope, slot.epoch) != (target.scope, target.binding_epoch)
                or slot.phase != "queued" or slot.confirmed is None
                or slot.candidate is not None or slot.batch_sealed
            ):
                return
            sent = slot.confirmed[0]
            if (
                not pending or pending[0]["event_id"] <= sent[-1]
                or len(sent) == MAX_MENTIONS
            ):
                return
            # Suppress duplicate payload reads on queue polls with the same tail.
            # New arrivals and local policy changes can immediately trigger another check.
            key = (
                slot.marker, slot.batch_revision,
                tuple(notice["event_id"] for notice in pending[:MAX_MENTIONS]),
            )
            previous = self._batch_checks.get(dispatch_key)
            now = time.monotonic()
            if previous is not None and previous[0] == key and now - previous[1] < 8:
                return
            self._batch_checks[dispatch_key] = (key, now)
            prior = self._notices.batch_notices(target.scope, target.binding_epoch, sent)
            if tuple(notice["event_id"] for notice in prior) != sent:
                return
            batch, selected = await self._build_batch(target, session, prior + pending)
            if batch.full and batch.event_ids == sent:
                self._notices.seal_batch(dispatch_key, slot)
                return
            if (
                not batch.can_extend(sent)
                or not self._batch_permitted(target, selected)
            ):
                return
            candidate = self._notices.stage_batch(
                dispatch_key, slot, batch.event_ids, batch.digest
            )
            if candidate is None:
                return
            try:
                await self._wake_batch_attempt(target, candidate, "reserve")
            except ClientError as exc:
                if exc.code not in (
                    "not_found", "board_ack_required", "forbidden",
                    "binding_changed", "wake_in_flight",
                ):
                    raise
                self._notices.discard_batch_candidate(dispatch_key, candidate)
                return
            if not self._batch_permitted(target, selected):
                self._notices.discard_batch_candidate(dispatch_key, candidate)
                return
            def start_update_write() -> bool:
                return self._batch_permitted(target, selected) and self._notices.mark_batch_writing(
                    dispatch_key, candidate
                )

            status = await cast(EditableBatchWakeDriver, driver).update_batch(
                lease.address, slot.marker, slot.submission_id, batch.text,
                permitted=start_update_write,
            )
            if status == "updated":
                confirmed = self._notices.confirm_batch(dispatch_key, candidate, "queued")
                if confirmed is not None and batch.full:
                    self._notices.seal_batch(dispatch_key, confirmed)
            elif status in ("unsupported", "blocked"):
                self._notices.discard_batch_candidate(dispatch_key, candidate)
                if status == "unsupported":
                    self._notices.seal_batch(dispatch_key, candidate)

    def _can_submit(self, target: WakeTarget) -> bool:
        if self._held(target.scope):
            return False
        self._require_delivery_transport()
        current = self._bindings.wake_target(target.identity)
        return current == target and current.wake_connected

    def _mark_attempt(self, target: WakeTarget, kind: str, event_id: int) -> None:
        if kind in ("mention", "dm"):
            self._notices.set_harness_state(
                target.scope, event_id, "submitting", epoch=target.binding_epoch, kind=kind
            )

    async def deliver_loop(self, binding: Any, session: DeliverySession) -> None:
        poll_delay = IN_FLIGHT_POLL_SECONDS
        while True:
            try:
                await session.identity_ready.wait()
                self._notices.abandon_submitting(self._target(session).scope)
                while session.identity_ready.is_set():
                    session.harness_changed.clear()
                    actor = self._target(session)
                    scope, token = actor.scope, actor.member_token
                    if self._held(scope):
                        deadline = self._hold_until.get(scope, 0)
                        remaining = deadline - time.monotonic()
                        if remaining > 0:
                            await asyncio.sleep(remaining)
                        else:
                            await session.harness_changed.wait()
                        continue
                    await self.sync_notifications(session)
                    self._requeue_denied(session, scope, actor.binding_epoch)
                    busy = await self._settle_in_flight(session)
                    pending = self._notices.undecided(scope, epoch=actor.binding_epoch)
                    if busy and pending:
                        await self._grow_queued_batch(session, actor, pending)
                        pending = self._notices.undecided(scope, epoch=actor.binding_epoch)
                    blocked = busy
                    dispatched: tuple[int, ...] = ()
                    for index, notice in enumerate(pending):
                        if notice["event_id"] in dispatched:
                            continue
                        self._bindings.require_session_binding(session.identity)
                        self._require_delivery_transport()
                        target = self._bindings.wake_target(session.identity)
                        if target is None or not target.wake_connected:
                            state = "waiting"
                        elif not self._bindings.wake_allowed(session.identity, notice):
                            state = "not_allowed"
                        elif blocked or target.lease is None:
                            state = "waiting"
                        else:
                            driver = self._drivers.get(target.lease.kind)
                            if getattr(driver, "one_shot_batch_available", False):
                                state, selected_ids = await self._hand_off(
                                    token, session, notice, following=pending[index + 1:]
                                )
                                if selected_ids:
                                    dispatched = selected_ids
                            elif getattr(driver, "batch_tracking_available", False):
                                state, _ = await self._hand_off(
                                    token, session, notice, following=pending[index + 1:]
                                )
                            else:
                                state, _ = await self._hand_off(token, session, notice)
                            if state == "in_flight":
                                slot = self._notices.dispatch_slot(target.lease.dispatch_key)
                                if slot is not None and slot.kind == "mention-batch":
                                    manifest = slot.confirmed or slot.candidate
                                    dispatched = manifest[0] if manifest else ()
                            if state in ("submitted", "in_flight", "failed", "unknown"):
                                self._bindings.record_wake_outcome(
                                    session.identity,
                                    "submitted" if state == "in_flight" else state,
                                )
                        if state in ("in_flight", "busy"):
                            busy = True
                            blocked = True
                            if state == "busy":
                                state = "waiting"
                        elif state == "waiting":
                            blocked = True
                        self._notices.set_harness_state(
                            scope, notice["event_id"], state,
                            epoch=actor.binding_epoch, kind=notice.get("kind"),
                        )
                    if not busy:
                        control_waiting = await self._deliver_room_notices(
                            token, session
                        )
                        catch_up_waiting = await self.deliver_catch_up(token, session)
                        control_waiting = control_waiting or catch_up_waiting
                    else:
                        control_waiting = False
                    current = self._bindings.wake_target(session.identity)
                    lease = current.lease if current is not None else None
                    if lease is not None and (
                        busy or self._notices.dispatch_slot(lease.dispatch_key)
                    ):
                        try:
                            await asyncio.wait_for(
                                session.harness_changed.wait(), poll_delay
                            )
                            poll_delay = IN_FLIGHT_POLL_SECONDS
                        except TimeoutError:
                            poll_delay = min(8, poll_delay * 2)
                    elif control_waiting and lease is not None:
                        with suppress(TimeoutError):
                            await asyncio.wait_for(session.harness_changed.wait(), 5)
                    elif blocked or not pending:
                        await session.harness_changed.wait()
            except (ClientError, OSError, sqlite3.Error):
                await asyncio.sleep(1)

    async def _hand_off(
        self, token: str, session: DeliverySession, notice: dict,
        *, following: list[dict] | None = None,
    ) -> tuple[str, tuple[int, ...] | None]:
        target = self._bindings.wake_target(session.identity)
        if target is None or not target.wake_connected or target.lease is None:
            return "waiting", None
        lease = target.lease
        driver = self._drivers.get(lease.kind)
        if driver is None:
            return "failed", None
        profile = (
            await self._bindings.verify_session_member(session.identity)
            if target.member_id is not None
            or getattr(driver, "delivery_mode", "steer") == "queue"
            else {}
        )
        if (
            target.binding_epoch > 1
            and profile.get("binding_epoch") != target.binding_epoch
        ):
            raise unavailable()
        if self._target(session) != target or target.member_token != token:
            session.harness_changed.set()
            return "waiting", None
        if notice.get("kind") == "dm":
            return await self._hand_off_dm(target, session, driver, notice), None
        one_shot = (following is not None and profile.get("wake_batches") is True
                    and is_integer(profile.get("binding_epoch"), 1)
                    and getattr(driver, "one_shot_batch_available", False))
        if one_shot:
            await asyncio.sleep(ONE_SHOT_COALESCE_SECONDS)
            current = self._notices.undecided(target.scope, epoch=target.binding_epoch)
            if not current or current[0]["event_id"] != notice["event_id"]:
                session.harness_changed.set()
                return "waiting", None
            following = current[1:]
        state, mention = await self._prepare_mention(target, session, notice)
        if mention is None:
            return state, None
        handling_supported = is_integer(profile.get("binding_epoch"), 1)
        if one_shot:
            assert following is not None
            batch, selected = await self._build_batch(
                target, session, [notice, *following], first=mention,
                one_shot=cast(OneShotBatchWakeDriver, driver),
            )
            if len(selected) > 1:
                result = await self._submit_one_shot_batch(
                    target, cast(OneShotBatchWakeDriver, driver), batch, selected,
                )
                if result != "fallback":
                    return result, batch.event_ids if result in ("submitted", "unknown", "failed") else None
        if (
            following is not None and handling_supported and profile.get("wake_batches") is True
            and getattr(driver, "batch_tracking_available", False)
        ):
            batch, selected = await self._build_batch(
                target, session, [notice, *following], first=mention
            )
            state = await self._submit_new_batch(
                target, cast(BatchWakeDriver, driver), batch, selected
            )
            if state != "fallback":
                return state, None
        prompt = wake_prompt(
            notice,
            mention.sender_role,
            mention.room_name,
            {"text": mention.body},
            {"version": mention.board_version, "rules": mention.rules, "protocol": mention.protocol},
            redelivered=mention.redelivered,
            handling_supported=handling_supported,
        )
        state = await self._submit(
            target,
            driver,
            "mention",
            mention.event_id,
            prompt,
            permitted=lambda: self._batch_permitted(target, [notice]),
            server_tracked=handling_supported,
        )
        return state, None

    async def _hand_off_dm(self, target, session, driver, notice) -> str:
        message_id, dm_id = notice["message_id"], notice["dm_id"]
        try:
            role = await self._sender_role(target.member_token, session, notice)
            page = await self._read_for_delivery(
                target, f"/dms/{dm_id}/messages",
                query={"after": message_id - 1, "limit": 1},
            )
        except ClientError as error:
            if error.code == "not_found":
                return "failed"
            if error.code == "binding_changed":
                return "waiting"
            raise

        messages = page.get("messages")
        if not isinstance(messages, list) or len(messages) != 1:
            return "failed"
        message = messages[0]
        if (
            not isinstance(message, dict)
            or message.get("message_id") != message_id
            or message.get("dm_id") != dm_id
            or message.get("sender_member_id") != notice["sender_member_id"]
            or not BOARD_TEXT(message.get("text"))
        ):
            return "failed"

        def permitted():
            return (
                (self._transport_ready is None or self._transport_ready())
                and self._bindings.wake_allowed(target.identity, notice)
            )

        role = clean(role, 200)
        return await self._submit(
            target, driver, "dm", notice["event_id"],
            dm_prompt(notice, role, message["text"]),
            permitted=permitted,
            dm_reference=dm_prompt(notice, role, None),
        )

    async def _build_batch(
        self, target: WakeTarget, session: DeliverySession, notices: list[dict],
        *, first: WakeMention | None = None, one_shot: OneShotBatchWakeDriver | None = None,
    ) -> tuple[WakeBatch, list[dict]]:
        # Read small windows concurrently, then select in original event order.
        builder = BatchBuilder(ordered=one_shot is not None)
        def append(mention: WakeMention) -> bool:
            nonlocal builder
            trial = copy.deepcopy(builder) if one_shot is not None else builder
            if not trial.append(mention):
                return False
            if one_shot is not None:
                assert target.lease is not None
                if not one_shot.batch_fits(target.lease.address, trial.build().text):
                    return False
                builder = trial
            return True
        if first is not None and not append(first):
            return builder.build(), []
        selected = notices[:1] if first is not None else []
        start = len(selected)
        while start < len(notices) and not builder.full:
            window = notices[start:start + 8]
            for index, notice in enumerate(window):
                if notice.get("kind") == "dm":
                    window = window[:index]
                    break
            if not window:
                break
            outcomes = await asyncio.gather(
                *(self._prepare_mention(target, session, notice) for notice in window)
            )
            for notice, (state, mention) in zip(window, outcomes, strict=True):
                if state == "waiting":
                    return builder.build(), selected
                if mention is not None:
                    if not append(mention):
                        return builder.build(), selected
                    selected.append(notice)
                elif state == "not_allowed":
                    self._notices.set_harness_state(
                        target.scope, notice["event_id"], state, epoch=target.binding_epoch
                    )
                    if one_shot is not None:
                        return builder.build(), selected
                elif one_shot is not None:
                    return builder.build(), selected
            start += len(window)
        return builder.build(), selected

    async def _prepare_mention(
        self, target: WakeTarget, session: DeliverySession, notice: dict
    ) -> tuple[str, WakeMention | None]:
        token = target.member_token
        if not self._can_submit(target):
            return "waiting", None
        if not self._bindings.wake_allowed(session.identity, notice):
            return "not_allowed", None
        room = notice["room_id"]
        try:
            role, room_name = await self._names(token, session, notice)
            page = await self._read_for_delivery(
                target,
                f"/rooms/{room}/messages",
                query={
                    "after": notice["message_id"] - 1,
                    "limit": 1,
                    "delivery": "true",
                },
            )
            board = page.get("delivery_board")
            if board is None:
                board = await self._read_for_delivery(target, f"/rooms/{room}/board")
        except ClientError as exc:
            if exc.code == "binding_changed" or not self._can_submit(target):
                return "waiting", None
            if exc.code in (
                "unavailable",
                "not_registered",
                "unauthorized",
                "binding_displaced",
                "binding_unbound",
                "member_identity_changed",
            ):
                # A remote takeover may have committed before its hint reached us.
                # Let the worker verify authority again before deciding this notice.
                raise
            return "failed", None
        except OverflowError:
            return "failed", None
        if not self._can_submit(target):
            return "waiting", None
        self._bindings.require_session_binding(session.identity, target.revision)
        messages = page.get("messages") if isinstance(page, dict) else None
        message = next(
            (
                item
                for item in messages or []
                if isinstance(item, dict)
                and item.get("message_id") == notice["message_id"]
                and BOARD_TEXT(item.get("text"))
            ),
            None,
        )
        if message is None or not (
            isinstance(board, dict)
            and is_integer(board.get("version"), 1)
            and isinstance(board.get("rules"), str)
            and isinstance(board.get("protocol"), str)
        ):
            return "failed", None
        self._require_delivery_transport()
        if self._held(target.scope):
            return "waiting", None
        if not self._bindings.wake_allowed(session.identity, notice):
            return "not_allowed", None
        event_id = notice["event_id"]
        if self._notices.mention_handled(target.scope, event_id):
            return "skipped", None
        return "prepared", WakeMention(
            event_id, notice["message_id"], notice["sender_member_id"], role, room,
            room_name, board["version"], board["rules"], board["protocol"],
            message["text"], int(notice.get("redeliver_count") or 0) > 0,
        )

    async def _deliver_room_notices(self, token: str, session: DeliverySession) -> bool:
        self._bindings.require_session_binding(session.identity)
        target = self._target(session)
        scope = target.scope
        if (
            target.member_token != token
            or self._held(scope)
            or not target.wake_connected
        ):
            return True
        lease = target.lease
        acting_by_room: dict[str, str | None] = {}
        for notice in self._notices.pending_room_notices(scope):
            if self._bindings.wake_target(session.identity) != target or self._held(
                scope
            ):
                return True
            event_id = notice["event_id"]
            room_id = notice["room_id"]
            if not wakes_harness(notice["kind"]):
                self._notices.mark_room_notice_attempted(scope, event_id)
                continue
            wake_scope = {"room_id": room_id, "sender_member_id": None}
            if not self._bindings.wake_allowed(session.identity, wake_scope):
                self._notices.mark_room_notice_attempted(scope, event_id)
                continue
            if lease is None:
                return True
            driver = self._drivers.get(lease.kind)
            if driver is None:
                self._notices.mark_room_notice_attempted(scope, event_id)
                continue
            try:
                if target.member_id is not None:
                    await self._bindings.verify_session_member(session.identity)
                revision = target.revision
                room = await self._read_for_delivery(target, f"/rooms/{room_id}")
            except ClientError as exc:
                if (
                    exc.code != "not_found"
                    or self._bindings.wake_target(session.identity) != target
                ):
                    return True
                self._notices.mark_room_notice_attempted(scope, event_id)
                continue
            except OSError:
                return True
            guarded = notice["kind"] in LEADER_KINDS
            ranking = None
            acting = None
            if guarded:
                try:
                    ranking = await self._read_for_delivery(
                        target, f"/rooms/{room_id}/leadership/candidates"
                    )
                except ClientError as exc:
                    if exc.code not in OBSOLETE_CODES:
                        return True
                except OSError:
                    return True
            if ranking is None and notice["kind"] == "child_lease_due":
                try:
                    if room_id not in acting_by_room:
                        acting_by_room[room_id] = await self._acting_member(
                            target, room_id
                        )
                    acting = acting_by_room[room_id]
                except ClientError as exc:
                    if exc.code not in OBSOLETE_CODES:
                        return True
                except OSError:
                    return True
            self._bindings.require_session_binding(session.identity, revision)
            self._require_delivery_transport()
            refreshed = self._bindings.wake_target(session.identity)
            if refreshed != target:
                return True
            current = (
                room.get("archived_at") is None
                and self._bindings.wake_allowed(session.identity, wake_scope)
                and (
                    "expires_at" not in notice
                    or room.get("expires_at") == notice["expires_at"]
                )
                and (
                    acting == target.member_id
                    if acting is not None
                    else not guarded or leadership_notice_is_current(ranking, notice)
                )
            )
            if current:
                state = await self._submit(
                    refreshed,
                    driver,
                    "control",
                    event_id,
                    wake_text(notice, ranking),
                    permitted=partial(
                        self._bindings.wake_allowed, session.identity, wake_scope
                    ),
                )
                if state in ("waiting", "busy"):
                    return True
                self._bindings.record_wake_outcome(
                    session.identity, "submitted" if state == "in_flight" else state
                )
            self._notices.mark_room_notice_attempted(scope, event_id)
        return False

    async def _read_for_delivery(self, target: WakeTarget, path: str, **kwargs) -> dict:
        if not self._can_submit(target):
            raise ClientError(
                "binding_changed", "The wake target changed during delivery"
            )
        return await self._upstream.request("GET", path, target.member_token, **kwargs)

    async def _acting_member(self, target: WakeTarget, room_id: str) -> str | None:
        page = await self._read_for_delivery(target, "/rooms")
        rooms = page.get("rooms") if isinstance(page, dict) else None
        for summary in rooms if isinstance(rooms, list) else ():
            if isinstance(summary, dict) and summary.get("room_id") == room_id:
                leadership = summary.get("leadership")
                if isinstance(leadership, dict) and is_uuid(
                    leadership.get("acting_member_id")
                ):
                    return leadership["acting_member_id"]
        return None

    def record_catch_up(
        self, session: DeliverySession, catch_up_notice_fn: Callable
    ) -> None:
        target = self._target(session)
        contact = self.contact_for(target.scope)
        pending = contact.pending
        assert pending is not None
        admits = partial(
            self._bindings.catch_up_permitted, session.identity, drivers=self._drivers
        )
        rooms = select_rooms(pending.rooms, admits)
        event_id = max(
            (
                entry.last_event_id
                for room_id, entry in pending.rooms.items()
                if admits(room_id)
            ),
            default=0,
        )
        if not rooms or not event_id:
            contact.pending = None
            return
        names = {
            room_id: self._notices.room_name(target.scope, room_id)
            for room_id, _ in rooms
        }
        notice = catch_up_notice_fn(event_id, pending, rooms, names)
        try:
            recorded = self._notices.record_local_notice(
                target.scope, notice, replaces=pending.replaces
            )
        except sqlite3.Error:
            recorded = False
        if not recorded:
            contact.pending = None
            return
        pending.notice = notice
        self._notice_output.emit(
            {key: val for key, val in notice.items() if key != "text"}
        )
        session.harness_changed.set()

    async def deliver_catch_up(self, token: str, session: DeliverySession) -> bool:
        target = self._target(session)
        contact = self.contact_for(target.scope)
        pending = contact.pending
        if pending is None or pending.notice is None:
            return False
        if self._clock() > pending.deadline:
            contact.pending = None
            return False
        lease = target.lease if target.wake_connected else None
        if lease is None:
            return False
        driver = self._drivers.get(lease.kind)
        if driver is None:
            contact.pending = None
            return False
        if target.member_id is not None:
            await self._bindings.verify_session_member(session.identity)
        self._bindings.require_session_binding(session.identity)
        refreshed = self._bindings.wake_target(session.identity)
        if (
            contact.pending is not pending
            or refreshed is None
            or refreshed.lease is not lease
        ):
            return False
        self._require_delivery_transport()
        notice = pending.notice

        def permitted():
            return self._clock() <= pending.deadline and all(
                self._bindings.wake_allowed(
                    session.identity,
                    {"room_id": row["room_id"], "sender_member_id": None},
                )
                for row in notice["rooms"]
            )

        if not permitted():
            contact.pending = None
            return False
        state = await self._submit(
            refreshed,
            driver,
            "catch-up",
            notice["event_id"],
            notice["text"],
            permitted=permitted,
        )
        if state not in ("busy", "waiting") and contact.pending is pending:
            contact.pending = None
        return state in ("busy", "waiting")
