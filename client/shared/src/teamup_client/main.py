"""Composition and command-line entry points for TeamUp Client."""

import argparse
import asyncio
import json
import os
import re
import secrets
import signal
import sqlite3
import stat
import sys
import time
from contextlib import (
    AsyncExitStack,
    ExitStack,
    asynccontextmanager,
    nullcontext,
    suppress,
)
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory

from teamup_core import Collaboration, CollaborationError
from teamup_harnesses import drivers
from teamup_harnesses.antigravity import default_antigravity_command
from teamup_harnesses.codex import default_codex_command
from teamup_harnesses.dsh import default_dsh_state
from teamup_harnesses.kimi import default_kimi_state
from teamup_harnesses.zcode import default_zcode_state

from . import _designated, _headless_renewal
from ._authority_projection import Projection
from ._authority_upstream import LocalAuthorityUpstream
from ._bindings import BindingManager
from ._config import (
    ClientConfig,
    ConfigError,
    append_install,
    canonical_profile_path,
    create_managed_profile,
    locked_config,
    managed_profile,
    owner_key,
    read_config,
    read_locked_profile,
    write_dsh_pin,
)
from ._connection import Connection, SSHProvider, SSHSettings, TransportError
from ._console import desktop_console, serve_console
from ._console_cache import open_console_cache
from ._console_data import ConsoleReader
from ._coordinator import Coordinator
from ._daemon import handle
from ._delivery import DeliveryManager
from ._desktop import DesktopNotifier, default_command, default_dm_command
from ._inbox import InboxWatcher
from ._local import LocalError, listen
from ._login import login, sign_in_profile
from ._notice_output import NoticeOutput
from ._notices import open_store
from ._protocol import is_string, is_uuid
from ._provider_process import run_json_command, run_slack_command
from ._room_commands import RoomCommands
from ._room_store import open_room_store
from ._room_sync import RoomSync
from ._session_hook import authorize_antigravity, register_session
from ._session_lifecycle import SessionLifecycle
from ._upstream import WorkspaceRenewal, connect, console_account_owner
from .chat import ADAPTERS
from .communication import HistoryRoom, ProviderError
from .ipc import ClientError, call
from .providers.native import NativeInbox, NativeSender, NativeWatcher


def build_coordinator(
    config, upstream, notices, notice_output, notifier, drivers, *,
    signed_in_console=False, open_console=None, transport_ready=None, clock=time.time,
    dsh_connect=None, dsh_state_reader=None,
):
    bindings = BindingManager(
        config, upstream, notices, notifier, drivers, signed_in_console=signed_in_console,
        dsh_connect=dsh_connect,
        dsh_state_reader=dsh_state_reader,
    )
    delivery = DeliveryManager(
        bindings, upstream, notices, notice_output, notifier, drivers,
        transport_ready=transport_ready, clock=clock,
    )
    inbox = InboxWatcher(delivery, notices, notice_output, notifier, clock)
    lifecycle = SessionLifecycle(bindings, upstream, notices)
    coordinator = Coordinator(
        bindings, delivery, inbox, lifecycle, upstream, notices, open_console=open_console,
        sender=NativeSender, watcher=partial(NativeWatcher, upstream), inbox_reader=NativeInbox,
    )
    bindings.set_lifecycle_callbacks(
        start_session=coordinator.start_session, stop_session=coordinator.stop_session,
        invalidate_binding=coordinator.invalidate_binding, invalidate_rooms=coordinator.invalidate_rooms,
        pre_unbind=delivery.prepare_unbind, sync_retirement=lifecycle.sync_retirement,
    )
    bindings.subscribe_transitions(delivery.on_binding_transition)
    return coordinator


def _dsh_connect_hook(path, socket_path, *, explicit_only=False):
    """The one in-process writer of the DSH pin, used when a DSH session connects."""

    def hook():
        try:
            config, data, contents = read_locked_profile(path, socket_path)
        except ConfigError:
            # A transient read failure keeps the last known value.
            return False, None
        if config.dsh_state is not None:
            if config.dsh_state == "" and config.dsh_state_pinned is not None:
                write_dsh_pin(path, data, contents, pinned=None, migrated=True)
            return True, config.dsh_state
        # A fixture may have changed since startup. Never discover a host
        # endpoint if its required explicit state field has disappeared.
        if explicit_only:
            return False, None
        resolved = default_dsh_state()
        if resolved and resolved != config.dsh_state_pinned:
            write_dsh_pin(path, data, contents, pinned=resolved, migrated=True)
        return True, None

    return hook


def _dsh_state_reader(path):
    """Read the profile's explicit dsh_state for binding status.

    Uses the documented lock-free load, so no wake_readiness call takes the
    profile endpoint lock or contends with the connect writer.
    """

    def read():
        return read_config(path).dsh_state

    return read


def _migrate_dsh_pin(path, config, data, contents):
    """Resolve and pin the DSH state path once, and record that it never repeats."""
    if (
        config.dsh_state is not None
        or config.dsh_state_pinned is not None
        or config.dsh_pin_migrated
    ):
        return config
    resolved = default_dsh_state()
    write_dsh_pin(path, data, contents, pinned=resolved or None, migrated=True)
    return read_config(path)


async def _activate_client(
    runtime, config, open_desktop, *, signed_in_console=False, transport_ready=None,
    renewal_secret: str | None = None, headless_secret: str | None = None, upstream=None,
    profile_path=None, fixture_only=False,
):
    async with AsyncExitStack() as startup:
        if upstream is None:
            upstream = await startup.enter_async_context(connect(config, transport_ready=transport_ready))
        if headless_secret is not None and config.account_token is not None:
            await startup.enter_async_context(_headless_renewal.renewing(
                WorkspaceRenewal(upstream, config.account_token, headless_secret, required=True)
            ))
        notices = startup.enter_context(open_store(config.socket_path))
        room_store = startup.enter_context(open_room_store(config.socket_path))
        command = config.notify_command
        notifier = (
            DesktopNotifier(default_command(), dm_command=default_dm_command())
            if command is None else DesktopNotifier(command)
        )
        codex = config.codex_command
        kimi = config.kimi_state
        antigravity = config.antigravity_command
        dsh = config.dsh_state if config.dsh_state is not None else config.dsh_state_pinned

        async def open_console(profile):
            return await open_desktop(profile, reader, remember_scope=config.remember_scope)

        coordinator = build_coordinator(
            config,
            upstream,
            notices,
            NoticeOutput(),
            notifier,
            drivers(
                default_codex_command() if codex is None else codex,
                default_kimi_state() if kimi is None else kimi,
                default_antigravity_command() if antigravity is None else antigravity,
                dsh or "",
                codex_queue_tracking=config.codex_queue_tracking,
                codex_homes=config.codex_homes,
                zcode_state=default_zcode_state() if config.zcode_state is None else config.zcode_state,
            ),
            signed_in_console=signed_in_console,
            open_console=open_console,
            transport_ready=transport_ready,
            dsh_connect=(
                _dsh_connect_hook(profile_path, config.socket_path, explicit_only=fixture_only)
                if profile_path is not None
                else None
            ),
            dsh_state_reader=(
                _dsh_state_reader(profile_path) if profile_path is not None else None
            ),
        )
        startup.push_async_callback(coordinator.delivery.close)
        room_sync = RoomSync(
            room_store, coordinator.confirmed_binding, coordinator.binding_current,
        )
        coordinator.set_room_invalidator(room_sync.invalidate)
        coordinator.set_room_commands(
            RoomCommands(room_store, upstream.request, coordinator.binding_current)
        )
        await coordinator.verify_console_bindings()
        renewal = (
            WorkspaceRenewal(upstream, config.account_token, renewal_secret)
            if config.account_token is not None and renewal_secret is not None else None
        )
        def version_scope() -> tuple[str | None, str | None]:
            # Read the active profile on every call so a profile switch changes the scope.
            profile = coordinator.bindings.server_profile
            return profile, room_sync.current_generation(profile)

        reader = ConsoleReader(
            coordinator.console_sessions, upstream.request, coordinator, room_sync=room_sync,
            launcher_warning=coordinator.bindings.launcher_warning,
            wake_unconfirmed=coordinator.console_wake_unconfirmed,
            renew_account=renewal.check if renewal is not None else None,
            version_scope=version_scope,
            # The explicit private-path source behind binding_status.secure_private.
            secure_private=coordinator.console_secure_private,
        )
        await startup.enter_async_context(
            listen(config.socket_path, partial(handle, coordinator=coordinator))
        )
        await startup.enter_async_context(coordinator.watching_inboxes())
        runtime.push_async_exit(startup.pop_all())
        return reader


@dataclass(repr=False)
class DesignatedClient:
    config: ClientConfig
    core: Collaboration
    projection: Projection
    room_id: str
    db_path: Path
    reader: ConsoleReader
    console_url: str
    owner: str


async def _designated_transport(resources, name, fields):
    run = {"slack": run_slack_command, "feishu": partial(run_json_command, "lark-cli")}
    return await ADAPTERS[name].connect_room(resources, fields, run[name])


@asynccontextmanager
async def _projector(root, transport, clock=None, *, verify=True):
    async with AsyncExitStack() as resources:
        installation = resources.enter_context(_designated.locked_installation(root, clock=clock))
        profile = installation.profile
        fields = profile["fields"]
        if transport is None:
            transport = await _designated_transport(resources, profile["provider"], fields)
        if verify:
            await transport.authorize()
            if transport.author_id != profile["author_id"]:
                raise ProviderError("pin_mismatch")
        projection = Projection(
            installation.core, transport, root, room_id=profile["room_id"],
            projection_id=profile["projection_id"],
            group_id=fields["room"], deployment=profile["deployment"], epoch=profile["epoch"],
            writer=profile["writer"], author_id=profile["author_id"], token=profile["projection_token"],
        )
        resources.callback(projection.close)
        yield installation, projection


@asynccontextmanager
async def designated_client(
    root: Path, *, transport: HistoryRoom | None = None, clock=None, notify_command=None,
    fixture_profile: Path | None = None,
):
    """Activate the same authenticated Client pipeline with an in-process authority."""
    fixture = None
    if fixture_profile is not None:
        if transport is None:
            raise ConfigError("A fixture profile requires an injected transport")
        fixture = read_config(fixture_profile)
        if fixture.dsh_state is None:
            raise ConfigError("An explicit fixture dsh_state is required")
        if fixture.dsh_state and not Path(fixture.dsh_state).resolve().is_relative_to(
            fixture_profile.resolve().parent
        ):
            raise ConfigError("Fixture state must stay inside the fixture directory")
    async with _projector(root, transport, clock) as (installation, projection):
        secret = secrets.token_urlsafe(32)
        config = installation.config(notify_command, renewal_secret=secret)
        if fixture is not None:
            config = replace(
                config, dsh_state=fixture.dsh_state,
                dsh_state_pinned=fixture.dsh_state_pinned,
                dsh_pin_migrated=fixture.dsh_pin_migrated,
                codex_command=(), kimi_state="", antigravity_command=(), zcode_state="",
            )
        key = owner_key(config)
        upstream = LocalAuthorityUpstream(
            installation.core, secure_private=config.secure_private, projection=projection,
        )
        await upstream.start_reconciliation()
        async with AsyncExitStack() as resources:
            resources.push_async_callback(upstream.close)
            desktop = await resources.enter_async_context(desktop_console(str(root)))
            reader = await _activate_client(
                resources, config, desktop, upstream=upstream, headless_secret=secret,
                profile_path=fixture_profile, fixture_only=fixture is not None,
            )
            url = await resources.enter_async_context(serve_console(reader))
            resources.enter_context(_designated.owner_grant(root, key))
            yield DesignatedClient(
                config, installation.core, projection, projection.room_id,
                root / "authority.sqlite3", reader, url, key,
            )


async def _run_designated(args):
    if args.command == "designated-init":
        fields = _designated.read_private(args.fields)
        if not fields.keys() <= {"room", "workspace", "profile", "credential"} or not all(
            isinstance(v, str) for v in fields.values()
        ):
            raise ConfigError("Invalid designated provider settings")
        if args.root.exists():
            raise ConfigError("Choose a new authority directory")
        async with AsyncExitStack() as resources:
            transport = await _designated_transport(resources, args.provider, fields)
            await transport.authorize()
            if transport.author_id != args.author_id:
                raise ProviderError("pin_mismatch")
        _designated.provision(
            args.root, provider=args.provider, fields=fields,
            author_id=args.author_id, auto_approve=args.auto_approve,
            secure_private=not args.disable_private,
        )
        print(args.root / "agent.json")
    elif args.command == "designated-serve":
        async with designated_client(args.root) as active:
            print(active.console_url, flush=True)
            await asyncio.Event().wait()
    else:
        async with _projector(args.root, None, verify=False) as (_, projection):
            if args.command == "designated-status":
                result = projection.status()
                if args.audit_after is not None:
                    result["audit"] = projection.audit(after=args.audit_after)
            elif args.command == "designated-abandon":
                result = projection.abandon(args.message_id)
            else:
                result = await projection.flush()
            print(json.dumps(result))


async def _serve(path, *, console=False, desktop=False, ssh_provider=None, allow_stop_for_update=False):
    stop = asyncio.Event()
    updating = False

    def finish_update():
        nonlocal updating
        updating = True
        stop.set()

    loop = asyncio.get_running_loop()
    previous_signals = {}
    if sys.platform == "win32":
        def _request_stop(_signum, _frame):
            loop.call_soon_threadsafe(stop.set)

        for sig in (signal.SIGINT, signal.SIGTERM):
            with suppress(OSError, ValueError):
                previous_signals[sig] = signal.getsignal(sig)
                signal.signal(sig, _request_stop)
    else:
        loop.add_signal_handler(signal.SIGTERM, stop.set)
    try:
        path = canonical_profile_path(path)
        with ExitStack() as profile_lock:
            config, data, contents = profile_lock.enter_context(
                locked_config(path, remove_stale_socket=True)
            )
            config = _migrate_dsh_pin(path, config, data, contents)
            async with AsyncExitStack() as runtime, desktop_console(str(path)) as open_desktop:
                connection = None
                if config.managed_ssh is not None:
                    if not console or ssh_provider is None or not ssh_provider.is_absolute():
                        raise ConfigError("Open TeamUp.app to start this managed SSH profile")
                    transport = SSHProvider(ssh_provider, config.server_socket, config.managed_ssh)
                    connection = await runtime.enter_async_context(Connection(
                        config.socket_path.with_name(config.socket_path.name + ".connection.intent"), transport,
                    ))
                transport_ready = connection.available if connection is not None else None
                activation = await runtime.enter_async_context(AsyncExitStack())
                offline_cache = (
                    runtime.enter_context(open_console_cache(config.socket_path))
                    if desktop and config.enrollment_key is None and config.remember_scope is not None
                    else None
                )
                if offline_cache is not None:
                    offline_cache.bind_profile(config.account_token)

                async def verify_saved_account():
                    async with connect(config, transport_ready=transport_ready) as upstream:
                        await console_account_owner(
                            upstream.request, config.account_token, include_session_status=True,
                        )

                async def sign_in(username, password, remember_scope):
                    profile = read_locked_profile(path, config.socket_path)
                    if remember_scope is not None and profile[0].remember_scope != remember_scope:
                        raise ConfigError("Server transport changed before sign-in")
                    if connection is not None and profile[0].remember_scope != config.remember_scope:
                        raise ConfigError("Server transport changed before sign-in")
                    async with connect(profile[0], transport_ready=transport_ready) as upstream:
                        if offline_cache is not None:
                            async with AsyncExitStack() as replacement:
                                reader = owner = renewal_secret = None

                                async def authenticate(username, password):
                                    nonlocal renewal_secret
                                    if profile[0].remember_scope is None:
                                        return await upstream.login(username, password)
                                    token, renewal_secret = await upstream.login_workspace(username, password)
                                    return token

                                async def prepare(updated):
                                    nonlocal reader, owner
                                    owner = await console_account_owner(
                                        upstream.request, updated.account_token, include_session_status=True,
                                    )
                                    await activation.aclose()
                                    reader = await _activate_client(
                                        replacement, updated, open_desktop, signed_in_console=True,
                                        transport_ready=transport_ready, renewal_secret=renewal_secret,
                                        profile_path=path,
                                    )

                                updated = await sign_in_profile(
                                    path, profile, authenticate, username, password, prepare=prepare,
                                )
                                activation.push_async_exit(replacement.pop_all())
                                return reader, updated.remember_scope, updated.account_token, owner
                        updated = await sign_in_profile(path, profile, upstream.login, username, password)
                    await activation.aclose()
                    reader = await _activate_client(
                        activation, updated, open_desktop, signed_in_console=True,
                        transport_ready=transport_ready, profile_path=path,
                    )
                    return reader, updated.remember_scope

                needs_login = console and config.enrollment_key is None
                reader = None if needs_login else await _activate_client(
                    activation, config, open_desktop, transport_ready=transport_ready,
                    headless_secret=None if console else _headless_renewal.load_secret(path, config),
                    profile_path=path,
                )
                if desktop:
                    endpoint = await open_desktop(
                        str(path), reader, sign_in=sign_in if needs_login else None,
                        remember_scope=config.remember_scope, offline_cache=offline_cache,
                        verify_saved_account=verify_saved_account if config.account_token else None,
                        managed_connection=connection,
                        finish_update=finish_update if allow_stop_for_update else None,
                    )
                    print(endpoint, flush=True)
                    await stop.wait()
                    if updating:
                        # Endpoint disappearance acknowledges cleanup and lock release.
                        await runtime.aclose()
                        profile_lock.close()
                    return
                viewer = (
                    serve_console(
                        reader,
                        sign_in=sign_in if needs_login else None,
                        remember_scope=config.remember_scope,
                        port=config.console_port,
                    )
                    if console
                    else nullcontext()
                )
                async with viewer as console_url:
                    if console_url:
                        print(console_url, flush=True)
                    await stop.wait()
    finally:
        if sys.platform == "win32":
            for sig, handler in previous_signals.items():
                with suppress(OSError, ValueError):
                    signal.signal(sig, handler)
        else:
            loop.remove_signal_handler(signal.SIGTERM)


async def _setup_managed_connection(path, provider, host, port):
    if sys.platform == "win32" or not provider.is_absolute():
        raise ConfigError("Managed SSH requires the macOS desktop provider")
    if os.path.lexists(path):
        raise ConfigError("The selected TeamUp profile already exists")
    data = managed_profile(path, host, port)
    settings = SSHSettings.parse(data["managed_ssh"])
    try:
        with TemporaryDirectory(prefix="teamup-setup-", dir="/tmp") as directory:
            transport = SSHProvider(provider, Path(directory) / "server.sock", settings)
            async with transport.open():
                pass
    except TransportError as error:
        print(json.dumps({"state": "setup_required", "intent": "disconnected", "error": error.code}))
        return 0
    create_managed_profile(path, host, port)
    return 0


async def _console_endpoint(path):
    mode = os.fstat(sys.stdout.fileno()).st_mode
    if not (stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode)):
        raise ConfigError("The Console endpoint must be sent over a private pipe")
    path = canonical_profile_path(path)
    config = read_config(path)
    key = owner_key(config)
    if key is None:
        raise ConfigError("Console attachment requires a Client owner credential")
    try:
        result = await call(config.socket_path, key, "console_open", {"profile": str(path)})
    except ClientError as error:
        if error.code == "invalid_request" and error.message == "Invalid owner method or parameters":
            return 3  # Older Clients reject the unknown owner method.
        raise
    endpoint = result.get("endpoint")
    if not isinstance(endpoint, str):
        raise ClientError("unavailable", "The running Client did not return a Console endpoint")
    print(endpoint, flush=True)
    return 0


async def _owner(args):
    if args.config.is_dir():
        socket_path, key = _designated.owner_endpoint(args.config)
    else:
        config = read_config(args.config)
        socket_path, key = config.socket_path, owner_key(config)
    if key is None:
        raise ConfigError("Owner commands need account_token or enrollment_key")
    if args.command == "wake":
        method, params = (
            "set_wake",
            {
                "harness_instance_id": args.harness_instance_id,
                "session_key": args.session_key,
                "rooms": args.rooms,
                "senders": args.senders,
            },
        )
    elif args.command == "dm-wake":
        method, params = "set_dm_wake", {
            "harness_instance_id": args.harness_instance_id,
            "session_key": args.session_key,
            "senders": args.senders,
        }
        if args.all_senders:
            params["all_senders"] = True
    elif args.decision is None:
        method, params = "sessions", {}
    else:
        if args.session_key is None:
            raise ConfigError("Name the harness instance and session")
        params = {
            "harness_instance_id": args.harness_instance_id,
            "session_key": args.session_key,
        }
        if args.decision == "leave":
            if not is_uuid(args.room_id):
                raise ConfigError("Name the room to leave using its UUID")
            method = "leave_session_room"
            params["room_id"] = args.room_id
        elif args.decision == "bind":
            if not is_uuid(args.member_id):
                raise ConfigError("Name the member to bind using its UUID")
            method = "bind_session"
            params.update(member_id=args.member_id, force=args.force, connect_wake=not args.no_wake,
                          owner_override=args.force_cooldown)
        elif args.decision == "release":
            method = "release_session"
            params["owner_override"] = args.force_cooldown
        elif args.decision == "retire":
            method = "retire_session"
        else:
            method = "decide_session"
            params["state"] = {"approve": "approved", "reject": "rejected"}[args.decision]
    return await call(socket_path, key, method, params)


async def _manage_member(args):
    config = read_config(args.config)
    if config.account_token is None:
        raise ConfigError("Run teamup-client login to manage members")
    if not is_uuid(args.member_id):
        raise ConfigError("Member ID must be a UUID")
    path = f"/members/{args.member_id}"
    async with connect(config) as upstream:
        if args.action == "retire":
            return await upstream.request(
                "POST", f"{path}/retire", config.account_token, member_auth=False
            )
        if args.action == "room-responsibility":
            if not is_uuid(args.room_id) or not re.fullmatch(r"[0-9a-f]{32}", args.membership_id):
                raise ConfigError("Provide the room UUID and its current membership ID")
            return await upstream.request(
                "PATCH",
                f"/rooms/{args.room_id}/members/{args.member_id}/responsibility",
                config.account_token,
                body={"membership_id": args.membership_id, "description": args.description},
                member_auth=False,
            )
        return await upstream.request(
            "PATCH",
            path,
            config.account_token,
            body={"role_description": args.role_description},
            member_auth=False,
        )


def main(argv=None):
    parser = argparse.ArgumentParser(prog="teamup-client")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--config", required=True, type=Path)
    serve.add_argument(
        "--console", action="store_true", help="Start the local console with interactive sign-in"
    )
    serve.add_argument("--desktop-console", action="store_true", help=argparse.SUPPRESS)
    serve.add_argument("--ssh-provider", type=Path, help=argparse.SUPPRESS)
    serve.add_argument("--allow-stop-for-update", action="store_true", help=argparse.SUPPRESS)
    setup = commands.add_parser("connection-setup")
    setup.add_argument("--config", required=True, type=Path)
    setup.add_argument("--ssh-provider", required=True, type=Path)
    setup.add_argument("--host", required=True)
    setup.add_argument("--remote-port", required=True, type=int)
    console_endpoint = commands.add_parser("console-endpoint")
    console_endpoint.add_argument("--config", required=True, type=Path)
    sign_in = commands.add_parser("login")
    sign_in.add_argument("--config", required=True, type=Path)
    sign_in.add_argument("--username", required=True)
    sign_in.add_argument(
        "--renewable", action="store_true",
        help="Keep the account session active while serving headlessly on a verified transport",
    )
    members = commands.add_parser(
        "members", help="Manage members owned by your account"
    )
    members.add_argument("--config", required=True, type=Path)
    member_actions = members.add_subparsers(dest="action", required=True)
    rename = member_actions.add_parser(
        "rename", help="Update a member's role description"
    )
    rename.add_argument("member_id")
    rename.add_argument("role_description")
    responsibility = member_actions.add_parser(
        "room-responsibility", help="Set a member's responsibility for one room"
    )
    responsibility.add_argument("member_id")
    responsibility.add_argument("room_id")
    responsibility.add_argument("membership_id")
    setting = responsibility.add_mutually_exclusive_group(required=True)
    setting.add_argument("--description")
    setting.add_argument("--clear", dest="description", action="store_const", const=None)
    retire = member_actions.add_parser("retire", help="Permanently retire a member")
    retire.add_argument("member_id")
    commands.add_parser("init-binding")
    install = commands.add_parser(
        "init-install",
        help="Generate a key that identifies sessions within a harness install",
    )
    install.add_argument("harness_instance_id")
    install.add_argument(
        "--config", type=Path,
        help="Append to this private profile while the Client is stopped (macOS and Linux)",
    )
    authorize = commands.add_parser("antigravity-authorize", help="Authorize one native PreToolUse request")
    authorize.add_argument("--config", required=True, type=Path)
    authorize.add_argument("--install", required=True)
    authorize.add_argument("--workspace", required=True, type=Path)
    authorize.add_argument("--server-name", required=True)
    for name in ("codex", "claude", "antigravity"):
        hook = commands.add_parser(
            f"{name}-hook", help=f"Register a local {name.capitalize()} session"
        )
        hook.add_argument("--config", required=True, type=Path)
        hook.add_argument("--install", required=True)
        hook.add_argument("--workspace", type=Path, help="Absolute collaboration workspace")
    session_options = argparse.ArgumentParser(add_help=False)
    session_options.add_argument("--config", type=Path, default=argparse.SUPPRESS, help="Required Client configuration")
    sessions = commands.add_parser(
        "sessions", parents=[session_options], help="List and manage agent sessions",
    )
    decisions = sessions.add_subparsers(dest="decision")
    for decision in ("approve", "reject", "leave", "retire", "release", "bind"):
        action = decisions.add_parser(decision, parents=[session_options])
        action.add_argument("harness_instance_id")
        action.add_argument("session_key")
        if decision == "leave":
            action.add_argument("room_id")
        if decision == "bind":
            action.add_argument("member_id")
            action.add_argument("--force", action="store_true", help="Take over an occupied member")
            action.add_argument("--no-wake", action="store_true", help="Leave automatic wakes paused")
        if decision in {"release", "bind"}:
            action.add_argument("--force-cooldown", action="store_true", help="Override the member cooldown")
    wake = commands.add_parser(
        "wake", help="Allow mentions to start turns in one session"
    )
    wake.add_argument("--config", required=True, type=Path)
    wake.add_argument("harness_instance_id")
    wake.add_argument("session_key")
    wake.add_argument("--room", action="append", default=[], dest="rooms")
    wake.add_argument("--sender", action="append", default=[], dest="senders")
    dm_wake = commands.add_parser(
        "dm-wake", help="Replace the senders allowed to trigger DM delivery",
    )
    dm_wake.add_argument("--config", required=True, type=Path)
    dm_wake.add_argument("harness_instance_id")
    dm_wake.add_argument("session_key")
    dm_policy = dm_wake.add_mutually_exclusive_group()
    dm_policy.add_argument("--sender", action="append", default=[], dest="senders")
    dm_policy.add_argument(
        "--all-senders", action="store_true",
        help="Allow every authenticated DM sender to wake this member, including after handoff",
    )
    notifications = commands.add_parser("notifications")
    notifications.add_argument("--after", type=int)
    notifications.add_argument("--limit", type=int)
    for operation in ("init", "serve", "status", "flush", "abandon"):
        authority = commands.add_parser(f"designated-{operation}")
        authority.add_argument("--root", required=True, type=Path)
        if operation == "init":
            authority.add_argument("--provider", required=True, choices=tuple(ADAPTERS))
            authority.add_argument("--fields", required=True, type=Path)
            authority.add_argument("--author-id", required=True)
            authority.add_argument("--auto-approve", action="store_true")
            authority.add_argument("--disable-private", action="store_true")
        elif operation == "status":
            authority.add_argument("--audit-after", type=int)
        elif operation == "abandon":
            authority.add_argument("--message-id", type=int, required=True)
    args = parser.parse_args(argv)
    if args.command == "sessions" and not hasattr(args, "config"):
        sessions.error("the following arguments are required: --config")

    try:
        if args.command.startswith("designated-"):
            try:
                asyncio.run(_run_designated(args))
            except (ProviderError, CollaborationError) as exc:
                raise ConfigError(f"Designated Client failed ({exc.code})") from None
            except (ValueError, TypeError, KeyError):
                raise ConfigError("Invalid designated settings or action") from None
            except KeyboardInterrupt:
                return 0
        elif args.command == "init-binding":
            print(
                json.dumps(
                    {
                        "binding_key": secrets.token_urlsafe(32),
                        "member_token": secrets.token_urlsafe(32),
                        "harness_instance_id": "edit-harness-instance-id",
                        "session_key": "edit-session-key",
                    },
                    indent=2,
                )
            )
        elif args.command == "init-install":
            if not is_string(args.harness_instance_id, 128):
                raise ConfigError(
                    "The harness instance ID must contain 1–128 characters"
                )
            snippet = {
                "binding_key": secrets.token_urlsafe(32),
                "harness_instance_id": args.harness_instance_id,
            }
            if args.config is not None:
                append_install(args.config, snippet)
            print(json.dumps(snippet, indent=2))
        elif args.command == "antigravity-authorize":
            print(json.dumps(asyncio.run(authorize_antigravity(
                args.config, args.install, args.server_name, args.workspace, sys.stdin.buffer
            ))))
        elif args.command in ("codex-hook", "claude-hook", "antigravity-hook"):
            kind = {
                "codex-hook": "codex",
                "claude-hook": "claude-code",
                "antigravity-hook": "antigravity",
            }[args.command]
            asyncio.run(
                register_session(
                    args.config, args.install, sys.stdin.buffer,
                    kind=kind, workspace=args.workspace,
                )
            )
        elif args.command in ("sessions", "wake", "dm-wake"):
            print(json.dumps(asyncio.run(_owner(args)), ensure_ascii=False, indent=2))
        elif args.command == "members":
            updated = asyncio.run(_manage_member(args))
            print(json.dumps(updated, ensure_ascii=False, indent=2))
        elif args.command == "serve":
            with suppress(KeyboardInterrupt):
                asyncio.run(_serve(
                    args.config,
                    console=args.console or args.desktop_console,
                    desktop=args.desktop_console,
                    ssh_provider=args.ssh_provider,
                    allow_stop_for_update=args.allow_stop_for_update,
                ))
        elif args.command == "connection-setup":
            return asyncio.run(_setup_managed_connection(
                args.config, args.ssh_provider, args.host, args.remote_port,
            ))
        elif args.command == "console-endpoint":
            return asyncio.run(_console_endpoint(args.config))
        elif args.command == "login":
            login(args.config, args.username, renewable=args.renewable)
            print("TeamUp login saved.")
        else:
            socket_path = os.getenv("TEAMUP_SOCKET")
            binding_key = os.getenv("TEAMUP_BINDING_KEY")
            if not socket_path or not binding_key:
                raise ConfigError("Set TEAMUP_SOCKET and TEAMUP_BINDING_KEY")
            params = {
                key: value
                for key, value in {"after": args.after, "limit": args.limit}.items()
                if value is not None
            }
            result = asyncio.run(
                call(socket_path, binding_key, "notifications", params)
            )
            print(json.dumps(result, ensure_ascii=False))
    except (ConfigError, LocalError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    except ClientError as exc:
        print(
            json.dumps({"error": {"code": exc.code, "message": exc.message}}),
            file=sys.stderr,
        )
        return 1
    except (OSError, sqlite3.Error):
        print(
            "Could not access the Client socket or local storage",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
