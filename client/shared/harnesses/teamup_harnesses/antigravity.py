"""Google Antigravity Desktop sidecar adapter."""

import asyncio
import os
import shutil
import subprocess
import sys
from contextlib import suppress
from pathlib import Path

from teamup_client.wake_driver import WakeDriver, is_uuid

ANTIGRAVITY_TIMEOUT = 15
WINDOWS_COMMAND_LINE_LIMIT = 32767


def _is_windows_shell_wrapper(path, platform):
    return platform == "win32" and str(path).lower().endswith((".bat", ".cmd"))


def default_antigravity_command(platform=sys.platform, environ=None):
    env = os.environ if environ is None else environ
    exe = env.get("ANTIGRAVITY_AGENTAPI_EXE")
    if exe and not _is_windows_shell_wrapper(exe, platform) and Path(exe).is_file():
        if Path(exe).name.lower() in {"language_server.exe", "language_server"}:
            return (exe, "agentapi")
        return (exe,)
    if platform == "win32" and env.get("LOCALAPPDATA"):
        bundled_ls = (
            Path(env["LOCALAPPDATA"])
            / "Programs/antigravity/resources/bin/language_server.exe"
        )
        if bundled_ls.is_file():
            return (str(bundled_ls), "agentapi")
    found = shutil.which("agentapi")
    if found and not _is_windows_shell_wrapper(found, platform):
        return (found,)
    if platform != "win32":
        bundled = Path.home() / ".gemini/antigravity/bin/agentapi"
        if bundled.is_file() and os.access(bundled, os.X_OK):
            return (str(bundled),)
    return ()


def _message_argv(command, address, text):
    return (*command, "send-message", "--title=TeamUp mention", address, text)


async def submit_antigravity(command, address, token, text, *, permitted=None):
    """Send one user message into an existing Antigravity Desktop conversation.

    Returns True when agentapi accepted it, False when it failed, and None when
    it timed out and the result is unknown.
    """
    if not command or not is_uuid(address) or _is_windows_shell_wrapper(command[0], sys.platform):
        return False
    extra = (
        {"creationflags": subprocess.CREATE_NO_WINDOW}
        if sys.platform == "win32"
        else {}
    )
    if permitted is not None and not permitted():
        return False
    try:
        process = await asyncio.create_subprocess_exec(
            *_message_argv(command, address, text),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            **extra,
        )
    except (OSError, ValueError):
        return False
    try:
        async with asyncio.timeout(ANTIGRAVITY_TIMEOUT):
            return await process.wait() == 0
    except TimeoutError:
        return None
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()



class AntigravityDriver:
    """One-shot sidecar transport; it cannot observe or edit a submitted turn."""

    def __init__(self, command):
        self.command = tuple(command)

    @property
    def one_shot_batch_available(self):
        return sys.platform == "win32"

    def batch_fits(self, address, text):
        command_line = subprocess.list2cmdline(_message_argv(self.command, address, text))
        return len(command_line.encode("utf-16-le", errors="surrogatepass")) // 2 + 1 <= WINDOWS_COMMAND_LINE_LIMIT

    async def __call__(self, address, token, text, *, permitted=None):
        return await submit_antigravity(self.command, address, token, text, permitted=permitted)


def sidecar_driver(command) -> WakeDriver | None:
    if not command or _is_windows_shell_wrapper(command[0], sys.platform):
        return None
    if not (os.environ.get("ANTIGRAVITY_LS_ADDRESS") and os.environ.get("ANTIGRAVITY_CSRF_TOKEN")):
        return None
    return AntigravityDriver(command)
