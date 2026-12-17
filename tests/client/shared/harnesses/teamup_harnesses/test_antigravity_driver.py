"""Antigravity Desktop wake driver discovery and submission tests."""

import asyncio
import json
import subprocess
import sys

from teamup_harnesses import antigravity, drivers
from teamup_harnesses.antigravity import default_antigravity_command, submit_antigravity

CONV_ID = "856326d7-7d0e-49b4-bf74-91dc565da917"


def test_default_antigravity_command_discovery(tmp_path, monkeypatch):
    monkeypatch.setattr(antigravity.shutil, "which", lambda _: None)
    fake_ls = tmp_path / "Programs" / "antigravity" / "resources" / "bin" / "language_server.exe"
    fake_ls.parent.mkdir(parents=True)
    fake_ls.write_text("stub", encoding="utf-8")

    assert default_antigravity_command(
        platform="win32",
        environ={"ANTIGRAVITY_AGENTAPI_EXE": str(fake_ls)},
    ) == (str(fake_ls), "agentapi")

    direct_agentapi = tmp_path / "agentapi.exe"
    direct_agentapi.write_text("stub", encoding="utf-8")
    assert default_antigravity_command(
        platform="win32",
        environ={"ANTIGRAVITY_AGENTAPI_EXE": str(direct_agentapi)},
    ) == (str(direct_agentapi),)

    batch_shim = tmp_path / "agentapi.bat"
    batch_shim.write_text("@echo off\n", encoding="utf-8")
    assert (
        default_antigravity_command(
            platform="win32",
            environ={"ANTIGRAVITY_AGENTAPI_EXE": str(batch_shim)},
        )
        == ()
    )

    assert default_antigravity_command(
        platform="win32",
        environ={"LOCALAPPDATA": str(tmp_path), "ANTIGRAVITY_AGENTAPI_EXE": str(batch_shim)},
    ) == (str(fake_ls), "agentapi")


def test_submit_antigravity_executes_exact_argv(tmp_path):
    capture = tmp_path / "captured.json"
    script = (
        "import json, sys; "
        f"open({str(capture)!r}, 'w', encoding='utf-8').write(json.dumps(sys.argv[1:]))"
    )

    ok = asyncio.run(
        submit_antigravity((sys.executable, "-c", script), CONV_ID, None, "hello teamup")
    )
    assert ok is True
    assert json.loads(capture.read_text(encoding="utf-8")) == [
        "send-message",
        "--title=TeamUp mention",
        CONV_ID,
        "hello teamup",
    ]

    assert (
        asyncio.run(
            submit_antigravity(
                (sys.executable, "-c", "import sys; sys.exit(0)"), "not-a-uuid", None, "hi"
            )
        )
        is False
    )

    assert (
        asyncio.run(
            submit_antigravity(
                (sys.executable, "-c", "import sys; sys.exit(2)"), CONV_ID, None, "hi"
            )
        )
        is False
    )


def test_antigravity_driver_requires_sidecar_environment(monkeypatch):
    command = ("agentapi",)
    for name in ("ANTIGRAVITY_LS_ADDRESS", "ANTIGRAVITY_CSRF_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    assert "antigravity" not in drivers((), antigravity_command=command)
    monkeypatch.setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:12345")
    assert "antigravity" not in drivers((), antigravity_command=command)
    monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", "test-sidecar-token")
    assert "antigravity" in drivers((), antigravity_command=command)
    assert "antigravity" not in drivers((), antigravity_command=())


def test_antigravity_timeout_is_reported_as_unknown(monkeypatch):
    monkeypatch.setattr(antigravity, "ANTIGRAVITY_TIMEOUT", 0.2)
    command = (sys.executable, "-c", "import time; time.sleep(10)")
    assert asyncio.run(submit_antigravity(command, CONV_ID, None, "hello")) is None


def test_antigravity_sidecar_does_not_advertise_windows_shell_wrappers(monkeypatch):
    monkeypatch.setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:12345")
    monkeypatch.setenv("ANTIGRAVITY_CSRF_TOKEN", "test-sidecar-token")
    monkeypatch.setattr(antigravity.sys, "platform", "win32")
    assert "antigravity" not in drivers((), antigravity_command=("agentapi.cmd",))


def test_one_shot_batch_capability_is_windows_only(monkeypatch):
    driver = antigravity.AntigravityDriver(("agentapi",))
    monkeypatch.setattr(antigravity.sys, "platform", "win32")
    assert driver.one_shot_batch_available is True
    monkeypatch.setattr(antigravity.sys, "platform", "linux")
    assert driver.one_shot_batch_available is False


def test_batch_fits_counts_complete_escaped_windows_argv_in_utf16(monkeypatch):
    driver = antigravity.AntigravityDriver(("C:/路径/agentapi.exe", "quoted argument"))
    text = '你好😀 "quoted" \\\\ tail'
    argv = [*driver.command, "send-message", "--title=TeamUp mention", CONV_ID, text]
    units = len(subprocess.list2cmdline(argv).encode("utf-16-le")) // 2 + 1
    monkeypatch.setattr(antigravity, "WINDOWS_COMMAND_LINE_LIMIT", units)
    assert driver.batch_fits(CONV_ID, text)
    monkeypatch.setattr(antigravity, "WINDOWS_COMMAND_LINE_LIMIT", units - 1)
    assert not driver.batch_fits(CONV_ID, text)
    assert not antigravity.AntigravityDriver(("x" * 32767,)).batch_fits(CONV_ID, "text")


def test_driver_propagates_permission_and_outcomes(tmp_path):
    capture = tmp_path / "submitted"
    command = (sys.executable, "-c", f"open({str(capture)!r}, 'w').write('called')")
    driver = antigravity.AntigravityDriver(command)
    assert asyncio.run(driver(CONV_ID, None, "消息", permitted=lambda: False)) is False
    assert not capture.exists()
    assert asyncio.run(driver(CONV_ID, None, "消息", permitted=lambda: True)) is True
    assert capture.read_text() == "called"


def test_batch_budget_matches_real_subprocess_argv(monkeypatch, tmp_path):
    capture = tmp_path / "argv.json"
    script = "import json,sys;open(sys.argv[1],'w',encoding='utf-8').write(json.dumps(sys.argv[2:],ensure_ascii=False))"
    driver = antigravity.AntigravityDriver((sys.executable, "-c", script, str(capture)))
    text = '中文 😀 "escaped" \\path\\'
    launch = asyncio.create_subprocess_exec
    observed = []

    async def record(*args, **kwargs):
        observed.append(args)
        return await launch(*args, **kwargs)

    monkeypatch.setattr(antigravity.asyncio, "create_subprocess_exec", record)
    assert asyncio.run(driver(CONV_ID, None, text)) is True
    [argv] = observed
    assert json.loads(capture.read_text(encoding="utf-8")) == list(argv[len(driver.command):])
    units = len(subprocess.list2cmdline(argv).encode("utf-16-le")) // 2 + 1
    monkeypatch.setattr(antigravity, "WINDOWS_COMMAND_LINE_LIMIT", units)
    assert driver.batch_fits(CONV_ID, text)
    monkeypatch.setattr(antigravity, "WINDOWS_COMMAND_LINE_LIMIT", units - 1)
    assert not driver.batch_fits(CONV_ID, text)
