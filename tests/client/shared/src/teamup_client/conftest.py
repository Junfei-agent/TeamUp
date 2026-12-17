import csv
import io
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest


def _acl(path, operation):
    # Get-Acl inspects effective inherited ACEs, without changing production ACLs.
    if operation == "create":
        output = subprocess.check_output(["whoami", "/user", "/fo", "csv", "/nh"], text=True)
        sid = next(csv.reader(io.StringIO(output)))[1]
        subprocess.run(["icacls", str(path), "/inheritance:r", "/grant:r", f"*{sid}:(OI)(CI)F"], check=True)
        remove = [f"*{entry}" for entry in ("S-1-5-18", "S-1-5-32-544", "S-1-3-4") if entry != sid]
        if remove:
            subprocess.run(["icacls", str(path), "/remove:g", *remove], check=True)
        return
    script = r"""
$ErrorActionPreference = "Stop"
$path = $env:TEAMUP_TEST_ACL_PATH
$op = $env:TEAMUP_TEST_ACL_OP
$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent()
$sid = $identity.User
$owner = $identity.Owner
$acl = Get-Acl -LiteralPath $path
$rules = @($acl.GetAccessRules($true, $true, [System.Security.Principal.SecurityIdentifier]))
if ($acl.GetOwner([System.Security.Principal.SecurityIdentifier]).Value -ne $owner.Value -or $rules.Count -ne 1 -or $rules[0].IdentityReference.Value -ne $sid.Value -or $rules[0].AccessControlType -ne 'Allow' -or ($rules[0].FileSystemRights -band [System.Security.AccessControl.FileSystemRights]::FullControl) -ne [System.Security.AccessControl.FileSystemRights]::FullControl) { exit 1 }
if ($op -eq 'inherited' -and -not $rules[0].IsInherited) { exit 2 }
"""
    env = {**os.environ, "TEAMUP_TEST_ACL_PATH": str(path), "TEAMUP_TEST_ACL_OP": operation}
    executable = shutil.which("pwsh") or shutil.which("powershell.exe")
    assert executable, "PowerShell is required for Windows ACL checks"
    subprocess.run([executable, "-NoProfile", "-NonInteractive", "-Command", script], check=True, env=env)


@pytest.fixture
def private_test_dir(tmp_path):
    path = tmp_path / "private"
    path.mkdir(mode=0o777 if sys.platform == "win32" else 0o700)
    if sys.platform == "win32":
        _acl(path, "create")
        _acl(path, "check")
    return path


@pytest.fixture
def assert_inherited_private_acl():
    def check(path):
        if sys.platform == "win32":
            _acl(path, "inherited")
    return check


@pytest.fixture
def short_socket_dir(tmp_path):
    """Keep POSIX socket paths below platform limits; preserve pytest's Windows temp root."""
    if sys.platform == "win32":
        yield tmp_path
    else:
        with tempfile.TemporaryDirectory(prefix="tu-sock-", dir="/tmp") as directory:
            yield Path(directory)
