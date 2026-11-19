"""Tool discovery shared by the M1 environment check and bare benchmark."""

import os
import shutil
import subprocess
import sys


def probe_version(command, *, env=None):
    try:
        result = subprocess.run(command, env=env, capture_output=True, text=True, errors="replace", timeout=10)
    except (OSError, subprocess.TimeoutExpired):
        return "unavailable"
    lines = (result.stdout.strip() or result.stderr.strip()).splitlines()
    return lines[0] if result.returncode == 0 and lines else "unavailable"


def pytest_environment():
    env = {key: value for key, value in os.environ.items() if not key.startswith("PYTEST_")}
    env["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"
    return env


def find_pytest(env):
    command = [sys.executable, "-m", "pytest"]
    version = probe_version([*command, "--version"], env=env)
    if version != "unavailable":
        return command, version
    executable = shutil.which("pytest", path=env.get("PATH"))
    if executable is not None:
        command = [os.path.abspath(executable)]
        version = probe_version([*command, "--version"], env=env)
        if version != "unavailable":
            return command, version
    return None, "unavailable"
