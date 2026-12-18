"""Capture Python package inventories on the host executing a jobscript."""

from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import shlex
import subprocess
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from hpcflow.sdk.core.errors import SecretNotFoundError
from hpcflow.sdk.environment_checks import DEFAULT_PYTHON_CHECK_TIMEOUT
from hpcflow.sdk.persistence.utils import atomic_write
from hpcflow.sdk.utils.envs import environment_shell_script, run_environment_probe

if TYPE_CHECKING:
    from typing import Any

    from hpcflow.sdk.core.environment import Environment
    from hpcflow.sdk.submission.jobscript import Jobscript


_PROBE = r"""
from functools import cache
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
from urllib.parse import urlsplit
from urllib.request import url2pathname


def git_commit_id(value):
    if isinstance(value, str) and re.fullmatch(
        r"[0-9a-f]{40}(?:[0-9a-f]{24})?", value, re.IGNORECASE
    ):
        return value.lower()
    return None


def local_source_path(value):
    if not isinstance(value, str):
        return None
    try:
        url = urlsplit(value)
        if url.scheme != "file" or url.netloc.lower() not in ("", "localhost"):
            return None
        pathname = url2pathname(url.path)
    except (OSError, ValueError):
        return None
    if "\0" in pathname or pathname.startswith(("//", "\\")):
        return None
    path = Path(pathname)
    return path if path.is_absolute() else None


@cache
def checkout_git_state(path):
    if path is None:
        return None, None
    git = shutil.which("git")
    if git is None:
        return None, None
    # Inspect the checkout from the installation metadata, not a Git context
    # inherited from the job. Do not override Git's ownership checks.
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.upper().startswith("GIT_")
    }
    env.update(GIT_OPTIONAL_LOCKS="0", GIT_NO_LAZY_FETCH="1")
    try:
        process = subprocess.run(
            [
                git, "-c", "core.fsmonitor=false", "-C", str(path), "status",
                "--porcelain=v2", "--branch", "--no-ahead-behind",
                "--untracked-files=normal",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None, None
    if process.returncode:
        return None, None
    commit = None
    for line in process.stdout.splitlines():
        if line.startswith(b"# branch.oid "):
            commit = git_commit_id(
                line.removeprefix(b"# branch.oid ").decode("ascii", errors="replace")
            )
        elif not line.startswith(b"# "):
            return commit, True
    return commit, False


def distribution_record(item):
    record = {"name": item.name, "version": item.version}
    try:
        text = item.read_text("direct_url.json")
        if text is None:
            return record
        origin = json.loads(text)
    except (OSError, ValueError):
        origin = None
    if not isinstance(origin, dict):
        record["provenance"] = {"type": "unknown", "reason": "invalid_direct_url"}
        return record

    directory = origin.get("dir_info")
    vcs = origin.get("vcs_info")
    if isinstance(directory, dict) and directory.get("editable") is True:
        commit, dirty = checkout_git_state(local_source_path(origin.get("url")))
        record["provenance"] = {
            "type": "editable", "commit_id": commit, "dirty": dirty
        }
    elif isinstance(vcs, dict) and vcs.get("vcs") == "git":
        record["provenance"] = {
            "type": "git", "commit_id": git_commit_id(vcs.get("commit_id"))
        }
    return record


distributions = sorted(
    (distribution_record(item) for item in importlib.metadata.distributions()),
    key=lambda item: (
        item["name"].casefold(), item["version"], item["name"],
        json.dumps(item.get("provenance"), sort_keys=True),
    ),
)
versions = {
    re.sub(r"[-_.]+", "-", item["name"]).casefold(): item["version"]
    for item in distributions
}
application = re.sub(r"[-_.]+", "-", __APP_DIST__).casefold()
Path(__OUTPUT__).write_text(json.dumps({
    "python_executable": sys.executable,
    "python_version": platform.python_version(),
    "marker_environment": {
        "implementation_name": sys.implementation.name,
        "implementation_version": platform.python_version(),
        "os_name": os.name,
        "platform_machine": platform.machine(),
        "platform_python_implementation": platform.python_implementation(),
        "platform_release": platform.release(),
        "platform_system": platform.system(),
        "platform_version": platform.version(),
        "python_full_version": platform.python_version(),
        "python_version": ".".join(platform.python_version().split(".")[:2]),
        "sys_platform": sys.platform,
    },
    "hpcflow_version": versions.get("hpcflow"),
    "application_version": versions.get(application),
    "distributions": distributions,
}), encoding="utf-8", newline="\n")
"""


def environment_identity(environment: Environment) -> str:
    """Key under which a jobscript's observation of this environment is stored."""
    env_info = {"name": environment.name, "specifiers": environment.specifiers}
    return sha256(json.dumps(env_info, sort_keys=True).encode("utf-8")).hexdigest()


class _InventoryProbeError(RuntimeError):
    """The configured environment could not produce an inventory."""


def _probe(
    jobscript: Jobscript, environment: Environment, command: str
) -> dict[str, Any]:
    app = jobscript.workflow._app
    shell = jobscript.shell
    powershell = jobscript.shell_name == "powershell"
    shell_name = "powershell" if powershell else "bash"
    secrets = {key: str(app.get_secret(key)) for key in environment.secrets}
    with TemporaryDirectory(
        prefix="probe-", dir=jobscript.submission.environment_versions_path
    ) as temporary:
        directory = Path(temporary)
        result_path = directory / "result.json"
        probe_path = directory / "probe.py"
        probe_path.write_text(
            _PROBE.replace("__APP_DIST__", repr(app.package_name)).replace(
                "__OUTPUT__", repr(shell.prepare_JS_path(result_path))
            ),
            encoding="utf-8",
            newline="\n",
        )
        script_path = shell.prepare_JS_path(probe_path)
        quoted = (
            "'" + script_path.replace("'", "''") + "'"
            if powershell
            else shlex.quote(script_path)
        )
        token = "<<script_path>>"
        if token in command:
            command = (
                command.replace(f'"{token}"', quoted)
                .replace(f"'{token}'", quoted)
                .replace(token, quoted)
            )
        else:
            command = f"{command} {quoted}"
        command = command.replace("<<args>>", "").strip()

        launcher = directory / ("run" + shell.JS_EXT)
        launcher.write_text(
            environment_shell_script(shell_name, environment.setup or (), command),
            encoding="utf-8-sig" if powershell else "utf-8",
            newline="\n",
        )
        timeout = DEFAULT_PYTHON_CHECK_TIMEOUT
        try:
            returncode, _, stderr = run_environment_probe(
                shell.get_command_file_launch_command(str(launcher)),
                jobscript.workflow.path,
                {**os.environ, **secrets},
                timeout,
            )
        except subprocess.TimeoutExpired:
            raise _InventoryProbeError(
                f"Python inventory probe timed out after {timeout:g} seconds."
            ) from None
        if returncode:
            detail = stderr.strip()
            for value in secrets.values():
                if value:
                    detail = detail.replace(value, "[redacted]")
            raise _InventoryProbeError(
                detail[-2000:] or f"Python inventory probe exited with {returncode}."
            )
        try:
            inventory = json.loads(result_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise _InventoryProbeError(
                "Python probe did not write a valid inventory."
            ) from exc
        if not isinstance(inventory, dict) or not isinstance(
            inventory.get("distributions"), list
        ):
            raise _InventoryProbeError("Python probe did not write a valid inventory.")
        return inventory


def record_python_environments(jobscript: Jobscript) -> None:
    """Probe each eligible environment and persist the observations for this jobscript."""
    submission = jobscript.submission
    if not submission.record_environment_versions:
        return
    store = jobscript.workflow._store
    num_cores = jobscript.resources.num_cores
    observations: dict[str, dict[str, Any]] = {}
    with store.cached_load():
        specs = dict.fromkeys(run.env_spec_hashable for run in jobscript.all_EARs)
    for keys, values in specs:
        environment = submission.environments.get(**dict(zip(keys, values)))
        if "python_script" not in environment.executables.list_attrs():
            continue
        executable = environment.executables.get("python_script")
        instances = executable.filter_instances(num_cores=num_cores)
        if not instances:
            continue
        env_info = {"name": environment.name, "specifiers": environment.specifiers}
        identity = environment_identity(environment)
        if identity in observations:
            continue
        observation = {**env_info, "captured_at": datetime.now(timezone.utc).isoformat()}
        try:
            inventory = _probe(jobscript, environment, instances[0].command)
        except (OSError, _InventoryProbeError, SecretNotFoundError) as exc:
            observation.update(status="unavailable", error=str(exc))
        else:
            data = json.dumps(inventory, sort_keys=True, separators=(",", ":")).encode()
            fingerprint = sha256(data).hexdigest()
            record_path = submission.environment_versions_path / f"{fingerprint}.json"
            if not record_path.exists():
                atomic_write(record_path, data + b"\n")
            observation.update(status="captured", fingerprint=fingerprint)
        observations[identity] = observation

    if observations:
        with store.cached_load():
            store.set_jobscript_metadata(
                sub_idx=submission.index,
                js_idx=jobscript.index,
                runtime_environment_versions=observations,
            )
