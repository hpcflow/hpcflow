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


_PROBE = """\
import importlib.metadata
import json
from pathlib import Path
import platform
import re
import sys

distributions = sorted(
    (
        {"name": item.name, "version": item.version}
        for item in importlib.metadata.distributions()
    ),
    key=lambda item: (item["name"].casefold(), item["version"], item["name"]),
)
versions = {
    re.sub(r"[-_.]+", "-", item["name"]).casefold(): item["version"]
    for item in distributions
}
application = re.sub(r"[-_.]+", "-", __APP_DIST__).casefold()
Path(__OUTPUT__).write_text(json.dumps({
    "python_executable": sys.executable,
    "python_version": platform.python_version(),
    "hpcflow_version": versions.get("hpcflow"),
    "application_version": versions.get(application),
    "distributions": distributions,
}), encoding="utf-8", newline="\\n")
"""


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
            returncode, stderr = run_environment_probe(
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
        identity = sha256(
            json.dumps(env_info, sort_keys=True).encode("utf-8")
        ).hexdigest()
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
