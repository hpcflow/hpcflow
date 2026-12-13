"""Local checks that exercise configured Python execution environments."""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
from typing import TYPE_CHECKING

import psutil

from hpcflow import __version__ as engine_version
from hpcflow.sdk.submission.shells import get_shell

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment


class PythonEnvironmentCheckError(RuntimeError):
    """A configured environment could not execute the Python import probe."""


@dataclass(frozen=True)
class PythonEnvironmentCheck:
    environment: str
    source: str | None
    shell: str
    python_executable: str
    python_version: str
    application_version: str | None
    application_path: str | None
    hpcflow_version: str | None
    imports: tuple[str, ...]


def _quote(value: str, shell: str) -> str:
    return shlex.quote(value) if shell == "bash" else "'" + value.replace("'", "''") + "'"


def _run(
    command: list[str], directory: Path, environment: dict[str, str], timeout: float
) -> tuple[int, str]:
    with subprocess.Popen(
        command,
        cwd=directory,
        env=environment,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    ) as process:
        try:
            _, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            # Terminate the probe as well as its shell before deleting temporary files.
            try:
                descendants = psutil.Process(process.pid).children(recursive=True)
            except psutil.NoSuchProcess:
                descendants = []
            for child in reversed(descendants):
                try:
                    child.kill()
                except psutil.NoSuchProcess:
                    pass
            process.kill()
            process.communicate()
            raise PythonEnvironmentCheckError(
                f"Python environment check timed out after {timeout:g} seconds. "
                "Check the environment's setup commands or increase --timeout."
            ) from None
        assert process.returncode is not None
        return process.returncode, stderr


def check_python_environment(
    app: BaseApp,
    name: str = "python_env",
    *,
    specifiers: Mapping[str, str] | None = None,
    shell: str | None = None,
    modules: Sequence[str] = (),
    timeout: float = 30,
    environment: Environment | None = None,
    require_application: bool = True,
    expected_editable_sources: Mapping[str, str] | None = None,
) -> PythonEnvironmentCheck:
    """Run a serial Python probe through an execution environment on this machine.

    Executes the environment's configured setup commands and python_script
    executable. No workflow is submitted and no configuration is saved.
    This checks local execution, not batch-node or solver availability.
    ``environment`` can supply an unregistered candidate for provisioning checks;
    otherwise select a saved definition by name and specifiers.
    Set ``require_application=False`` for generic Python roles that only need
    an interpreter and the specified imports. ``expected_editable_sources`` checks
    that requested development packages are editable installations from those roots,
    including their imported module locations and submitting application versions.
    """
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("The check timeout must be a positive finite number.")
    for module in modules:
        if not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", module):
            raise ValueError(f"Invalid Python module name: {module!r}")
    if environment is None:
        environment = app.envs.get(name=name, **(specifiers or {}))
    try:
        executable = environment.executables.get(label="python_script")
    except ValueError as exc:
        raise PythonEnvironmentCheckError(
            f"Environment {name!r} needs a 'python_script' executable. "
            f"Run '{app.package_name} env setup python' for local Python setup."
        ) from exc
    instances = [
        instance
        for instance in executable.filter_instances(num_cores=1)
        if instance.parallel_mode is None
    ]
    if len(instances) != 1:
        raise PythonEnvironmentCheckError(
            f"Environment {name!r} must select exactly one serial, single-core "
            "'python_script' executable instance."
        )
    shell_name = shell or app.config.default_shell
    if shell_name not in {"bash", "powershell"}:
        raise ValueError(
            "Python environment checks support local Bash and PowerShell only."
        )
    shell_settings = app.config.shells.get(shell_name)
    shell_config = shell_settings["defaults"] if shell_settings is not None else {}
    shell_interface = get_shell(shell_name, **shell_config)
    process_environment = os.environ.copy()
    for key in environment.secrets:
        process_environment[key] = str(app.get_secret(key))

    with tempfile.TemporaryDirectory(prefix="hpcflow-env-check-") as temporary:
        directory = Path(temporary)
        probe = directory / "probe.py"
        result_file = directory / "result.json"
        # Write a result file so activation messages cannot corrupt the response.
        application_probe = ""
        if require_application:
            application_probe = (
                f"    package = importlib.import_module({app.package_name!r})\n"
                f"    importlib.import_module({app.module!r})\n"
                "    import hpcflow\n"
                "    result.update(application_version=package.__version__, application_path=package.__file__, hpcflow_version=hpcflow.__version__)\n"
                f"    if package.__version__ != {app.version!r}:\n"
                f"        raise RuntimeError('Application version mismatch: expected {app.version}, got ' + package.__version__)\n"
                f"    if hpcflow.__version__ != {engine_version!r}:\n"
                f"        raise RuntimeError('hpcflow version mismatch: expected {engine_version}, got ' + hpcflow.__version__)\n"
            )
        editable_probe = (
            f"    for package_name, source in {dict(expected_editable_sources or {})!r}.items():\n"
            "        expected = Path(source).resolve()\n"
            "        direct = json.loads(metadata.distribution(package_name).read_text('direct_url.json') or '{}')\n"
            "        url = urlsplit(direct.get('url', ''))\n"
            "        actual = Path(url2pathname(('//' + url.netloc if url.netloc else '') + url.path)).resolve()\n"
            "        if not direct.get('dir_info', {}).get('editable') or url.scheme != 'file' or actual != expected:\n"
            "            raise RuntimeError(f'{package_name} is not installed editable from {expected}')\n"
            "        canonical = lambda value: re.sub(r'[-_.]+', '-', value).lower()\n"
            "        modules = [module for module, distributions in metadata.packages_distributions().items() if canonical(package_name) in [canonical(dist) for dist in distributions]]\n"
            "        fallback = package_name.replace('-', '_')\n"
            "        if not modules and importlib.util.find_spec(fallback) is not None: modules = [fallback]\n"
            f"        versions = {{'hpcflow': {engine_version!r}, {app.package_name.replace('_', '-')!r}: {app.version!r}}}\n"
            "        for module_name in modules:\n"
            "            module = importlib.import_module(module_name)\n"
            "            location = getattr(module, '__file__', None)\n"
            "            locations = [location] if location else list(getattr(module, '__path__', []))\n"
            "            if not locations or not any(Path(item).resolve().is_relative_to(expected) for item in locations):\n"
            "                raise RuntimeError(f'{package_name} imports from {locations}, outside {expected}')\n"
            "            if canonical(package_name) in versions and getattr(module, '__version__', None) != versions[canonical(package_name)]:\n"
            "                raise RuntimeError(f'Editable {package_name} version mismatch: expected {versions[canonical(package_name)]}, found {getattr(module, \"__version__\", None)}')\n"
        )
        probe.write_text(
            "import importlib, importlib.util, json, platform, re, sys\nfrom pathlib import Path\n"
            "from importlib import metadata\nfrom urllib.parse import urlsplit\nfrom urllib.request import url2pathname\n"
            "result = {'ok': False, 'application_version': None, 'application_path': None, 'hpcflow_version': None}\ntry:\n"
            "    result.update(python_executable=sys.executable, python_version=platform.python_version())\n"
            + application_probe
            + editable_probe
            + f"    for module in {list(modules)!r}: importlib.import_module(module)\n"
            "    result['ok'] = True\n"
            "except Exception as error:\n"
            "    result['error'] = type(error).__name__ + ': ' + str(error)\n"
            f"Path({str(result_file)!r}).write_text(json.dumps(result), encoding='utf-8')\n"
            "sys.exit(0 if result['ok'] else 1)\n",
            encoding="utf-8",
        )
        command = instances[0].command
        replacements = {
            "script_path": str(probe),
            "script_dir": str(directory),
            "script_name": probe.name,
            "script_name_no_ext": probe.stem,
        }
        if "<<script_path>>" not in command:
            raise PythonEnvironmentCheckError(
                "The python_script command must contain <<script_path>>."
            )
        for key, value in replacements.items():
            token = f"<<{key}>>"
            quoted = _quote(value, shell_name)
            command = command.replace('"' + token + '"', quoted).replace(
                "'" + token + "'", quoted
            )
            command = command.replace(token, quoted)
        command = command.replace("<<args>>", "")
        for key, value in environment.specifiers.items():
            command = command.replace(f"<<env:{key}>>", str(value))
        if "<<" in command:
            raise PythonEnvironmentCheckError(
                "Unresolved placeholders in the python_script command."
            )
        if shell_name == "bash":
            contents = (
                "set -e\n" + "\n".join(environment.setup or ()) + "\n" + command + "\n"
            )
            suffix = ".sh"
        else:
            guard = "\nif ($LASTEXITCODE) { exit $LASTEXITCODE }\n"
            contents = "$ErrorActionPreference = 'Stop'\n$LASTEXITCODE = 0\n"
            contents += (
                guard.join(environment.setup or ())
                + guard
                + command
                + "\nexit $LASTEXITCODE\n"
            )
            suffix = ".ps1"
        launcher = directory / ("check" + suffix)
        launcher.write_text(contents, encoding="utf-8")
        try:
            returncode, stderr = _run(
                shell_interface.get_command_file_launch_command(str(launcher)),
                directory,
                process_environment,
                timeout,
            )
        except OSError as exc:
            raise PythonEnvironmentCheckError(
                f"Could not start shell {shell_name!r}: {exc}. Check shells.{shell_name}.defaults."
            ) from exc
        if result_file.is_file():
            result = json.loads(result_file.read_text(encoding="utf-8"))
        else:
            result = {
                "ok": False,
                "error": "The configured shell or Python command failed before the probe completed.",
            }
        if returncode != 0 or not result.get("ok"):
            detail = result.get("error", f"Exit code {returncode}")
            # Include useful shell errors, redacting configured secret values.
            if not result_file.exists() and stderr.strip():
                detail += "\n" + stderr.strip()[-2000:]
            for key in environment.secrets:
                value = process_environment[key]
                if value:
                    detail = detail.replace(value, "[redacted]")
            raise PythonEnvironmentCheckError(
                f"Python environment {name!r} failed: {detail}\n"
                f"Inspect it with '{app.package_name} env show --name {name}'."
            )
        return PythonEnvironmentCheck(
            environment=name,
            source=str(environment.source_file) if environment.source_file else None,
            shell=shell_name,
            imports=tuple(modules),
            **{
                key: result[key]
                for key in (
                    "python_executable",
                    "python_version",
                    "application_version",
                    "application_path",
                    "hpcflow_version",
                )
            },
        )
