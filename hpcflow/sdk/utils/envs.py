"""Utilities used in app environment management."""

from __future__ import annotations

from collections.abc import Mapping
import os
from contextlib import ExitStack
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from typing import TYPE_CHECKING

import psutil

from hpcflow.sdk.submission.shells import get_shell

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Literal

    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment, Executable


def norm_env_setup(setup: str | list[str] | None = None) -> list[str]:
    """Normalise the Environment `setup` argument."""
    if setup is None:
        return []
    if isinstance(setup, str):
        return [setup]
    return setup


def get_env_py_exe(shell: Literal["bash", "powershell"]) -> str:
    """Get the Python executable invocation command for the specified shell."""
    return {
        "bash": shlex.quote(sys.executable),
        "powershell": "& '" + sys.executable.replace("'", "''") + "'",
    }[shell]


def get_python_executables(
    app: BaseApp, command: str, *, include_repl: bool = True
) -> list[Executable]:
    """Describe Python entry points, allowing scripts in any positive core allocation."""
    commands = [("python_script", command + ' "<<script_path>>" <<args>>')]
    if include_repl:
        commands.append(("repl", command))
    return [
        app.Executable(
            label=label,
            instances=[
                app.ExecutableInstance(
                    command=invocation,
                    num_cores={"start": 1, "stop": None} if label == "python_script" else 1,
                    parallel_mode=None,
                )
            ],
        )
        for label, invocation in commands
    ]


def environment_shell_script(shell: str, setup: Sequence[str], command: str) -> str:
    """Run a command only after successful setup, preserving its exit status."""
    if shell == "bash":
        return "\n".join(("set -e", *setup, command, ""))
    if shell == "powershell":
        guard = "if ($LASTEXITCODE) { exit $LASTEXITCODE }"
        return "\n".join(
            (
                "$ErrorActionPreference = 'Stop'",
                "$LASTEXITCODE = 0",
                *(line for step in setup for line in (step, guard)),
                command,
                "exit $LASTEXITCODE",
                "",
            )
        )
    raise ValueError("Environment setup supports local Bash and PowerShell only.")


def run_environment_probe(
    command: list[str],
    directory: str | Path,
    environment: dict[str, str],
    timeout: float,
    *,
    capture_stdout: bool = False,
) -> tuple[int, str, str]:
    """Run an environment probe with a deadline and capture its output."""
    with ExitStack() as stack:
        stderr = stack.enter_context(tempfile.TemporaryFile())
        stdout_file = (
            stack.enter_context(tempfile.TemporaryFile()) if capture_stdout else None
        )
        process = stack.enter_context(
            subprocess.Popen(
                command,
                cwd=directory,
                env=environment,
                stdin=subprocess.DEVNULL,
                stdout=stdout_file if stdout_file is not None else subprocess.DEVNULL,
                stderr=stderr,
            )
        )
        try:
            returncode = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                descendants = psutil.Process(process.pid).children(recursive=True)
            except psutil.NoSuchProcess:
                descendants = []
            process.kill()
            for child in reversed(descendants):
                try:
                    child.kill()
                except psutil.NoSuchProcess:
                    pass
            process.wait()
            raise
        stderr.seek(max(0, stderr.tell() - 2000))
        stderr_text = stderr.read().decode("utf-8", errors="replace")
        stdout_text = ""
        if stdout_file is not None:
            stdout_file.seek(0, os.SEEK_END)
            if stdout_file.tell() > 1_000_000:
                raise ValueError("Environment check command stdout exceeded 1 MB.")
            stdout_file.seek(0)
            stdout_text = stdout_file.read().decode("utf-8", errors="replace")
        return returncode, stdout_text, stderr_text


def environment_shell_setup(shell: str, setup: Sequence[str]) -> str:
    """Run environment setup before an interactive shell starts."""
    if shell == "bash":
        return "\n".join(("set -e", *setup, ""))
    if shell == "powershell":
        guard = "if ($LASTEXITCODE) { exit $LASTEXITCODE }"
        return "\n".join(
            (
                "$__hpcflowErrorActionPreference = $ErrorActionPreference",
                "$ErrorActionPreference = 'Stop'",
                "$LASTEXITCODE = 0",
                *(line for step in setup for line in (step, guard)),
                "$ErrorActionPreference = $__hpcflowErrorActionPreference",
                "",
            )
        )
    raise ValueError("Environment setup supports local Bash and PowerShell only.")


def python_path_setup(shell: str, executable: Path) -> str:
    """Put the selected interpreter ahead of the system Python in the shell path."""
    directory = executable.parent
    if shell == "bash":
        return f'export PATH={shlex.quote(str(directory))}:"$PATH"'
    if shell == "powershell":
        path = "'" + str(directory).replace("'", "''") + "'"
        return f"$env:PATH = {path} + [IO.Path]::PathSeparator + $env:PATH"
    raise ValueError("Python environment setup supports Bash and PowerShell only.")


def run_environment_repl(app: BaseApp, environment: Environment) -> int:
    """Launch the environment's serial REPL in the current terminal."""
    if "repl" not in environment.executables.list_attrs():
        raise ValueError(
            f"Environment {environment.name!r} has no 'repl' executable. "
            "Rerun provisioning or Python setup with --replace to update an older "
            "definition, or add a 'repl' executable to a custom definition."
        )
    executable = environment.executables.get("repl")
    instances = [
        instance
        for instance in executable.filter_instances(num_cores=1)
        if instance.parallel_mode is None
    ]
    if len(instances) != 1 or not instances[0].command.strip():
        raise ValueError(
            f"Environment {environment.name!r} needs exactly one serial, single-core "
            "'repl' executable instance with a command."
        )
    shell = app.config.default_shell
    contents = environment_shell_script(
        shell, environment.setup or (), instances[0].command
    )
    settings = app.config.shells.get(shell)
    shell_interface = get_shell(shell, **(settings["defaults"] if settings else {}))
    process_environment = os.environ.copy()
    for key in environment.secrets:
        process_environment[key] = str(app.get_secret(key))

    with tempfile.TemporaryDirectory(prefix="hpcflow-env-repl-") as temporary:
        launcher = Path(temporary) / ("repl" + shell_interface.JS_EXT)
        encoding = "utf-8-sig" if shell == "powershell" else "utf-8"
        launcher.write_text(contents, encoding=encoding, newline="\n")
        arguments = shell_interface.get_command_file_launch_command(str(launcher))
        with subprocess.Popen(arguments, env=process_environment) as process:
            while True:
                try:
                    return process.wait()
                except KeyboardInterrupt:
                    # The terminal also delivered Ctrl+C to the REPL. Let it handle it.
                    continue


def run_environment_shell(app: BaseApp, environment: Environment) -> int:
    """Open an interactive shell after applying the selected environment's setup."""
    shell = app.config.default_shell
    setup = environment.setup or ()
    # Older provisioned Python environments recorded the interpreter but not its PATH.
    verification = (environment.provisioning or {}).get("verification")
    if isinstance(verification, Mapping) and "python_executable" in verification:
        verified_python = verification["python_executable"]
        python = Path(verified_python) if isinstance(verified_python, str) else None
        if python is None or not python.is_absolute() or not python.is_file():
            raise ValueError(
                f"The verified Python interpreter is missing or invalid: "
                f"{verified_python!r}. Rerun the original provisioning command "
                "with --replace."
            )
        path_step = python_path_setup(shell, python)
        if path_step not in setup:
            setup = (*setup, path_step)

    settings = app.config.shells.get(shell)
    shell_interface = get_shell(shell, **(settings["defaults"] if settings else {}))
    process_environment = os.environ.copy()
    for key in environment.secrets:
        process_environment[key] = str(app.get_secret(key))

    with tempfile.TemporaryDirectory(prefix="hpcflow-env-shell-") as temporary:
        if shell == "bash":
            startup = Path(temporary) / "shell.sh"
            startup.write_text(
                environment_shell_script(
                    shell,
                    setup,
                    "exec " + shlex.join([*shell_interface.executable, "-i"]),
                ),
                encoding="utf-8",
                newline="\n",
            )
            arguments = shell_interface.get_command_file_launch_command(str(startup))
        elif shell == "powershell":
            startup = Path(temporary) / "shell.ps1"
            startup.write_text(
                environment_shell_setup(shell, setup),
                encoding="utf-8-sig",
                newline="\n",
            )
            arguments = shell_interface.get_command_file_launch_command(str(startup))
            arguments.insert(-2, "-NoExit")
        else:
            raise ValueError(
                "Interactive environment shells support local Bash and PowerShell only."
            )

        with subprocess.Popen(arguments, env=process_environment) as process:
            while True:
                try:
                    return process.wait()
                except KeyboardInterrupt:
                    # The terminal also delivered Ctrl+C to the interactive shell.
                    continue
