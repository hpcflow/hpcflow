"""Imported environment definitions as an implementation class."""

from __future__ import annotations

import os
from pathlib import Path
import shlex
import subprocess
import tempfile
from typing import TYPE_CHECKING, Any, Mapping

from hpcflow.sdk.environment_checks import DEFAULT_PYTHON_CHECK_TIMEOUT
from hpcflow.sdk.submission.shells import get_shell
from hpcflow.sdk.utils.envs import environment_shell_script, run_environment_probe

from .base import EnvironmentProvisioner, InstallResult, ProvisioningError

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


class ImportProvisioner(EnvironmentProvisioner):
    method = "import"
    settings = EnvironmentProvisioner.settings | {"source", "recipe", "check_commands"}

    def prepare(self, source: str, variables: Mapping[str, str]) -> None:
        super().prepare(source, variables)
        self._check_commands()
        from .. import relative_source, _read_recipe

        if not isinstance(self.definition.get("source"), str):
            raise ValueError("An import implementation requires a relative source path.")
        self.definition["source"] = relative_source(source, self.definition["source"])
        self.definition["recipe"] = _read_recipe(
            self.app, self.definition["source"], self.name, self.specifiers, variables
        )
        self.app.EnvironmentsList.from_json_like(
            [self.definition["recipe"]], shared_data=self.app._shared_data
        )
        self.variables = dict(variables)

    def get_environment(self, prefix: Path | None = None) -> Environment:
        from .. import _read_recipe

        recipe = _read_recipe(
            self.app,
            self.definition["source"],
            self.name,
            self.specifiers,
            self.variables,
        )
        if recipe != self.definition["recipe"]:
            raise ProvisioningError(
                "The environment recipe changed after planning; run setup again."
            )
        candidate = self.app.EnvironmentsList.from_json_like(
            [recipe], shared_data=self.app._shared_data
        )[0]
        candidate.setup = (*self.definition.get("setup", []), *(candidate.setup or ()))
        return candidate

    def _check_commands(self) -> list[list[str]]:
        commands = self.definition.get("check_commands", [])
        if not isinstance(commands, list) or any(
            not isinstance(command, list)
            or not command
            or any(
                not isinstance(arg, str) or not arg.strip() or "\0" in arg
                for arg in command
            )
            for command in commands
        ):
            raise ValueError("check_commands must be a list of nonempty argument lists.")
        return commands

    def check(self, environment: Environment) -> dict[str, Any] | None:
        commands = self._check_commands()
        if not commands:
            return None
        shell = self.app.config.default_shell
        if shell not in {"bash", "powershell"}:
            raise ProvisioningError("Import command checks support Bash or PowerShell.")
        shell_settings = self.app.config.shells.get(shell)
        settings = shell_settings["defaults"] if shell_settings is not None else {}
        interface = get_shell(shell, **settings)
        process_environment = os.environ.copy()
        for key in environment.secrets:
            process_environment[key] = str(self.app.get_secret(key))

        timeout = DEFAULT_PYTHON_CHECK_TIMEOUT
        with tempfile.TemporaryDirectory(prefix="hpcflow-native-check-") as temporary:
            directory = Path(temporary)
            launcher = directory / ("check" + interface.JS_EXT)
            for index, command in enumerate(commands, start=1):
                if shell == "bash":
                    invocation = shlex.join(command)
                else:
                    invocation = "& " + " ".join(
                        "'" + argument.replace("'", "''") + "'" for argument in command
                    )
                launcher.write_text(
                    environment_shell_script(shell, environment.setup or (), invocation),
                    encoding="utf-8",
                    newline="\n",
                )
                label = f"Import command check {index} for {environment.name!r}"
                try:
                    returncode, stderr = run_environment_probe(
                        interface.get_command_file_launch_command(str(launcher)),
                        directory,
                        process_environment,
                        timeout,
                    )
                except subprocess.TimeoutExpired:
                    raise ProvisioningError(
                        f"{label} timed out after {timeout:g} seconds."
                    ) from None
                except OSError as error:
                    raise ProvisioningError(f"{label} could not start: {error}") from error
                if returncode:
                    for key in environment.secrets:
                        if value := process_environment[key]:
                            stderr = stderr.replace(value, "[redacted]")
                    detail = stderr.strip()[-2000:]
                    raise ProvisioningError(
                        f"{label} failed (exit code {returncode})."
                        + (f"\n{detail}" if detail else "")
                    )
        return {"commands": commands}

    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        verification = self.check(environment)
        return InstallResult(
            "reused" if reuse_definition else "imported",
            verification is not None,
            verification,
        )
