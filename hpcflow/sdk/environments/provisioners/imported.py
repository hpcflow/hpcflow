"""Imported environment definitions as an implementation class."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, Mapping

from hpcflow.sdk.environment_checks import DEFAULT_PYTHON_CHECK_TIMEOUT

from .base import (
    EnvironmentProvisioner,
    InstallResult,
    ProvisioningError,
    run_check_command,
    run_validated_check_command,
    validate_check_commands,
)

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


class ImportProvisioner(EnvironmentProvisioner):
    method = "import"
    managed = False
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

    def _check_commands(self) -> list[list[str] | dict[str, Any]]:
        return validate_check_commands(
            self.app, self.definition.get("check_commands", [])
        )

    def check(self, environment: Environment) -> dict[str, Any] | None:
        commands = self._check_commands()
        if not commands:
            return None
        timeout = DEFAULT_PYTHON_CHECK_TIMEOUT
        results = []
        for command in commands:
            if isinstance(command, dict):
                results.append(
                    run_validated_check_command(
                        self.app, environment, command, timeout
                    )
                )
            else:
                results.append(
                    run_check_command(self.app, environment, command, timeout)
                )
        return {
            "commands": results
            if any(isinstance(command, dict) for command in commands)
            else commands
        }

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
