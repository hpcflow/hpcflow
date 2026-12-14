"""Imported environment definitions as an implementation class."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Mapping

from .base import EnvironmentProvisioner, InstallResult, ProvisioningError

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


class ImportProvisioner(EnvironmentProvisioner):
    method = "import"
    file_name = "configured_envs.yaml"
    settings = EnvironmentProvisioner.settings | {"source", "recipe"}

    def prepare(self, source: str, variables: Mapping[str, str]) -> None:
        super().prepare(source, variables)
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

    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        return InstallResult("reused" if reuse_definition else "imported", False)
