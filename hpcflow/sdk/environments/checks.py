"""Opt-in runtime checks of the environment snapshots used by submissions."""

from __future__ import annotations

from dataclasses import asdict
from typing import TYPE_CHECKING, Any
import warnings

from hpcflow.sdk.environment_checks import check_python_environment
from .provisioners.base import validation_failures_as_warnings
from .provisioners.registry import create_implementation

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment


class EnvironmentCheckError(RuntimeError):
    """A runtime environment check failed before job submission."""


def check_environment(app: BaseApp, environment: Environment) -> dict[str, Any]:
    """Probe a saved definition locally, without resolving its catalogue again.

    Unsupported definitions are reported explicitly; their commands cannot safely
    be guessed. A successful probe is not a guarantee about batch-node execution.
    """
    report: dict[str, Any] = {
        "environment": environment.name,
        "specifiers": dict(environment.specifiers),
        "status": "unchecked",
    }
    try:
        installation = (environment.provisioning or {}).get("installation", {})
        verification = None
        validation_warnings: list[str] = []
        if installation.get("method"):
            provider = create_implementation(
                app,
                installation["method"],
                environment.name,
                environment.specifiers,
                installation["definition"],
            )
            saved_identity = installation.get("implementation")
            if saved_identity != provider.identity():
                raise ValueError(
                    "The saved provisioner differs from the installed implementation "
                    f"(saved: {saved_identity!r}; installed: {provider.identity()!r}). "
                    "Provision the environment again and create a new submission "
                    "to replace its saved environment snapshot."
                )
            with validation_failures_as_warnings(()) as validation_warnings:
                verification = provider.check(environment)
        if verification is None and any(
            executable.label == "python_script" for executable in environment.executables
        ):
            verification = asdict(
                check_python_environment(
                    app,
                    name=environment.name,
                    environment=environment,
                )
            )
        if verification is not None:
            report.update(
                status="warning" if validation_warnings else "passed",
                verification=verification,
                **({"warnings": validation_warnings} if validation_warnings else {}),
            )
        elif not environment.executables and not environment.setup:
            report.update(
                status="not-required", reason="No environment setup or executables."
            )
        else:
            reason = "No runtime check is available for this environment."
            report["reason"] = reason
            warnings.warn(f"Environment {environment.name!r}: {reason}", stacklevel=2)
    except Exception as error:
        raise EnvironmentCheckError(
            f"Environment {environment.name!r} failed its submission check: {error}"
        ) from error
    return report
