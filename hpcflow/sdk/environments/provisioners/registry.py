"""Resolve implementation classes from explicit, application-owned registrations."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Mapping
from .base import EnvironmentProvisioner
from .uv import UVProvisioner
from .micromamba import MicromambaProvisioner
from .docker import DockerProvisioner
from .apptainer import (
    ApptainerProvisioner,
    ApptainerSIFProvisioner,
    SingularityProvisioner,
    SingularitySIFProvisioner,
)
from .imported import ImportProvisioner

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp


def implementation_class(
    app: BaseApp, method: str, definition: Mapping[str, Any]
) -> type[EnvironmentProvisioner]:
    registry: dict[str, type[EnvironmentProvisioner]] = {
        "uv": UVProvisioner,
        "micromamba": MicromambaProvisioner,
        "docker": DockerProvisioner,
        "apptainer": ApptainerProvisioner,
        "singularity": SingularityProvisioner,
        "apptainer-sif": ApptainerSIFProvisioner,
        "singularity-sif": SingularitySIFProvisioner,
        "import": ImportProvisioner,
    }
    registry.update(app.env_implementation_classes)
    key = definition.get("type", method)
    if not isinstance(key, str) or key not in registry:
        raise ValueError(
            f"Unknown implementation type {key!r}; register it on the application first."
        )
    implementation_class = registry[key]
    if not isinstance(implementation_class, type) or not issubclass(
        implementation_class, EnvironmentProvisioner
    ):
        raise ValueError(
            f"Implementation {key!r} must be an EnvironmentProvisioner subclass."
        )
    if getattr(implementation_class, "method", None) != method:
        raise ValueError(f"Implementation {key!r} does not implement method {method!r}.")
    return implementation_class


def create_implementation(
    app: BaseApp,
    method: str,
    name: str,
    specifiers: Mapping[str, str],
    definition: Mapping[str, Any],
) -> EnvironmentProvisioner:
    return implementation_class(app, method, definition)(
        app, name, specifiers, definition
    )
