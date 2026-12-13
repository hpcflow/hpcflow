"""Read portable application catalogues and select explicit versioned requirements."""

from __future__ import annotations

from importlib.resources import files
import os
import platform
from typing import TYPE_CHECKING, Any, Mapping, Sequence

import fsspec  # type: ignore

from hpcflow.sdk.core.utils import read_YAML_str, substitute_string_vars

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp

BUILTIN_CATALOGUE = "builtin://env_impl.yaml"


def contained_reference(reference: str) -> str:
    reference = reference.replace("\\", "/")
    if (
        not reference
        or ":" in reference
        or reference.startswith("/")
        or ".." in reference.split("/")
    ):
        raise ValueError("Profile references must be relative paths without '..'.")
    return reference


def read_bytes(app: BaseApp, source: str) -> bytes:
    if source.startswith("builtin://"):
        reference = contained_reference(source.removeprefix("builtin://"))
        directory = contained_reference(app.env_implementations_dir.replace(".", "/"))
        resource = files(app.package_name)
        for part in (*directory.split("/"), *reference.split("/")):
            resource = resource.joinpath(part)
        return resource.read_bytes()
    with fsspec.open(source, "rb") as stream:
        return stream.read()


def mapping(value: Any, context: str) -> dict[str, Any]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ValueError(f"{context} must be a mapping with string keys.")
    return value


def substitute(value: Any, variables: Mapping[str, str]) -> Any:
    if isinstance(value, str):
        return substitute_string_vars(value, dict(variables))
    if isinstance(value, list):
        return [substitute(item, variables) for item in value]
    if isinstance(value, dict):
        return {key: substitute(item, variables) for key, item in value.items()}
    return value


def read_document(app: BaseApp, source: str) -> dict[str, Any]:
    data = mapping(
        read_YAML_str(read_bytes(app, source).decode("utf-8"), variables=False),
        "Provisioning manifest",
    )
    if data.get("schema_version") != 1:
        raise ValueError("Expected provisioning manifest schema_version: 1.")
    unknown = data.keys() - {
        "schema_version",
        "catalogue",
        "installations",
        "environments",
    }
    if unknown:
        raise ValueError(f"Unknown manifest settings: {sorted(unknown)}")
    return data


def platform_matches(selectors: Sequence[str]) -> bool:
    system = platform.system().lower()
    machine = platform.machine().lower()
    architecture = {"amd64": "x86_64", "arm64": "aarch64"}.get(machine, machine)
    return any(
        selector in {os.name, system, f"{system}-{architecture}"}
        for selector in selectors
    )


def select_definitions(
    app: BaseApp,
    source: str,
    names: Sequence[str],
    requirements: Mapping[str, Mapping[str, str]],
    variables: Mapping[str, str],
) -> list[tuple[str, dict[str, Any], str, str | None]]:
    # Import here to share URI containment rules without making resource reads depend on a backend.
    from . import relative_source

    document = read_document(app, source)
    selections = None
    if "catalogue" in document:
        if "installations" in document:
            raise ValueError(
                "A site selection manifest cannot redefine catalogue installations."
            )
        reference = substitute(document["catalogue"], variables)
        if not isinstance(reference, str):
            raise ValueError("catalogue must be a relative or builtin:// reference.")
        catalogue_source = (
            reference
            if reference.startswith("builtin://")
            else relative_source(source, reference)
        )
        selections = mapping(document.get("environments"), "Site environment selections")
        document = read_document(app, catalogue_source)
        if "catalogue" in document:
            raise ValueError("Nested catalogue references are not supported.")
        source = catalogue_source
    environments = mapping(document.get("environments"), "environments")
    installations = mapping(document.get("installations", {}), "installations")
    available = selections if selections is not None else environments
    requested = list(names or requirements or available)
    if set(requirements) - set(requested):
        raise ValueError("Requirements must refer to selected environment names.")
    unknown = set(requested) - available.keys()
    if unknown:
        raise ValueError(f"Unknown provisioning environments: {sorted(unknown)}")
    result = []
    for name in dict.fromkeys(requested):
        selection = (
            mapping(selections[name], "Site selection") if selections is not None else {}
        )
        selection = mapping(substitute(selection, variables), "Site selection")
        if selection.keys() - {"specifiers", "prefer", "setup"}:
            raise ValueError(f"Unknown site selection settings for {name}.")
        constraints = mapping(
            selection.get("specifiers", {}), "Selection specifiers"
        ).copy()
        for key, value in mapping(
            requirements.get(name, {}), "Requirement specifiers"
        ).items():
            if key in constraints and constraints[key] != value:
                raise ValueError(
                    f"Workflow and site requirements conflict for {name}.{key}."
                )
            constraints[key] = value
        if any(not isinstance(value, str) for value in constraints.values()):
            raise ValueError("Requirement specifier values must be strings.")
        variants = environments.get(name)
        if not isinstance(variants, list):
            variants = [variants]
        matches = []
        for raw in variants:
            variant = mapping(raw, f"Environment {name}")
            specifiers = mapping(
                substitute(variant.get("specifiers", {}), variables), "specifiers"
            )
            if all(specifiers.get(key) == value for key, value in constraints.items()):
                matches.append(variant)
        if len(matches) != 1:
            raise ValueError(
                f"Expected exactly one definition for {name!r} matching {constraints!r}; found {len(matches)}. Specify version/specifiers explicitly."
            )
        definition = dict(matches[0])
        installation = definition.pop("installation", None)
        if installation is not None:
            if not isinstance(installation, str) or installation not in installations:
                raise ValueError(
                    f"Unknown installation reference for {name!r}: {installation!r}"
                )
            if "implementations" in definition:
                raise ValueError(
                    "Choose an installation reference or inline implementations, not both."
                )
            installation_definition = mapping(installations[installation], "Installation")
            if installation_definition.keys() != {"implementations"}:
                raise ValueError(
                    "An installation must contain exactly an implementations mapping."
                )
            definition["implementations"] = installation_definition["implementations"]
        definition.update(
            {key: value for key, value in selection.items() if key != "specifiers"}
        )
        result.append(
            (
                name,
                mapping(substitute(definition, variables), "Definition"),
                source,
                installation,
            )
        )
    return result
