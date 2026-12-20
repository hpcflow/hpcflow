"""Read portable application catalogues and select explicit versioned requirements."""

from __future__ import annotations

from importlib.resources import files
import os
from pathlib import Path
import platform
from typing import TYPE_CHECKING, Any, Callable, Mapping, Sequence

import fsspec  # type: ignore

from hpcflow.sdk.core.utils import read_YAML_str, substitute_string_vars

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp

BUILTIN_CATALOGUE = "builtin://catalogue.yaml"
FROM_FILE_PREFIX = "from-file:"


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
        try:
            return resource.read_bytes()
        except FileNotFoundError as exc:
            if source == BUILTIN_CATALOGUE:
                message = (
                    "No built-in provisioning catalogue was found for application "
                    f"{app.package_name!r}. Use --source to provide one."
                )
            else:
                message = (
                    f"Built-in provisioning resource {source!r} was not found for "
                    f"application {app.package_name!r}. Check the resource path or use "
                    "--source to provide a catalogue."
                )
            raise FileNotFoundError(message) from exc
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


def from_file_source(path: str | Path) -> str:
    """Return a provisioning source that imports the definitions in a YAML file."""
    path = str(path)
    if "://" not in path:
        path = str(Path(path).resolve())
    return FROM_FILE_PREFIX + path


def _from_file_document(app: BaseApp, source: str) -> dict[str, Any]:
    # Each definition in the file becomes an `import` variant, so the usual
    # catalogue selection applies to it.
    path = source.removeprefix(FROM_FILE_PREFIX)
    definitions = read_YAML_str(read_bytes(app, path).decode("utf-8"), variables=False)
    if isinstance(definitions, dict):
        definitions = [definitions]
    if not isinstance(definitions, list) or not definitions:
        raise ValueError(
            f"Expected an environment definition or list of definitions in {path!r}."
        )
    reference = path.replace("\\", "/").rsplit("/", 1)[-1]
    environments: dict[str, list[dict[str, Any]]] = {}
    for definition in definitions:
        if not isinstance(definition, dict) or not isinstance(
            definition.get("name"), str
        ):
            raise ValueError(f"Each environment definition in {path!r} must have a name.")
        specifiers = mapping(
            definition.get("specifiers") or {},
            f"Specifiers of environment {definition['name']!r}",
        )
        environments.setdefault(definition["name"], []).append(
            {
                "specifiers": dict(specifiers),
                "implementations": {"import": {"source": reference}},
            }
        )
    return {"schema_version": 1, "environments": environments}


def read_document(app: BaseApp, source: str) -> dict[str, Any]:
    if source.startswith(FROM_FILE_PREFIX):
        return _from_file_document(app, source)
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


def _load_catalogue(
    app: BaseApp, source: str, variables: Mapping[str, str]
) -> tuple[dict[str, Any], str, dict[str, Any] | None]:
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
    return document, source, selections


def _environment_names(app: BaseApp, values: Mapping[str, Any]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for name, value in values.items():
        canonical = app.canonical_environment_name(name)
        if canonical in result:
            raise ValueError(f"Multiple equivalent environment names: {canonical!r}.")
        result[canonical] = value
    return result


def _site_selection(raw: Any, name: str) -> dict[str, Any]:
    selection = mapping(raw, "Site selection")
    if selection.keys() - {"specifiers", "prefer", "setup", "implementations", "site"}:
        raise ValueError(f"Unknown site selection settings for {name}.")
    return selection


def _selected_variants(
    environments: Mapping[str, Any],
    name: str,
    selection: Mapping[str, Any],
    variables: Mapping[str, str],
) -> list[dict[str, Any]]:
    variants = _variants(environments[name], name) if name in environments else []
    if "implementations" not in selection:
        if not variants:
            raise ValueError(
                f"No catalogue definition or site implementations for {name!r}."
            )
        return variants
    if not mapping(selection["implementations"], "Site implementations"):
        raise ValueError(f"Site implementations for {name!r} cannot be empty.")
    specifiers = mapping(
        substitute(selection.get("specifiers", {}), variables), "Selection specifiers"
    )
    if not any(
        specifiers.items()
        <= mapping(
            substitute(variant.get("specifiers", {}), variables), "specifiers"
        ).items()
        for variant in variants
    ):
        return [{"specifiers": specifiers}]
    return variants


def _environment_implementations(
    definition: Mapping[str, Any],
    installations: Mapping[str, Any],
    selection: Mapping[str, Any],
    name: str,
) -> tuple[dict[str, Any], str | None]:
    installation = definition.get("installation")
    if installation is not None:
        if not isinstance(installation, str) or installation not in installations:
            raise ValueError(
                f"Unknown installation reference for {name!r}: {installation!r}"
            )
        if "implementations" in definition:
            raise ValueError(
                "Choose an installation reference or inline implementations, not both."
            )
        definition = mapping(installations[installation], "Installation")
        if definition.keys() != {"implementations"}:
            raise ValueError(
                "An installation must contain exactly an implementations mapping."
            )
    site_methods = mapping(selection.get("implementations", {}), "Site implementations")
    inherited = mapping(
        definition.get("implementations", {} if site_methods else None), "implementations"
    )
    return {**inherited, **site_methods}, installation


def _accepted_keys(
    specifiers: Mapping[str, str],
    accepted: Sequence[str],
    constraints: Mapping[str, str],
) -> set[str] | None:
    """Return constraint keys a variant takes from the request, or ``None`` if the
    variant does not match."""
    from_request = set()
    for key, value in constraints.items():
        if key in specifiers:
            if specifiers[key] != value:
                return None
        elif key in accepted:
            from_request.add(key)
        else:
            return None
    return from_request


def select_definitions(
    app: BaseApp,
    source: str,
    names: Sequence[str],
    requirements: Mapping[str, Mapping[str, str]],
    variables: Mapping[str, str],
    include: Callable[[str, Mapping[str, Any]], bool] | None = None,
    include_catalogue: Callable[[str, Mapping[str, Any]], bool] | None = None,
    method: str | None = None,
) -> list[tuple[str, dict[str, Any], dict[str, tuple[str, str | None]], str]]:
    """Select one definition per environment.

    ``include`` filters merged definitions before their variables are substituted,
    so excluded environments do not require their variables.
    ``include_catalogue`` can add catalogue definitions not selected by the site.

    A variant's ``accept_specifiers`` keys may be supplied by the requirements; their
    values are added to the selected specifiers. When several variants match,
    those offering ``method`` are preferred, then those defining every requested
    specifier, then the default variant if nothing was requested.
    """
    document, catalogue_source, selections = _load_catalogue(app, source, variables)
    environments = _environment_names(
        app, mapping(document.get("environments"), "environments")
    )
    if selections is not None:
        selections = _environment_names(app, selections)
    requirements = _environment_names(app, requirements)
    installations = mapping(document.get("installations", {}), "installations")
    available = selections if selections is not None else environments
    requested = [
        app.canonical_environment_name(name)
        for name in (names or requirements or available)
    ]
    if set(requirements) - set(requested):
        raise ValueError("Requirements must refer to selected environment names.")
    unknown = set(requested) - available.keys()
    if unknown:
        raise ValueError(f"Unknown provisioning environments: {sorted(unknown)}")
    extra = (
        [
            name
            for name in environments
            if name not in requested and (selections is None or name not in selections)
        ]
        if include_catalogue is not None
        else []
    )
    result = []
    for name in dict.fromkeys([*requested, *extra]):
        from_catalogue = name in extra
        selection = (
            _site_selection(selections[name], name)
            if selections is not None and not from_catalogue
            else {}
        )
        constraints = mapping(
            substitute(selection.get("specifiers", {}), variables), "Selection specifiers"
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
        variants = _selected_variants(environments, name, selection, variables)
        matches: list[tuple[dict[str, Any], set[str]]] = []
        for variant in variants:
            specifiers = mapping(
                substitute(variant.get("specifiers", {}), variables), "specifiers"
            )
            from_request = _accepted_keys(
                specifiers, variant.get("accept_specifiers", []), constraints
            )
            if from_request is not None:
                matches.append((variant, from_request))
        if len(matches) > 1 and method is not None:
            offering = [
                match
                for match in matches
                if method
                in _environment_implementations(match[0], installations, selection, name)[
                    0
                ]
            ]
            matches = offering or matches
        if len(matches) > 1:
            matches = [match for match in matches if not match[1]] or matches
        if not constraints and len(matches) > 1:
            defaults = [match for match in matches if match[0].get("default", False)]
            if defaults:
                matches = defaults
        if len(matches) != 1:
            raise ValueError(
                f"Expected exactly one definition for {name!r} matching {constraints!r}; found {len(matches)}. Specify version/specifiers explicitly."
            )
        definition = dict(matches[0][0])
        supplied = {key: constraints[key] for key in matches[0][1]}
        definition.pop("default", None)
        definition.pop("accept_specifiers", None)
        implementations, installation = _environment_implementations(
            definition, installations, selection, name
        )
        definition.pop("installation", None)
        definition["implementations"] = implementations
        definition.update(
            {key: selection[key] for key in ("prefer", "setup", "site") if key in selection}
        )
        predicate = include_catalogue if from_catalogue else include
        if predicate is not None and not predicate(name, definition):
            continue
        substituted = substitute(
            {key: value for key, value in definition.items() if key != "implementations"},
            variables,
        )
        substituted["specifiers"] = {**substituted.get("specifiers", {}), **supplied}
        result.append(
            (
                name,
                {**substituted, "implementations": implementations},
                {
                    backend: (
                        (source, None)
                        if backend in selection.get("implementations", {})
                        else (catalogue_source, installation)
                    )
                    for backend in implementations
                },
                catalogue_source if from_catalogue else source,
            )
        )
    return result


def _variants(raw: Any, name: str) -> list[dict[str, Any]]:
    variants = raw if isinstance(raw, list) else [raw]
    result = [mapping(item, f"Environment {name}") for item in variants]
    if any(not isinstance(item.get("default", False), bool) for item in result):
        raise ValueError(f"Environment {name!r}: default must be a boolean.")
    if sum(item.get("default", False) for item in result) > 1:
        raise ValueError(f"Environment {name!r} has multiple defaults.")
    for item in result:
        accepted = item.get("accept_specifiers", [])
        if (
            not isinstance(accepted, list)
            or any(not isinstance(key, str) or not key for key in accepted)
            or "method" in accepted
        ):
            raise ValueError(
                f"Environment {name!r}: accept_specifiers must list specifier names "
                "other than method."
            )
        if set(accepted) & set(mapping(item.get("specifiers", {}), "specifiers")):
            raise ValueError(
                f"Environment {name!r}: accept_specifiers cannot repeat a defined "
                "specifier."
            )
    return result


def describe_catalogue(
    app: BaseApp,
    source: str = BUILTIN_CATALOGUE,
    *,
    names: Sequence[str] = (),
    variables: Mapping[str, str] | None = None,
    remote: bool = False,
) -> list[dict[str, Any]]:
    """List choices without evaluating recipes, reading locks or running tools."""
    source = str(app.resolve_import_path(source, remote=remote))
    variables = variables or {}
    document, _, selections = _load_catalogue(app, source, variables)
    environments = _environment_names(
        app, mapping(document.get("environments"), "environments")
    )
    if selections is not None:
        selections = _environment_names(app, selections)
    installations = mapping(document.get("installations", {}), "installations")
    available = selections if selections is not None else environments
    requested = list(
        dict.fromkeys(
            app.canonical_environment_name(name) for name in (names or available)
        )
    )
    unknown = set(requested) - available.keys()
    if unknown:
        raise ValueError(f"Unknown provisioning environments: {sorted(unknown)}")
    rows = []
    for name in requested:
        selection = (
            _site_selection(available[name], name) if selections is not None else {}
        )
        variants = _selected_variants(environments, name, selection, variables)
        constraints = mapping(
            substitute(selection.get("specifiers", {}), variables), "specifiers"
        )
        for variant in variants:
            specifiers = mapping(
                substitute(variant.get("specifiers", {}), variables), "specifiers"
            )
            if (
                _accepted_keys(
                    specifiers, variant.get("accept_specifiers", []), constraints
                )
                is None
            ):
                continue
            implementations, _ = _environment_implementations(
                variant, installations, selection, name
            )
            rows.append(
                {
                    "name": name,
                    "specifiers": specifiers,
                    "accept_specifiers": list(variant.get("accept_specifiers", [])),
                    "default": len(variants) == 1 or variant.get("default", False),
                    "methods": list(implementations),
                    "supported_methods": [
                        method
                        for method, implementation in implementations.items()
                        if platform_matches(
                            substitute(
                                mapping(implementation, "Implementation").get(
                                    "platforms", ["nt", "posix"]
                                ),
                                variables,
                            )
                        )
                    ],
                    "external_methods": [
                        method
                        for method, implementation in implementations.items()
                        if not _is_managed_method(app, method, implementation)
                    ],
                }
            )
    return rows


def _is_managed_method(app: BaseApp, method: str, implementation: Any) -> bool:
    from .provisioners.registry import implementation_class

    try:
        return implementation_class(
            app, method, mapping(implementation, "Implementation")
        ).managed
    except ValueError:
        # Unregistered types are reported when selected, not when listing choices.
        return True


def provisioning_info(
    app: BaseApp, root: str | os.PathLike[str] | None = None
) -> dict[str, Any]:
    """Describe storage locations without creating directories or bootstrapping tools."""
    from pathlib import Path
    from .provisioners.uv import UV_VERSION, target_platform
    from .provisioners.micromamba import (
        MICROMAMBA_VERSION,
        target_platform as micromamba_platform,
    )

    managed = (
        Path(root).expanduser().resolve()
        if root is not None
        else app.user_data_dir / "provisioning"
    )
    executable = "uv.exe" if os.name == "nt" else "uv"
    return {
        "provisioning_root": str(managed),
        "python_environments": str(managed / "envs" / "uv-<fingerprint>"),
        "conda_environments": str(managed / "envs" / "micromamba-<fingerprint>"),
        "managed_sifs": str(managed / "envs" / "<engine>-<fingerprint>" / "image.sif"),
        "uv_version": UV_VERSION,
        "uv_executable": str(
            managed / "tools" / "uv" / UV_VERSION / target_platform() / executable
        ),
        "uv_cache": str(managed / "cache"),
        "micromamba_version": MICROMAMBA_VERSION,
        "micromamba_executable": str(
            managed
            / "tools"
            / "micromamba"
            / MICROMAMBA_VERSION
            / micromamba_platform()
            / ("micromamba.exe" if os.name == "nt" else "micromamba")
        ),
        "micromamba_cache": str(managed / "micromamba"),
        "managed_python": str(managed / "python"),
        "resolution_records": str(managed / "resolutions"),
        "configuration_directory": str(app.config.config_directory),
        "registered_environments": str(
            app.config.config_directory / "provisioned_envs.yaml"
        ),
        "docker_images": "Stored by the selected Docker daemon",
        "note": "Paths describe this host/root; saved registrations may use other roots. No provisioning directories or tools were created.",
    }
