"""Declarative, site-selectable environment provisioning.

Definitions describe desired environments; installation records are stored
separately from the specifiers used to select an execution environment.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass, field, replace
import hashlib
from importlib.metadata import PackageNotFoundError, version as distribution_version
import json
import os
import platform
from pathlib import Path
import re
import shlex
from hpcflow.sdk.utils.files import remove_tree
import sys
import tempfile
from typing import TYPE_CHECKING, Any, Callable, Mapping, Sequence
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen

from packaging.markers import Marker, default_environment
from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

from hpcflow.sdk.core.utils import read_YAML_file, read_YAML_str
from hpcflow.sdk.core.errors import MissingVariableSubstitutionError
from hpcflow.sdk.environment_checks import (
    DEFAULT_PYTHON_CHECK_TIMEOUT,
    validate_python_check_timeout,
)
from .provisioners import (
    EnvironmentProvisioner,
    InstallResult,
    ProvisioningError,
    ProvisioningWarning,
)
from .provisioners.base import log_provisioning_output, validation_failures_as_warnings
from .provisioners.uv import UVProvisioner, exclusive_lock
from .provisioners.micromamba import MicromambaProvisioner
from .provisioners.registry import create_implementation, implementation_class
from .editable import EditableSource, resolve_sources
from . import applications
from .applications import ApplicationPackage
from .catalogue import (
    BUILTIN_CATALOGUE,
    FROM_FILE_PREFIX,
    platform_matches,
    read_bytes,
    select_definitions,
    substitute,
)

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment


@dataclass(frozen=True)
class ProvisionPlan:
    name: str
    method: str
    specifiers: dict[str, str]
    implementation: dict[str, Any]
    source: str
    fingerprint: str
    prefix: Path | None
    requirements: bytes | None = None
    installation: str | None = None
    record_root: Path | None = None
    editable_sources: tuple[EditableSource, ...] = ()
    application_packages: tuple[ApplicationPackage, ...] = ()
    provider: EnvironmentProvisioner | None = field(
        default=None, repr=False, compare=False
    )
    identity: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    current_environment: bool = False
    shared_by: tuple[str, ...] = ()
    selection_source: str = ""
    with_method_specifier: bool = False
    python_check_timeout: float = DEFAULT_PYTHON_CHECK_TIMEOUT
    site: str | None = None

    @property
    def managed(self) -> bool:
        """Whether provisioning controls this installation, rather than using existing
        software (including the active Python environment) in place."""
        return (
            self.provider is not None
            and self.provider.is_managed
            and not self.current_environment
        )

    def summary(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "method": self.method,
            "managed": self.managed,
            "specifiers": self.specifiers,
            **({"site": self.site} if self.site is not None else {}),
            "fingerprint": self.fingerprint,
            "prefix": str(self.prefix) if self.prefix else None,
            "installation": self.installation,
            **({"current_environment": True} if self.current_environment else {}),
            **({"shared_by": list(self.shared_by)} if len(self.shared_by) > 1 else {}),
            "implementation": self.provider.identity() if self.provider else None,
            "application_packages": [
                package.identity() for package in self.application_packages
            ],
            **(
                {
                    "development": True,
                    "editable_sources": [
                        source.provenance() for source in self.editable_sources
                    ],
                }
                if self.editable_sources
                else {}
            ),
        }


def relative_source(source: str, reference: str) -> str:
    """Resolve a contained local/remote asset relative to its owning YAML file."""
    reference = reference.replace("\\", "/")
    if (
        not reference
        or ":" in reference
        or reference.startswith("/")
        or ".." in reference.split("/")
    ):
        raise ProvisioningError("Profile references must be relative paths without '..'.")
    source = source.removeprefix(FROM_FILE_PREFIX)
    if "://" in source:
        return source.rsplit("/", 1)[0] + "/" + reference
    return str(Path(source).resolve().parent / reference)


def _mapping(value: Any, context: str) -> dict[str, Any]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        raise ProvisioningError(f"{context} must be a mapping with string keys.")
    return value


def _strings(value: Any, context: str) -> list[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ProvisioningError(f"{context} must be a list of strings.")
    return value


def _read_recipe(
    app: BaseApp,
    source: str,
    name: str,
    specifiers: dict[str, str],
    variables: Mapping[str, str],
) -> dict[str, Any]:
    recipes = read_YAML_str(read_bytes(app, source).decode("utf-8"), variables=False)
    if isinstance(recipes, dict):
        recipes = [recipes]
    if not isinstance(recipes, list):
        raise ProvisioningError("An import source must contain environment definitions.")
    matches = [
        recipe
        for recipe in recipes
        if isinstance(recipe, dict)
        and isinstance(recipe.get("name"), str)
        and app.canonical_environment_name(recipe["name"])
        == app.canonical_environment_name(name)
        and (recipe.get("specifiers") or {}) == specifiers
    ]
    if len(matches) != 1:
        raise ProvisioningError(
            f"Import source must contain exactly one recipe for {name!r} and its specifiers."
        )

    recipe = _mapping(substitute(matches[0], variables), "Imported recipe")
    return {**recipe, "name": app.canonical_environment_name(name)}


def plan_environments(
    app: BaseApp,
    source: str | Path = BUILTIN_CATALOGUE,
    *,
    requirements: Mapping[str, Mapping[str, str]] | None = None,
    names: Sequence[str] = (),
    method: str | None = None,
    with_method_specifier: bool = False,
    prefer: Sequence[str] = (
        "uv",
        "micromamba",
        "docker",
        "apptainer",
        "singularity",
        "import",
    ),
    variables: Mapping[str, str] | None = None,
    remote: bool = False,
    root: str | Path | None = None,
    editable: Sequence[str | Path] = (),
    wheels: Sequence[str | Path] = (),
    python_only: bool = False,
    use_current: bool = False,
    include_catalogue_python: bool = False,
    python_check_timeout: float | None = None,
    in_place: bool = False,
) -> list[ProvisionPlan]:
    """Resolve inputs and preferences without downloading tools or running commands.

    ``python_only`` selects every environment whose preferred implementation is a
    pure Python stack and shares installations between environments with compatible
    locks, using as few installations as possible. ``use_current`` installs into the
    active Python environment; with ``python_only``, environments whose locks conflict
    with that installation are provisioned in managed environments.
    ``with_method_specifier`` adds the selected backend to the saved environment
    specifiers without changing catalogue selection or installation identity.
    ``include_catalogue_python`` adds the catalogue's Python-only environments to
    the site selections and groups compatible Python installations.
    ``python_check_timeout`` sets the per-probe time limit in seconds without
    changing the installation identity.
    ``in_place`` uses an existing source (such as a SIF file) where it is instead of
    copying it; the selected implementation must support this.
    """
    if python_check_timeout is None:
        python_check_timeout = DEFAULT_PYTHON_CHECK_TIMEOUT
    validate_python_check_timeout(python_check_timeout)
    source = str(app.resolve_import_path(source, remote=remote))
    if use_current and (editable or wheels):
        raise ProvisioningError(
            "The active environment already contains the application; "
            "--use-current cannot be combined with --editable or --wheel."
        )
    if python_only and names:
        raise ProvisioningError("Choose environment names or all Python environments.")
    try:
        editable_sources = resolve_sources(editable)
    except ValueError as exc:
        raise ProvisioningError(str(exc)) from exc

    def is_python_only(name: str, definition: Mapping[str, Any]) -> bool:
        choices = definition.get("implementations")
        candidates = [method] if method else definition.get("prefer", list(prefer))
        if not isinstance(choices, dict) or not isinstance(candidates, list):
            return False
        for candidate in candidates:
            implementation = choices.get(candidate)
            if not isinstance(implementation, dict):
                continue
            allowed = implementation.get("platforms", ["nt", "posix"])
            if not isinstance(allowed, list) or not platform_matches(allowed):
                continue
            try:
                return implementation_class(app, candidate, implementation).python_only
            except ValueError:
                return False
        return False

    try:
        definitions = select_definitions(
            app,
            source,
            names,
            requirements or {},
            variables or {},
            include=is_python_only if python_only else None,
            include_catalogue=is_python_only if include_catalogue_python else None,
            method=method,
        )
    except (ValueError, MissingVariableSubstitutionError) as exc:
        raise ProvisioningError(str(exc)) from exc
    if python_only and not definitions:
        raise ProvisioningError("The source selects no Python environments.")
    plans = []
    managed = (
        Path(root).expanduser().resolve()
        if root is not None
        else app.user_data_dir / "provisioning"
    )
    for name, definition, implementation_origins, selection_source in definitions:
        if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", name):
            raise ProvisioningError(f"Invalid environment name: {name!r}")
        if set(definition) - {"specifiers", "prefer", "implementations", "setup", "site"}:
            raise ProvisioningError(f"Unknown environment settings for {name}.")
        specifiers = _mapping(definition.get("specifiers", {}), "specifiers")
        if any(not isinstance(value, str) for value in specifiers.values()):
            raise ProvisioningError("Specifier values must be strings.")
        choices = _mapping(definition.get("implementations"), "implementations")
        site = definition.get("site")
        if site is not None and (not isinstance(site, str) or not site.strip()):
            raise ProvisioningError("Environment site must be a non-empty string.")
        preferences = (
            [method]
            if method
            else _strings(definition.get("prefer", list(prefer)), "prefer")
        )
        selected = None
        for candidate in preferences:
            if candidate not in choices:
                continue
            implementation = _mapping(choices[candidate], f"Implementation {candidate}")
            try:
                selectors = substitute(
                    implementation.get("platforms", ["nt", "posix"]), variables or {}
                )
            except MissingVariableSubstitutionError as exc:
                raise ProvisioningError(str(exc)) from exc
            allowed = _strings(selectors, "platforms")
            if platform_matches(allowed):
                selected = candidate, implementation
                break
        if selected is None:
            raise ProvisioningError(
                f"No supported implementation for {name!r}; preferences: {preferences!r}."
            )
        backend, implementation = selected
        definition_source, installation = implementation_origins[backend]
        add_method = with_method_specifier and "method" not in specifiers
        if with_method_specifier and not add_method and specifiers["method"] != backend:
            raise ProvisioningError(
                f"Environment {name!r} already declares method={specifiers['method']!r}; "
                f"cannot tag it with {backend!r}."
            )
        try:
            implementation = substitute(implementation, variables or {})
            implementation["setup"] = [
                *_strings(definition.get("setup", []), "setup"),
                *_strings(implementation.get("setup", []), "setup"),
            ]
            provider = create_implementation(
                app, backend, name, specifiers, implementation
            )
            if in_place:
                if not provider.supports_in_place:
                    raise ProvisioningError(
                        f"--in-place is not supported by the {backend!r} "
                        f"implementation of {name!r}."
                    )
                provider.definition["in_place"] = True
            lock_bytes = provider.prepare(definition_source, variables or {})
        except (ValueError, MissingVariableSubstitutionError) as exc:
            raise ProvisioningError(str(exc)) from exc
        if use_current and not provider.python_only:
            raise ProvisioningError(
                f"--use-current only applies to Python environments; {name!r} uses "
                f"the {backend!r} implementation."
            )
        implementation = provider.definition
        application_packages: tuple[ApplicationPackage, ...] = ()
        if provider.verify_application:
            try:
                application_packages = applications.select_packages(
                    app, editable_sources, wheels
                )
            except ValueError as exc:
                raise ProvisioningError(str(exc)) from exc
            assert lock_bytes is not None
            application_names = {"hpcflow", applications.canonical_name(app.package_name)}
            dependency_locks = [lock_bytes]
            if isinstance(provider, MicromambaProvisioner):
                if provider.python_requirements is not None:
                    dependency_locks.append(provider.python_requirements)
            for dependency_lock in dependency_locks:
                for line in dependency_lock.decode("utf-8").splitlines():
                    match = re.match(
                        r"^([A-Za-z0-9_.-]+)(?:\[.*?\])?\s*(?:[=<>!~@])",
                        line.strip(),
                    )
                    if (
                        match
                        and applications.canonical_name(match[1]) in application_names
                    ):
                        raise ProvisioningError(
                            "Keep application/SDK packages out of dependency locks; export them separately with --no-emit-package."
                        )
        identity: dict[str, Any] = {
            "method": backend,
            "implementation": provider.identity(),
            "definition": provider.identity_definition(),
            "system": [platform.system(), platform.machine()],
            "lock": (
                hashlib.sha256(lock_bytes).hexdigest() if lock_bytes is not None else None
            ),
            "tool_version": provider.tool_version,
            "application": (
                {
                    "hpcflow": applications.engine_version,
                    applications.canonical_name(app.package_name): app.version,
                }
                if provider.verify_application
                else None
            ),
        }
        if application_packages:
            identity["application_packages"] = [
                package.identity() for package in application_packages
            ]
        selected_sources = editable_sources if provider.accepts_editable_sources() else ()
        if selected_sources:
            identity["editable_sources"] = [
                source.identity() for source in selected_sources
            ]
        fingerprint = hashlib.sha256(
            json.dumps(identity, sort_keys=True).encode()
        ).hexdigest()[:20]
        prefix = provider.installation_prefix(managed, fingerprint)
        plans.append(
            ProvisionPlan(
                name,
                backend,
                {**specifiers, "method": backend} if add_method else dict(specifiers),
                implementation,
                definition_source,
                fingerprint,
                prefix,
                lock_bytes,
                installation,
                managed,
                selected_sources,
                application_packages,
                provider,
                identity,
                selection_source=selection_source,
                with_method_specifier=add_method,
                python_check_timeout=python_check_timeout,
                site=site,
            )
        )
    if editable_sources and not any(plan.editable_sources for plan in plans):
        raise ProvisioningError(
            "Editable source options require at least one Python implementation."
        )
    if wheels and not any(
        plan.provider is not None and plan.provider.verify_application for plan in plans
    ):
        raise ProvisioningError(
            "Application wheels require a Python implementation with application verification enabled."
        )
    if python_only or use_current or include_catalogue_python:
        plans = _share_installations(
            plans,
            managed,
            use_current=use_current,
            allow_multiple=python_only or include_catalogue_python,
        )
    return plans


@dataclass(frozen=True)
class _LockEntry:
    name: str
    requirement: str
    marker: str | None
    hashes: frozenset[str]


def _lock_entries(lock: bytes) -> list[_LockEntry]:
    """Parse a hashed requirements lock, such as one exported by ``uv export``."""
    entries: list[tuple[str, str, str | None, set[str]]] = []
    for line in lock.decode("utf-8").splitlines():
        stripped = line.strip().rstrip("\\").strip()
        if not stripped or stripped.startswith("#"):
            continue
        head, *hashes = re.split(r"\s+(?=--hash=)", stripped)
        if not line[0].isspace():
            requirement, _, marker = head.partition(";")
            match = re.match(r"[A-Za-z0-9][A-Za-z0-9._-]*", requirement)
            if match is None:
                raise ProvisioningError(f"Unsupported requirements lock line: {line!r}")
            entries.append(
                (
                    applications.canonical_name(match[0]),
                    requirement.strip(),
                    marker.strip() or None,
                    set(hashes),
                )
            )
        elif head.startswith("--hash=") and entries:
            entries[-1][3].update((head, *hashes))
        else:
            raise ProvisioningError(f"Unsupported requirements lock line: {line!r}")
    return [
        _LockEntry(name, requirement, marker, frozenset(hashes))
        for name, requirement, marker, hashes in entries
    ]


def _marker_environment(python: str | None = None) -> dict[str, str]:
    """Marker values for this host, optionally for another Python version."""
    environment = {key: str(value) for key, value in default_environment().items()}
    if python is not None:
        environment["python_full_version"] = python
        environment["python_version"] = ".".join(python.split(".")[:2])
    return environment


def _resolve_lock(
    lock: bytes, environment: Mapping[str, str]
) -> dict[str, tuple[str, frozenset[str]]]:
    """Select the requirements of a lock that apply to one target interpreter."""
    selected: dict[str, tuple[str, frozenset[str]]] = {}
    for entry in _lock_entries(lock):
        if entry.marker and not Marker(entry.marker).evaluate(dict(environment)):
            continue
        if entry.name in selected:
            raise ProvisioningError(
                f"Requirements lock selects {entry.name!r} more than once for this "
                "interpreter."
            )
        selected[entry.name] = (entry.requirement, entry.hashes)
    return selected


def _merge_locks(
    resolved: Sequence[Mapping[str, tuple[str, frozenset[str]]]],
) -> bytes:
    merged: dict[str, tuple[str, frozenset[str]]] = {}
    for lock in resolved:
        for name, (requirement, hashes) in lock.items():
            previous = merged.get(name)
            merged[name] = (
                requirement,
                hashes | (previous[1] if previous else frozenset()),
            )
    return "".join(
        requirement + "".join(f" \\\n    {item}" for item in sorted(hashes)) + "\n"
        for _, (requirement, hashes) in sorted(merged.items())
    ).encode("utf-8")


def _minimal_partition(
    count: int, compatible: Callable[[int, int], bool]
) -> list[list[int]]:
    """Partition items into the fewest mutually compatible groups, in item order."""
    groups: list[list[int]] = []

    def assign(item: int, limit: int) -> bool:
        if item == count:
            return True
        for group in groups:
            if all(compatible(item, other) for other in group):
                group.append(item)
                if assign(item + 1, limit):
                    return True
                group.pop()
        if len(groups) < limit:
            groups.append([item])
            if assign(item + 1, limit):
                return True
            groups.pop()
        return False

    for limit in range(1, count + 1):
        if assign(0, limit):
            return groups
    return groups


def _current_interpreter() -> Path:
    if getattr(sys, "frozen", False):
        raise ProvisioningError(
            "--use-current needs a Python installation of the application, not a "
            "standalone executable."
        )
    conda = os.environ.get("CONDA_PREFIX") or ""
    in_conda = bool(conda) and Path(conda).resolve() == Path(sys.prefix).resolve()
    if sys.prefix == sys.base_prefix and not in_conda:
        raise ProvisioningError(
            "--use-current installs packages into the active environment; activate a "
            "virtual or conda environment first, rather than modifying the base "
            f"interpreter at {sys.prefix}."
        )
    return Path(sys.executable)


def _python_versions(plan: ProvisionPlan) -> list[str]:
    versions = plan.implementation.get("python_versions")
    if versions is None:
        return [".".join(str(plan.implementation.get("python", "")).split(".")[:2])]
    return list(versions)


def _share_installations(
    plans: Sequence[ProvisionPlan],
    managed: Path,
    *,
    use_current: bool,
    allow_multiple: bool,
) -> list[ProvisionPlan]:
    """Bind compatible Python environments to shared installations.

    Plans with the same installation policy whose locks select the same version of
    every shared package are grouped into the fewest installations, leaving other
    plans unchanged. With ``use_current``, the largest group supported by the active
    interpreter is installed into the active environment.
    """

    def policy(index: int, with_python: bool) -> str:
        plan = plans[index]
        value = {
            key: item
            for key, item in plan.identity.items()
            if key not in {"lock", "definition"}
        }
        value["setup"] = plan.implementation.get("setup", [])
        if with_python:
            value["python"] = plan.implementation.get("python")
        return json.dumps(value, sort_keys=True)

    def partition(
        indices: Sequence[int],
        with_python: bool,
        target: Callable[[int], Mapping[str, str]],
    ) -> list[list[int]]:
        buckets: dict[str, list[int]] = {}
        for index in indices:
            buckets.setdefault(policy(index, with_python), []).append(index)
        groups = []
        for members in buckets.values():
            environment = target(members[0])
            resolved = [
                _resolve_lock(plans[index].requirements or b"", environment)
                for index in members
            ]

            def compatible(a: int, b: int) -> bool:
                return all(
                    resolved[a][name][0] == resolved[b][name][0]
                    for name in resolved[a].keys() & resolved[b].keys()
                )

            for group in _minimal_partition(len(members), compatible):
                groups.append(sorted(members[item] for item in group))
        return sorted(groups, key=lambda group: group[0])

    def names(group: Sequence[int]) -> str:
        return ", ".join(plans[index].name for index in group)

    remaining = [
        index
        for index, plan in enumerate(plans)
        if plan.provider is not None and plan.provider.python_only
    ]
    current_group: list[int] | None = None
    interpreter = None
    current_environment = _marker_environment()
    if use_current:
        interpreter = _current_interpreter()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        supported = [i for i in remaining if version in _python_versions(plans[i])]
        unsupported = [i for i in remaining if i not in supported]
        if not supported or (unsupported and not allow_multiple):
            raise ProvisioningError(
                f"The active Python {version} is not supported by the locks of: "
                + ", ".join(
                    f"{plans[i].name} ({', '.join(_python_versions(plans[i]))})"
                    for i in unsupported
                )
                + ". Activate an environment with a supported Python version"
                + ("." if not supported else ", or use --all-python.")
            )
        candidates = partition(supported, False, lambda _: current_environment)
        current_group = max(candidates, key=len)
        remaining = [i for i in remaining if i not in current_group]
    groups = partition(
        remaining,
        True,
        lambda index: _marker_environment(str(plans[index].implementation.get("python"))),
    )
    if not allow_multiple and len(groups) > (0 if use_current else 1):
        conflicting = ([current_group] if current_group else []) + groups
        raise ProvisioningError(
            "These environments cannot share one Python installation because their "
            "locks conflict: "
            + "; ".join(f"[{names(group)}]" for group in conflicting)
            + ". Provision them separately, or use --all-python to provision the "
            "fewest installations needed."
        )
    result = list(plans)
    for group in ([current_group] if current_group else []) + groups:
        members = [plans[index] for index in group]
        current = group is current_group
        if not current and len({plan.fingerprint for plan in members}) == 1:
            for index, plan in zip(group, members):
                result[index] = replace(plan, shared_by=tuple(p.name for p in members))
            continue
        first = members[0]
        python = (
            platform.python_version()
            if current
            else str(first.implementation.get("python"))
        )
        locks = list(dict.fromkeys(plan.requirements or b"" for plan in members))
        lock = (
            locks[0]
            if len(locks) == 1
            else _merge_locks(
                [
                    _resolve_lock(
                        item,
                        current_environment if current else _marker_environment(python),
                    )
                    for item in locks
                ]
            )
        )
        identity = {
            **{
                key: value
                for key, value in first.identity.items()
                if key not in {"lock", "definition"}
                and not (current and key == "application_packages")
            },
            "definition": {
                "python": python,
                "setup": first.implementation.get("setup", []),
            },
            "lock": hashlib.sha256(lock).hexdigest(),
            "current_environment": str(interpreter) if current else None,
        }
        fingerprint = hashlib.sha256(
            json.dumps(identity, sort_keys=True).encode()
        ).hexdigest()[:20]
        for index, plan in zip(group, members):
            assert plan.provider is not None
            if current:
                if not isinstance(plan.provider, UVProvisioner):
                    raise ProvisioningError(
                        f"The {plan.method!r} implementation of {plan.name!r} cannot "
                        "install into the active environment."
                    )
                plan.provider.interpreter = interpreter
            result[index] = replace(
                plan,
                fingerprint=fingerprint,
                prefix=(
                    Path(sys.prefix)
                    if current
                    else plan.provider.installation_prefix(managed, fingerprint)
                ),
                requirements=lock,
                application_packages=() if current else plan.application_packages,
                identity=identity,
                current_environment=current,
                shared_by=tuple(p.name for p in members),
            )
    return result


def _record_resolution(
    app: BaseApp,
    plan: ProvisionPlan,
    verification: Any = None,
    application_packages: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Persist a portable recipe snapshot separately for each environment binding."""
    assert plan.record_root is not None
    record = {
        "schema_version": 1,
        "environment": {"name": plan.name, "specifiers": plan.specifiers},
        "source": plan.source,
        "selection_source": plan.selection_source,
        **({"with_method_specifier": True} if plan.with_method_specifier else {}),
        "catalogue_application": {"package": app.package_name, "version": app.version},
        "installation": {
            "id": plan.installation,
            **(
                {
                    "development": True,
                    "editable_sources": [
                        source.provenance() for source in plan.editable_sources
                    ],
                }
                if plan.editable_sources
                else {}
            ),
            "fingerprint": plan.fingerprint,
            "method": plan.method,
            "managed": plan.managed,
            "prefix": str(plan.prefix) if plan.prefix else None,
            **({"current_environment": True} if plan.current_environment else {}),
            **({"shared_by": list(plan.shared_by)} if len(plan.shared_by) > 1 else {}),
            "platform": [platform.system(), platform.machine()],
            "tool_version": plan.provider.tool_version if plan.provider else None,
            "implementation": plan.provider.identity() if plan.provider else None,
            "application_packages": list(application_packages),
            "requirements_sha256": (
                hashlib.sha256(plan.requirements).hexdigest()
                if plan.requirements is not None
                else None
            ),
            "definition": plan.implementation,
            "requirements_lock": (
                plan.requirements.decode("utf-8")
                if plan.requirements is not None
                else None
            ),
            **(
                {
                    "python_requirements_sha256": hashlib.sha256(
                        plan.provider.python_requirements
                    ).hexdigest(),
                    "python_requirements_lock": plan.provider.python_requirements.decode(
                        "utf-8"
                    ),
                }
                if isinstance(plan.provider, MicromambaProvisioner)
                and plan.provider.python_requirements is not None
                else {}
            ),
        },
        "verification": (
            asdict(verification)
            if is_dataclass(verification) and not isinstance(verification, type)
            else verification if isinstance(verification, dict) else None
        ),
    }
    directory = plan.record_root / "resolutions"
    directory.mkdir(parents=True, exist_ok=True)
    # Normalise dataclass tuples so the SDK result exactly matches the JSON artifact.
    record = json.loads(json.dumps(record))
    digest = hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()[:20]
    path = directory / f"{plan.name}-{digest}.json"
    with tempfile.NamedTemporaryFile(dir=directory, delete=False) as temporary:
        temporary.write((json.dumps(record, indent=2) + "\n").encode("utf-8"))
        temporary_path = Path(temporary.name)
    try:
        os.replace(temporary_path, path)
    finally:
        temporary_path.unlink(missing_ok=True)
    return {"resolution": record, "resolution_file": str(path)}


def apply_plan(
    app: BaseApp,
    plan: ProvisionPlan,
    *,
    uv_executable: str | Path | None = None,
    micromamba_executable: str | Path | None = None,
    replace: bool = False,
    variables: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Common binding lifecycle; implementation objects own installation policy."""
    provider = plan.provider
    if provider is None or provider.app is not app:
        raise ProvisioningError("The plan has no implementation for this application.")
    if isinstance(provider, MicromambaProvisioner):
        provider.micromamba_executable = micromamba_executable
    environment = provider.get_environment(plan.prefix)
    if plan.site is not None:
        environment.site = plan.site
    if plan.with_method_specifier:
        environment.specifiers = {**environment.specifiers, "method": plan.method}
    existing_matches = [
        item
        for item in app.envs.get_all(name=plan.name)
        if item.specifiers == plan.specifiers
    ]
    if len(existing_matches) > 1:
        raise ProvisioningError(
            f"Multiple equivalent environments match {plan.name!r} "
            f"with specifiers {plan.specifiers!r}; resolve the ambiguity first."
        )
    existing = existing_matches[0] if existing_matches else None
    same = (
        existing is not None
        and existing == environment
        and existing.secrets == environment.secrets
    )
    if existing is not None and not same and not replace:
        raise ProvisioningError(
            f"Environment {plan.name!r} already has a different definition; use --replace."
        )
    assert plan.record_root is not None
    lock_name = (
        plan.prefix.name
        if plan.prefix and not plan.current_environment
        else f"{plan.method}-{plan.fingerprint}"
    )
    with exclusive_lock(plan.record_root / "locks" / f"{lock_name}.lock"):
        with validation_failures_as_warnings(()) as validation_warnings:
            installed = provider.install(
                plan, environment, reuse_definition=same, uv_executable=uv_executable
            )
        record = _record_resolution(
            app, plan, installed.verification, installed.application_packages
        )
        environment.provisioning = record["resolution"]
        app.save_env(environment, file_name=provider.file_name, replace=replace or same)
        app._load_template_components("environments")
    return {
        **plan.summary(),
        "status": installed.status,
        "verified": installed.verified,
        **({"warnings": validation_warnings} if validation_warnings else {}),
        **record,
    }


def _check_validation_warning_names(
    app: BaseApp, plans: Sequence[ProvisionPlan], names: Sequence[str]
) -> None:
    planned = {app.canonical_environment_name(plan.name) for plan in plans}
    if unknown := sorted(
        name for name in set(names) if app.canonical_environment_name(name) not in planned
    ):
        raise ProvisioningError(
            "Validation warnings were requested for environments that are not being "
            f"provisioned: {', '.join(unknown)}."
        )


def provision_environments(
    app: BaseApp,
    source: str | Path = BUILTIN_CATALOGUE,
    *,
    dry_run: bool = False,
    uv_executable: str | Path | None = None,
    micromamba_executable: str | Path | None = None,
    replace: bool = False,
    warn_on_validation_failure: Sequence[str] = (),
    **options: Any,
) -> list[dict[str, Any]]:
    """Plan and apply environment provisioning.

    Validator failures of check commands for environments named in
    ``warn_on_validation_failure`` are reported as warnings instead of errors.
    """
    plans = plan_environments(app, source, **options)
    _check_validation_warning_names(app, plans, warn_on_validation_failure)
    if dry_run:
        return [plan.summary() for plan in plans]
    with validation_failures_as_warnings(warn_on_validation_failure):
        return [
            apply_plan(
                app,
                plan,
                uv_executable=uv_executable,
                micromamba_executable=micromamba_executable,
                replace=replace,
                variables=options.get("variables"),
            )
            for plan in plans
        ]


def _environment_provisioning_record(environment: Environment) -> Mapping[str, Any]:
    record = environment.provisioning
    return record if isinstance(record, Mapping) else {}


def _reprovision_command(
    app: BaseApp, environment: Environment, record: Mapping[str, Any]
) -> str:
    arguments = [
        app.package_name,
        "env",
        "provision",
        environment.name,
        "--replace",
    ]
    source = record.get("selection_source") or record.get("source")
    if isinstance(source, str) and source.startswith(FROM_FILE_PREFIX):
        arguments.extend(["--from-file", source.removeprefix(FROM_FILE_PREFIX)])
    elif isinstance(source, str) and source != BUILTIN_CATALOGUE:
        arguments.extend(["--source", source])
    installation = record.get("installation")
    method = installation.get("method") if isinstance(installation, Mapping) else None
    if isinstance(method, str) and not record.get("with_method_specifier"):
        arguments.extend(["--method", method])
    definition = (
        installation.get("definition") if isinstance(installation, Mapping) else None
    )
    if isinstance(definition, Mapping) and definition.get("in_place") is True:
        arguments.append("--in-place")
    for key, value in sorted(environment.specifiers.items()):
        if key == "method" and record.get("with_method_specifier"):
            arguments.extend(["--method", value, "--with-method-specifier"])
            continue
        arguments.extend(["--specifier", key, value])

    shell = app.config.default_shell
    if shell == "bash":
        return shlex.join(arguments)
    if shell == "powershell":
        quoted = ["'" + value.replace("'", "''") + "'" for value in arguments]
        return "& " + " ".join(quoted)
    return shlex.join(arguments)


def environment_status(app: BaseApp) -> list[dict[str, Any]]:
    """Report application-verified registrations against this app and SDK version.

    Provisioned external environments without application versions are reported with
    status ``"external"`` and no installed versions.
    """
    from .applications import engine_version

    current_versions = {
        "application": app.version,
        "hpcflow": engine_version,
    }
    results = []
    for environment in app.envs:
        record = _environment_provisioning_record(environment)
        verification = record.get("verification")
        installed_versions = {
            "application": (
                verification.get("application_version")
                if isinstance(verification, Mapping)
                else None
            ),
            "hpcflow": (
                verification.get("hpcflow_version")
                if isinstance(verification, Mapping)
                else None
            ),
        }
        if not any(isinstance(version, str) for version in installed_versions.values()):
            if record and not environment.provisioning_managed:
                # No application versions to compare; report it rather than omit it.
                results.append(
                    {
                        "environment": environment.name,
                        "specifiers": dict(environment.specifiers),
                        "status": "external",
                        "installed_versions": None,
                        "current_versions": current_versions,
                        "reprovision_command": None,
                        "note": (
                            "Uses existing software in place; changes to it are not "
                            "tracked."
                        ),
                    }
                )
            continue
        stale = any(
            isinstance(installed_versions[key], str)
            and installed_versions[key] != current_versions[key]
            for key in current_versions
        )
        unknown = any(
            not isinstance(installed_versions[key], str) for key in current_versions
        )
        results.append(
            {
                "environment": environment.name,
                "specifiers": dict(environment.specifiers),
                "status": "stale" if stale else "unknown" if unknown else "current",
                "installed_versions": installed_versions,
                "current_versions": current_versions,
                "reprovision_command": (
                    _reprovision_command(app, environment, record) if stale else None
                ),
                **(
                    {
                        "note": (
                            "Repeat any original --var options; their values are not "
                            "stored in environment records."
                        )
                    }
                    if stale
                    else {}
                ),
            }
        )
    return results


def _path_key(path: str | Path) -> str:
    return os.path.normcase(str(Path(path).expanduser().resolve()))


def _registered_installation_prefixes(app: BaseApp) -> set[str]:
    prefixes = set()
    for environment in app.envs:
        installation = _environment_provisioning_record(environment).get("installation")
        if isinstance(installation, Mapping) and isinstance(
            installation.get("prefix"), str
        ):
            prefixes.add(_path_key(installation["prefix"]))
    return prefixes


def clean_installations(
    app: BaseApp,
    root: str | Path | None = None,
    *,
    apply: bool = False,
) -> dict[str, list[str]]:
    """Preview or remove recorded, unregistered installations under one root.

    Only direct child directories of ``ROOT/envs`` referenced by this application's
    resolution records are eligible. Unknown directories and registrations pointing
    to another root are never removed.
    """
    managed = (
        Path(root).expanduser().resolve()
        if root is not None
        else (app.user_data_dir / "provisioning").resolve()
    )
    envs_dir = managed / "envs"
    resolutions_dir = managed / "resolutions"
    result: dict[str, list[str]] = {
        "would_remove": [],
        "removed": [],
        "retained": [],
    }
    if envs_dir.is_symlink() or resolutions_dir.is_symlink():
        raise ProvisioningError("Refusing to clean through a symbolic-link directory.")
    if not envs_dir.exists():
        return result
    if not envs_dir.is_dir():
        raise ProvisioningError(f"Installation path is not a directory: {envs_dir}")

    candidates: set[Path] = set()
    if resolutions_dir.exists():
        if not resolutions_dir.is_dir():
            raise ProvisioningError(
                f"Resolution path is not a directory: {resolutions_dir}"
            )
        for path in sorted(resolutions_dir.glob("*.json")):
            if path.is_symlink():
                continue
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise ProvisioningError(
                    f"Could not read resolution record {path}: {exc}"
                ) from exc
            if not isinstance(record, dict):
                raise ProvisioningError(f"Invalid resolution record: {path}")
            catalogue_app = record.get("catalogue_application")
            installation = record.get("installation")
            if (
                not isinstance(catalogue_app, dict)
                or catalogue_app.get("package") != app.package_name
                or not isinstance(installation, dict)
            ):
                continue
            prefix = installation.get("prefix")
            method = installation.get("method")
            fingerprint = installation.get("fingerprint")
            if (
                not isinstance(prefix, str)
                or not isinstance(method, str)
                or not re.fullmatch(r"[0-9a-f]{20}", str(fingerprint))
            ):
                continue
            candidate = Path(prefix).expanduser()
            if (
                candidate.name != f"{method}-{fingerprint}"
                or candidate.parent.resolve() != envs_dir.resolve()
                or candidate.is_symlink()
                or not candidate.is_dir()
            ):
                continue
            candidates.add(candidate)

    referenced = _registered_installation_prefixes(app)
    for candidate in sorted(candidates):
        if _path_key(candidate) in referenced:
            result["retained"].append(str(candidate))
            continue
        if not apply:
            result["would_remove"].append(str(candidate))
            continue
        lock_name = candidate.name
        with exclusive_lock(managed / "locks" / f"{lock_name}.lock"):
            if (
                candidate.is_symlink()
                or candidate.parent.resolve() != envs_dir.resolve()
                or not candidate.is_dir()
            ):
                raise ProvisioningError(
                    f"Installation changed while cleaning; refusing to remove {candidate}."
                )
            if _path_key(candidate) in _registered_installation_prefixes(app):
                result["retained"].append(str(candidate))
                continue
            remove_tree(candidate)
            result["removed"].append(str(candidate))
    return result


def setup_site(
    app: BaseApp,
    site: str,
    *,
    profile: str | Path | None = None,
    dry_run: bool = False,
    variables: Mapping[str, str] | None = None,
    uv_executable: str | Path | None = None,
    micromamba_executable: str | Path | None = None,
    replace: bool = False,
    root: str | Path | None = None,
    editable: Sequence[str | Path] = (),
    wheels: Sequence[str | Path] = (),
    python_check_timeout: float | None = None,
    warn_on_validation_failure: Sequence[str] = (),
    on_progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Import site configuration and apply its optional plan plus catalogue Python suite.

    Validator failures of check commands for environments named in
    ``warn_on_validation_failure`` are reported as warnings instead of errors.
    """
    if python_check_timeout is not None:
        validate_python_check_timeout(python_check_timeout)
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", site):
        raise ProvisioningError("Invalid site name.")
    configured_site_profiles_dir = app.config.get("site_profiles_dir", default=None)
    site_profiles_dir = (
        configured_site_profiles_dir or app.site_profiles_dir if profile is None else None
    )
    site_revision = (
        _resolve_site_revision(site_profiles_dir)
        if site_profiles_dir is not None
        else None
    )
    resolved_site_profiles_dir = (
        _site_profiles_dir_at_commit(site_profiles_dir, site_revision.get("commit"))
        if site_profiles_dir is not None and site_revision is not None
        else site_profiles_dir
    )
    if resolved_site_profiles_dir is not None:
        source = _site_profile_source(resolved_site_profiles_dir, site, "config.yaml")
    else:
        source = (
            str(profile)
            if profile is not None
            else app.resolve_import_path(site + ".yaml", remote=True)
        )
    profile_variables = dict(variables or {})
    try:
        data = _mapping(
            read_YAML_file(source, variables=profile_variables), "Site profile"
        )
    except MissingVariableSubstitutionError as exc:
        raise ProvisioningError(str(exc)) from exc
    if resolved_site_profiles_dir is not None:
        metadata_source = _site_profile_source(
            resolved_site_profiles_dir, site, "site.yaml"
        )
        metadata = _mapping(read_YAML_file(metadata_source), "Site metadata")
        if metadata.get("id") != site:
            raise ProvisioningError(f"Site metadata identifier does not match {site!r}.")
        _check_site_requirements(app, site, metadata.get("requires", []))
    else:
        site_revision = None
        _check_site_requirements(app, site, data.get("requires", []))
        revision = data.get("site_revision")
        if isinstance(revision, dict):
            reference = revision.get("reference")
            commit = revision.get("commit")
            if isinstance(reference, str) and (
                commit is None
                or isinstance(commit, str)
                and re.fullmatch(r"[0-9a-fA-F]{40}", commit)
            ):
                site_revision = {
                    "reference": reference,
                    "commit": commit.lower() if isinstance(commit, str) else None,
                }
                if isinstance(revision.get("dirty"), bool):
                    site_revision["dirty"] = revision["dirty"]
    provisioning = (
        {"source": "environments.yaml"}
        if resolved_site_profiles_dir is not None
        else _mapping(data.get("provisioning", {}), "provisioning")
    )
    if set(provisioning) - {"source", "prefer", "environments", "requirements"}:
        raise ProvisioningError("Unknown site provisioning settings.")
    plans = []
    if provisioning:
        reference = provisioning.get("source")
        if not isinstance(reference, str):
            raise ProvisioningError(
                "Site provisioning requires a relative source manifest."
            )
        plans = plan_environments(
            app,
            (
                reference
                if reference.startswith("builtin://")
                else relative_source(source, reference)
            ),
            requirements=_mapping(provisioning.get("requirements", {}), "requirements"),
            names=_strings(provisioning.get("environments", []), "environments"),
            prefer=_strings(
                provisioning.get(
                    "prefer",
                    ["uv", "micromamba", "docker", "apptainer", "singularity", "import"],
                ),
                "prefer",
            ),
            variables=variables,
            root=root,
            editable=editable,
            wheels=wheels,
            include_catalogue_python=True,
            python_check_timeout=python_check_timeout,
        )
    if not plans and (editable or wheels):
        raise ProvisioningError(
            "Application source overrides require a site provisioning plan with a UV implementation."
        )
    _check_validation_warning_names(app, plans, warn_on_validation_failure)
    result = {
        "site": site,
        "profile": source,
        **({"site_revision": site_revision} if site_revision is not None else {}),
        "configuration_only": not bool(plans),
        "environments": [plan.summary() for plan in plans],
    }
    if dry_run:
        return result

    previous_sources = list(app.config.environment_sources)
    app.config.import_from_file(source, rename=False, variables=profile_variables)
    sources = list(app.config.environment_sources)
    for previous in previous_sources:
        if previous not in sources:
            sources.append(previous)
    app.config.set("environment_sources", [str(path) for path in sources], quiet=True)
    app.config.save()
    environments = []
    for index, plan in enumerate(plans, start=1):
        message = f"[{index}/{len(plans)}] Provisioning {plan.name} via {plan.method}..."
        log_provisioning_output(message)
        if on_progress is not None:
            on_progress(message)
        with validation_failures_as_warnings(warn_on_validation_failure):
            environments.append(
                apply_plan(
                    app,
                    plan,
                    uv_executable=uv_executable,
                    micromamba_executable=micromamba_executable,
                    replace=replace,
                    variables=variables,
                )
            )
    result["environments"] = environments
    return result


def _site_profile_source(directory: str, site: str, filename: str) -> str:
    if "://" in directory:
        return f"{directory.rstrip('/')}/{site}/{filename}"
    return str(Path(directory) / site / filename)


def _check_site_requirements(app: BaseApp, site: str, raw_requirements: Any) -> None:
    if not isinstance(raw_requirements, list) or not all(
        isinstance(item, str) for item in raw_requirements
    ):
        raise ProvisioningError(
            "Site metadata 'requires' must be a list of requirements."
        )
    for raw_requirement in raw_requirements:
        try:
            requirement = Requirement(raw_requirement)
        except InvalidRequirement as exc:
            raise ProvisioningError(
                f"Invalid site compatibility requirement {raw_requirement!r}."
            ) from exc
        if requirement.url is not None or not requirement.specifier:
            raise ProvisioningError(
                "Site compatibility requirements must include version specifiers."
            )
        if requirement.marker is not None and not requirement.marker.evaluate():
            continue
        try:
            if canonicalize_name(requirement.name) == canonicalize_name(app.package_name):
                installed = app.version
            else:
                installed = distribution_version(requirement.name)
            installed_version = Version(installed)
        except PackageNotFoundError as exc:
            raise ProvisioningError(
                f"Site {site!r} requires {requirement}, but "
                f"{requirement.name!r} is not installed."
            ) from exc
        except InvalidVersion as exc:
            raise ProvisioningError(
                f"Cannot check {requirement}: installed version "
                f"{installed!r} is not a valid version."
            ) from exc
        if not requirement.specifier.contains(installed_version, prereleases=True):
            raise ProvisioningError(
                f"Site {site!r} requires {requirement}; found "
                f"{requirement.name} {installed_version}."
            )


def _resolve_site_revision(directory: str) -> dict[str, str | bool | None]:
    parts = urlsplit(directory)
    path_parts = parts.path.strip("/").split("/")
    if (
        parts.hostname != "raw.githubusercontent.com"
        or len(path_parts) < 4
        or path_parts[-1] != "sites"
    ):
        return {"reference": directory, "commit": None}
    owner, repository = path_parts[:2]
    reference = "/".join(path_parts[2:-1])
    if re.fullmatch(r"[0-9a-fA-F]{40}", reference):
        return {"reference": reference, "commit": reference.lower()}
    api_url = (
        f"https://api.github.com/repos/{owner}/{repository}/commits/"
        f"{quote(reference, safe='')}"
    )
    request = Request(api_url, headers={"Accept": "application/vnd.github+json"})
    try:
        with urlopen(request, timeout=15) as response:
            payload = json.loads(response.read())
    except (OSError, json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
        raise ProvisioningError(
            f"Unable to resolve site revision {reference!r} to a commit."
        ) from exc
    commit = payload.get("sha") if isinstance(payload, dict) else None
    if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", commit):
        raise ProvisioningError(
            f"GitHub returned no commit for site revision {reference!r}."
        )
    return {"reference": reference, "commit": commit.lower()}


def _site_profiles_dir_at_commit(directory: str, commit: str | bool | None) -> str:
    if not isinstance(commit, str):
        return directory
    parts = urlsplit(directory)
    path_parts = parts.path.strip("/").split("/")
    if (
        parts.hostname != "raw.githubusercontent.com"
        or len(path_parts) < 4
        or path_parts[-1] != "sites"
    ):
        return directory
    owner, repository = path_parts[:2]
    return parts._replace(path=f"/{owner}/{repository}/{commit}/sites").geturl()
