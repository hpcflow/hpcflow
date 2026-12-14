"""Declarative, site-selectable environment provisioning.

Definitions describe desired environments; installation records are stored
separately from the specifiers used to select an execution environment.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass, field
import hashlib
import json
import os
import platform
from pathlib import Path
import re
import tempfile
from typing import TYPE_CHECKING, Any, Mapping, Sequence


from hpcflow.sdk.core.utils import read_YAML_file, read_YAML_str
from hpcflow.sdk.core.errors import MissingVariableSubstitutionError
from .provisioners import EnvironmentProvisioner, InstallResult, ProvisioningError
from .provisioners.uv import exclusive_lock
from .provisioners.registry import create_implementation
from .editable import EditableSource, resolve_sources
from . import applications
from .applications import ApplicationPackage
from .catalogue import (
    BUILTIN_CATALOGUE,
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

    def summary(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "method": self.method,
            "specifiers": self.specifiers,
            "fingerprint": self.fingerprint,
            "prefix": str(self.prefix) if self.prefix else None,
            "installation": self.installation,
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
        and recipe.get("name") == name
        and (recipe.get("specifiers") or {}) == specifiers
    ]
    if len(matches) != 1:
        raise ProvisioningError(
            f"Import source must contain exactly one recipe for {name!r} and its specifiers."
        )

    return _mapping(substitute(matches[0], variables), "Imported recipe")


def plan_environments(
    app: BaseApp,
    source: str | Path = BUILTIN_CATALOGUE,
    *,
    requirements: Mapping[str, Mapping[str, str]] | None = None,
    names: Sequence[str] = (),
    method: str | None = None,
    prefer: Sequence[str] = ("uv", "docker", "apptainer", "singularity", "import"),
    variables: Mapping[str, str] | None = None,
    remote: bool = False,
    root: str | Path | None = None,
    editable: Sequence[str | Path] = (),
    wheels: Sequence[str | Path] = (),
) -> list[ProvisionPlan]:
    """Resolve inputs and preferences without downloading tools or running commands."""
    source = str(app.resolve_import_path(source, remote=remote))
    try:
        editable_sources = resolve_sources(editable)
    except ValueError as exc:
        raise ProvisioningError(str(exc)) from exc
    try:
        definitions = select_definitions(
            app, source, names, requirements or {}, variables or {}
        )
    except (ValueError, MissingVariableSubstitutionError) as exc:
        raise ProvisioningError(str(exc)) from exc
    plans = []
    managed = (
        Path(root).expanduser().resolve()
        if root is not None
        else app.user_data_dir / "provisioning"
    )
    for name, definition, definition_source, installation in definitions:
        if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", name):
            raise ProvisioningError(f"Invalid environment name: {name!r}")
        if set(definition) - {"specifiers", "prefer", "implementations", "setup"}:
            raise ProvisioningError(f"Unknown environment settings for {name}.")
        specifiers = _mapping(definition.get("specifiers", {}), "specifiers")
        if any(not isinstance(value, str) for value in specifiers.values()):
            raise ProvisioningError("Specifier values must be strings.")
        choices = _mapping(definition.get("implementations"), "implementations")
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
            allowed = _strings(
                implementation.get("platforms", ["nt", "posix"]), "platforms"
            )
            if platform_matches(allowed):
                selected = candidate, implementation
                break
        if selected is None:
            raise ProvisioningError(
                f"No supported implementation for {name!r}; preferences: {preferences!r}."
            )
        backend, implementation = selected
        implementation = dict(implementation)
        implementation["setup"] = [
            *_strings(definition.get("setup", []), "setup"),
            *_strings(implementation.get("setup", []), "setup"),
        ]
        try:
            provider = create_implementation(
                app, backend, name, specifiers, implementation
            )
            lock_bytes = provider.prepare(definition_source, variables or {})
        except ValueError as exc:
            raise ProvisioningError(str(exc)) from exc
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
            for line in lock_bytes.decode("utf-8").splitlines():
                match = re.match(
                    r"^([A-Za-z0-9_.-]+)(?:\[.*?\])?\s*(?:[=<>!~@])", line.strip()
                )
                if match and applications.canonical_name(match[1]) in application_names:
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
        selected_sources = editable_sources if provider.supports_editables else ()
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
                dict(specifiers),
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
            )
        )
    if editable_sources and not any(plan.editable_sources for plan in plans):
        raise ProvisioningError(
            "Editable source options require at least one UV implementation."
        )
    if wheels and not any(
        plan.provider is not None and plan.provider.verify_application for plan in plans
    ):
        raise ProvisioningError(
            "Application wheels require a UV implementation with application verification enabled."
        )
    return plans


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
            "prefix": str(plan.prefix) if plan.prefix else None,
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
    replace: bool = False,
    variables: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Common binding lifecycle; implementation objects own installation policy."""
    provider = plan.provider
    if provider is None or provider.app is not app:
        raise ProvisioningError("The plan has no implementation for this application.")
    environment = provider.get_environment(plan.prefix)
    existing = next(
        (
            item
            for item in app.envs
            if item.name == plan.name and item.specifiers == plan.specifiers
        ),
        None,
    )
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
    lock_name = plan.prefix.name if plan.prefix else f"{plan.method}-{plan.fingerprint}"
    with exclusive_lock(plan.record_root / "locks" / f"{lock_name}.lock"):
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
        **record,
    }


def provision_environments(
    app: BaseApp,
    source: str | Path = BUILTIN_CATALOGUE,
    *,
    dry_run: bool = False,
    uv_executable: str | Path | None = None,
    replace: bool = False,
    **options: Any,
) -> list[dict[str, Any]]:
    plans = plan_environments(app, source, **options)
    if dry_run:
        return [plan.summary() for plan in plans]
    return [
        apply_plan(
            app,
            plan,
            uv_executable=uv_executable,
            replace=replace,
            variables=options.get("variables"),
        )
        for plan in plans
    ]


def setup_site(
    app: BaseApp,
    site: str,
    *,
    profile: str | Path | None = None,
    dry_run: bool = False,
    variables: Mapping[str, str] | None = None,
    uv_executable: str | Path | None = None,
    replace: bool = False,
    root: str | Path | None = None,
    editable: Sequence[str | Path] = (),
    wheels: Sequence[str | Path] = (),
) -> dict[str, Any]:
    """Import the site's existing config format and apply its optional provisioning plan."""
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", site):
        raise ProvisioningError("Invalid site name.")
    source = (
        str(profile)
        if profile is not None
        else app.resolve_import_path(site + ".yaml", remote=True)
    )
    data = _mapping(
        read_YAML_file(source, variables=dict(variables or {})), "Site profile"
    )
    provisioning = _mapping(data.get("provisioning", {}), "provisioning")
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
                    "prefer", ["uv", "docker", "apptainer", "singularity", "import"]
                ),
                "prefer",
            ),
            variables=variables,
            root=root,
            editable=editable,
            wheels=wheels,
        )
    if not plans and (editable or wheels):
        raise ProvisioningError(
            "Application source overrides require a site provisioning plan with a UV implementation."
        )
    result = {
        "site": site,
        "profile": source,
        "configuration_only": not bool(plans),
        "environments": [plan.summary() for plan in plans],
    }
    if dry_run:
        return result
    previous_sources = list(app.config.environment_sources)
    app.config.import_from_file(source, rename=False, variables=dict(variables or {}))
    sources = list(app.config.environment_sources)
    for previous in previous_sources:
        if previous not in sources:
            sources.append(previous)
    app.config.set("environment_sources", [str(path) for path in sources], quiet=True)
    app.config.save()
    result["environments"] = [
        apply_plan(
            app, plan, uv_executable=uv_executable, replace=replace, variables=variables
        )
        for plan in plans
    ]
    return result
