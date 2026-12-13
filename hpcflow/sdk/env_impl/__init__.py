"""Declarative, site-selectable environment provisioning.

Definitions describe desired environments; installation records are stored
separately from the specifiers used to select an execution environment.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass
import hashlib
import json
import os
import platform
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile
from typing import TYPE_CHECKING, Any, Mapping, Sequence


from hpcflow.sdk.core.utils import read_YAML_file, read_YAML_str
from hpcflow.sdk.environment_checks import check_python_environment
from hpcflow.sdk.submission.shells import get_shell
from .uv import UV_VERSION, ensure_uv, exclusive_lock
from .editable import EditableSource, resolve_sources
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


class ProvisioningError(RuntimeError):
    """A plan cannot be selected, installed, verified or registered."""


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

    def summary(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "method": self.method,
            "specifiers": self.specifiers,
            "fingerprint": self.fingerprint,
            "prefix": str(self.prefix) if self.prefix else None,
            "installation": self.installation,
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
    prefer: Sequence[str] = ("uv", "docker", "import"),
    variables: Mapping[str, str] | None = None,
    remote: bool = False,
    root: str | Path | None = None,
    editable: Sequence[str | Path] = (),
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
    except ValueError as exc:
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
            if candidate not in ("uv", "docker", "import") or candidate not in choices:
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
        lock_bytes = None
        if backend == "uv":
            if set(implementation) - {
                "python",
                "requirements",
                "check_imports",
                "platforms",
                "setup",
                "verify_application",
            }:
                raise ProvisioningError(f"Unknown UV settings for {name}.")
            for key in ("python", "requirements"):
                if (
                    not isinstance(implementation.get(key), str)
                    or not implementation[key]
                ):
                    raise ProvisioningError(f"UV {key} must be a nonempty string.")
            _strings(implementation.get("check_imports", []), "check_imports")
            for module in implementation.get("check_imports", []):
                if not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", module):
                    raise ProvisioningError(f"Invalid check import: {module!r}")
            if not isinstance(implementation.get("verify_application", True), bool):
                raise ProvisioningError("verify_application must be a boolean.")
            implementation["setup"] = [
                *_strings(definition.get("setup", []), "setup"),
                *_strings(implementation.get("setup", []), "setup"),
            ]

            path = relative_source(definition_source, implementation["requirements"])
            lock_bytes = read_bytes(app, path)
            for line in lock_bytes.decode("utf-8").splitlines():
                stripped = line.strip()
                if stripped.startswith("-") and not stripped.startswith("--hash="):
                    raise ProvisioningError(
                        "Use a self-contained hashed requirements lock; includes and index directives are not supported."
                    )
        elif backend == "docker":
            from .docker import validate

            implementation["setup"] = [
                *_strings(definition.get("setup", []), "setup"),
                *_strings(implementation.get("setup", []), "setup"),
            ]
            try:
                validate(implementation)
            except ValueError as exc:
                raise ProvisioningError(str(exc)) from exc
        else:
            if set(implementation) - {"source", "platforms", "setup"} or not isinstance(
                implementation.get("source"), str
            ):
                raise ProvisioningError(
                    "An import implementation requires a relative source path and optional platforms/setup."
                )
            implementation["source"] = relative_source(
                definition_source, implementation["source"]
            )
            # Resolve only the selected recipe, leaving unrelated variables untouched.
            recipe = _read_recipe(
                app, implementation["source"], name, specifiers, variables or {}
            )
            app.EnvironmentsList.from_json_like([recipe], shared_data=app._shared_data)
            implementation["recipe"] = recipe
            implementation["setup"] = [
                *_strings(definition.get("setup", []), "setup"),
                *_strings(implementation.get("setup", []), "setup"),
            ]
        identity: dict[str, Any] = {
            "method": backend,
            "definition": {
                key: value
                for key, value in implementation.items()
                if key
                not in {
                    "requirements",
                    "check_imports",
                    "verify_application",
                    "platforms",
                }
            },
            "system": [platform.system(), platform.machine()],
            "lock": (
                hashlib.sha256(lock_bytes).hexdigest() if lock_bytes is not None else None
            ),
            "uv": UV_VERSION if backend == "uv" else None,
            "application": (
                [app.package_name, app.version]
                if backend == "uv" and implementation.get("verify_application", True)
                else None
            ),
        }
        selected_sources = editable_sources if backend == "uv" else ()
        if selected_sources:
            identity["editable_sources"] = [
                source.identity() for source in selected_sources
            ]
        fingerprint = hashlib.sha256(
            json.dumps(identity, sort_keys=True).encode()
        ).hexdigest()[:20]
        prefix = managed / "envs" / f"uv-{fingerprint}" if backend == "uv" else None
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
            )
        )
    if editable_sources and not any(plan.editable_sources for plan in plans):
        raise ProvisioningError(
            "Editable source options require at least one UV implementation."
        )
    return plans


def _run(app: BaseApp, command: list[str], setup: Sequence[str], root: Path) -> None:
    """Run checked argument vectors, using the selected site shell when setup is needed."""
    process_environment = {
        **os.environ,
        "UV_CACHE_DIR": str(root / "cache"),
        "UV_PYTHON_INSTALL_DIR": str(root / "python"),
    }
    if not setup:
        subprocess.run(command, check=True, timeout=1800, env=process_environment)
        return
    shell = app.config.default_shell
    if shell not in ("bash", "powershell"):
        raise ProvisioningError("UV provisioning setup supports Bash or PowerShell.")
    quoted = " ".join(
        shlex.quote(arg) if shell == "bash" else "'" + arg.replace("'", "''") + "'"
        for arg in command
    )
    if shell == "bash":
        contents = "set -e\n" + "\n".join(setup) + "\n" + quoted
    else:
        contents = "$ErrorActionPreference='Stop'\n$LASTEXITCODE=0\n"
        contents += "\nif ($LASTEXITCODE) {exit $LASTEXITCODE}\n".join(setup)
        contents += (
            "\nif ($LASTEXITCODE) {exit $LASTEXITCODE}\n& "
            + quoted
            + "\nexit $LASTEXITCODE\n"
        )
    shell_settings = app.config.shells.get(shell)
    settings = shell_settings["defaults"] if shell_settings is not None else {}
    with tempfile.TemporaryDirectory(dir=root, prefix="launch-") as temporary:
        path = Path(temporary) / ("install.sh" if shell == "bash" else "install.ps1")
        path.write_text(contents, encoding="utf-8", newline="\n")
        subprocess.run(
            get_shell(shell, **settings).get_command_file_launch_command(str(path)),
            check=True,
            timeout=1800,
            env=process_environment,
        )


def _environment(app: BaseApp, plan: ProvisionPlan) -> Environment:
    assert plan.prefix is not None
    shell = app.config.default_shell
    if shell not in ("bash", "powershell"):
        raise ProvisioningError("UV provisioning supports Bash or PowerShell.")
    python = plan.prefix / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    command = (
        shlex.quote(str(python))
        if shell == "bash"
        else "& '" + str(python).replace("'", "''") + "'"
    )
    return app.Environment(
        name=plan.name,
        specifiers=plan.specifiers,
        setup=plan.implementation.get("setup", []),
        setup_label="uv",
        executables=[
            app.Executable(
                label="python_script",
                instances=[
                    app.ExecutableInstance(
                        command=command + ' "<<script_path>>" <<args>>',
                        num_cores=1,
                        parallel_mode=None,
                    )
                ],
            )
        ],
    )


def _install_editables(
    app: BaseApp, plan: ProvisionPlan, uv: Path, managed: Path
) -> None:
    if not plan.editable_sources:
        return
    assert plan.prefix is not None
    python = plan.prefix / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    command = [
        str(uv),
        "--no-config",
        "pip",
        "install",
        "--python",
        str(python),
        "--no-deps",
    ]
    for source in plan.editable_sources:
        command.extend(["--editable", str(source.path)])
    _run(app, command, plan.implementation.get("setup", []), managed)
    _run(
        app,
        [str(uv), "--no-config", "pip", "check", "--python", str(python)],
        plan.implementation.get("setup", []),
        managed,
    )


def _record_resolution(
    app: BaseApp, plan: ProvisionPlan, verification: Any = None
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
            "uv_version": UV_VERSION if plan.method == "uv" else None,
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
    """Provision, verify, then register; never silently fall back after a backend fails."""
    if plan.method == "docker":
        from .docker import (
            environment as docker_environment,
            provision as provision_docker,
        )

        candidate = docker_environment(
            app, plan.name, plan.specifiers, plan.implementation
        )
        existing = next(
            (
                env
                for env in app.envs
                if env.name == plan.name and env.specifiers == plan.specifiers
            ),
            None,
        )
        same = (
            existing is not None
            and existing == candidate
            and existing.secrets == candidate.secrets
        )
        if existing is not None and not same and not replace:
            raise ProvisioningError(
                f"Environment {plan.name!r} already has a different definition; use --replace."
            )
        assert plan.record_root is not None
        with exclusive_lock(
            plan.record_root / "locks" / f"docker-{plan.fingerprint}.lock"
        ):
            status, docker_verification = provision_docker(plan.implementation)
            record = _record_resolution(app, plan, docker_verification)
            candidate.provisioning = record["resolution"]
            app.save_env(
                candidate, file_name="provisioned_envs.yaml", replace=replace or same
            )
            app._load_template_components("environments")
        return {**plan.summary(), "status": status, "verified": True, **record}
    if plan.method == "import":
        recipe = _read_recipe(
            app,
            plan.implementation["source"],
            plan.name,
            plan.specifiers,
            variables or {},
        )
        if recipe != plan.implementation["recipe"]:
            raise ProvisioningError(
                "The environment recipe changed after planning; run setup again."
            )
        candidate = app.EnvironmentsList.from_json_like(
            [recipe], shared_data=app._shared_data
        )[0]
        candidate.setup = (
            *plan.implementation.get("setup", []),
            *(candidate.setup or ()),
        )
        existing = next(
            (
                env
                for env in app.envs
                if env.name == plan.name and env.specifiers == plan.specifiers
            ),
            None,
        )
        if (
            existing is not None
            and existing == candidate
            and existing.secrets == candidate.secrets
        ):
            record = _record_resolution(app, plan)
            candidate.provisioning = record["resolution"]
            app.save_env(candidate, replace=True)
            app._load_template_components("environments")
            return {**plan.summary(), "status": "reused", "verified": False, **record}
        record = _record_resolution(app, plan)
        candidate.provisioning = record["resolution"]
        app.save_env(candidate, replace=replace)
        app._load_template_components("environments")
        return {
            **plan.summary(),
            "status": "imported",
            "verified": False,
            **record,
        }
    if plan.prefix is None or plan.requirements is None:
        raise ProvisioningError("Incomplete UV plan.")
    prefix = plan.prefix
    managed = prefix.parent.parent
    environment = _environment(app, plan)
    existing = next(
        (
            item
            for item in app.envs
            if item.name == plan.name and item.specifiers == plan.specifiers
        ),
        None,
    )
    same_definition = (
        existing is not None
        and existing == environment
        and existing.secrets == environment.secrets
    )
    if existing is not None and not same_definition and not replace:
        raise ProvisioningError(
            f"Environment {plan.name!r} already has a different definition; use --replace to replace its definition."
        )
    with exclusive_lock(managed / "locks" / f"{prefix.name}.lock"):
        marker = prefix / ".hpcflow-provisioning.json"
        reuse = prefix.exists()
        if reuse:
            try:
                fingerprint = json.loads(marker.read_text(encoding="utf-8")).get(
                    "fingerprint"
                )
            except (OSError, ValueError, AttributeError):
                fingerprint = None
            if prefix.is_symlink() or fingerprint != plan.fingerprint:
                raise ProvisioningError(
                    f"Unrecognised or incomplete environment at {prefix}; refusing to overwrite it."
                )
        else:
            uv = ensure_uv(managed, uv_executable)
            prefix.parent.mkdir(parents=True, exist_ok=True)
            try:
                _run(
                    app,
                    [
                        str(uv),
                        "--no-config",
                        "venv",
                        "--python",
                        plan.implementation["python"],
                        str(prefix),
                    ],
                    plan.implementation.get("setup", []),
                    managed,
                )
                python = prefix / (
                    "Scripts/python.exe" if os.name == "nt" else "bin/python"
                )
                with tempfile.TemporaryDirectory(
                    dir=managed, prefix="requirements-"
                ) as directory:
                    lock = Path(directory) / "requirements.txt"
                    lock.write_bytes(plan.requirements)
                    _run(
                        app,
                        [
                            str(uv),
                            "--no-config",
                            "pip",
                            "sync",
                            "--python",
                            str(python),
                            "--require-hashes",
                            str(lock),
                        ],
                        plan.implementation.get("setup", []),
                        managed,
                    )
                _install_editables(app, plan, uv, managed)
                verification = check_python_environment(
                    app,
                    name=plan.name,
                    environment=environment,
                    modules=plan.implementation.get("check_imports", []),
                    expected_editable_sources={
                        source.package: str(source.path)
                        for source in plan.editable_sources
                    },
                    require_application=plan.implementation.get(
                        "verify_application", True
                    ),
                )
                marker.write_text(
                    json.dumps(
                        {
                            "fingerprint": plan.fingerprint,
                            "method": "uv",
                            "uv": UV_VERSION,
                            **(
                                {
                                    "development": True,
                                    "editable_sources": [
                                        source.identity()
                                        for source in plan.editable_sources
                                    ],
                                }
                                if plan.editable_sources
                                else {}
                            ),
                        }
                    )
                    + "\n",
                    encoding="utf-8",
                )
            except BaseException:
                # Only this newly created, content-addressed prefix is ours to remove.
                if (
                    prefix.exists()
                    and not prefix.is_symlink()
                    and prefix.resolve().parent == (managed / "envs").resolve()
                ):
                    shutil.rmtree(prefix)
                raise
        if reuse:
            if plan.editable_sources:
                uv = ensure_uv(managed, uv_executable)
                _install_editables(app, plan, uv, managed)
            verification = check_python_environment(
                app,
                name=plan.name,
                environment=environment,
                modules=plan.implementation.get("check_imports", []),
                expected_editable_sources={
                    source.package: str(source.path) for source in plan.editable_sources
                },
                require_application=plan.implementation.get("verify_application", True),
            )
        record = _record_resolution(app, plan, verification)
        environment.provisioning = record["resolution"]
        app.save_env(
            environment,
            file_name="provisioned_envs.yaml",
            replace=replace or same_definition,
        )
        app._load_template_components("environments")
    return {
        **plan.summary(),
        "status": "reused" if reuse else "created",
        "verified": True,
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
                provisioning.get("prefer", ["uv", "docker", "import"]), "prefer"
            ),
            variables=variables,
            root=root,
            editable=editable,
        )
    if not plans and editable:
        raise ProvisioningError(
            "Editable sources require a site provisioning plan with a UV implementation."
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
