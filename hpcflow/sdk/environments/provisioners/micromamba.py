"""Install explicit, platform-specific conda locks with a pinned micromamba binary."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import subprocess
import tempfile
from typing import TYPE_CHECKING, Any, Mapping
from urllib.parse import urlsplit

import requests

from .base import (
    EnvironmentProvisioner,
    InstallResult,
    ProvisioningError,
    log_provisioning_output,
    run_command,
    run_validated_check_command,
    validate_check_commands,
)
from .uv import UVProvisioner, exclusive_lock, validate_requirements_lock
from .. import applications
from hpcflow.sdk.environment_checks import (
    DEFAULT_PYTHON_CHECK_TIMEOUT,
    check_python_environment,
)
from hpcflow.sdk.utils.files import remove_tree

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


MICROMAMBA_VERSION = "2.10.0-0"


def target_platform() -> str:
    system = {"Linux": "linux", "Darwin": "osx", "Windows": "win"}.get(platform.system())
    machine = {
        "AMD64": "64",
        "x86_64": "64",
        "arm64": "arm64",
        "ARM64": "arm64",
        "aarch64": "aarch64",
    }.get(platform.machine())
    if system is None or machine is None:
        raise ValueError("Micromamba does not support this platform.")
    if system == "win" and machine == "aarch64":
        machine = "arm64"
    if system == "osx" and machine == "aarch64":
        machine = "arm64"
    if system == "linux" and machine == "arm64":
        machine = "aarch64"
    return f"{system}-{machine}"


def ensure_micromamba(root: Path, executable: str | Path | None = None) -> Path:
    """Cache an official release binary, verified against a pinned SHA-256 digest."""
    if executable is not None:
        found = shutil.which(str(executable))
        if found is None:
            raise ValueError(f"Micromamba executable not found: {executable}")
        selected = Path(found).resolve()
    else:
        target = target_platform()
        asset = f"micromamba-{target}" + (".exe" if os.name == "nt" else "")
        metadata = json.loads(
            (Path(__file__).parents[2] / "data/micromamba_releases.json").read_text(
                encoding="utf-8"
            )
        )
        expected = metadata["sha256"].get(asset)
        if not expected or metadata["version"] != MICROMAMBA_VERSION:
            raise ValueError(f"No pinned micromamba binary for {target}.")
        directory = root / "tools" / "micromamba" / MICROMAMBA_VERSION / target
        selected = directory / ("micromamba.exe" if os.name == "nt" else "micromamba")
        with exclusive_lock(directory.with_suffix(".lock")):
            if not selected.is_file():
                response = requests.get(
                    f"https://github.com/mamba-org/micromamba-releases/releases/download/"
                    f"{MICROMAMBA_VERSION}/{asset}",
                    timeout=(15, 120),
                )
                response.raise_for_status()
                binary = response.content
                if hashlib.sha256(binary).hexdigest() != expected:
                    raise RuntimeError(
                        "Micromamba binary checksum mismatch; nothing installed."
                    )
                directory.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    dir=directory, delete=False
                ) as temporary:
                    temporary.write(binary)
                    temporary_path = Path(temporary.name)
                try:
                    temporary_path.chmod(0o755)
                    os.replace(temporary_path, selected)
                finally:
                    temporary_path.unlink(missing_ok=True)
    result = subprocess.run(
        [str(selected), "--version"],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    log_provisioning_output(result.stdout, result.stderr)
    result.check_returncode()
    if result.stdout.strip().split()[-1:] != [MICROMAMBA_VERSION.split("-", 1)[0]]:
        raise RuntimeError(
            f"Expected micromamba {MICROMAMBA_VERSION}; got {result.stdout.strip()!r}."
        )
    return selected


def validate_lock(lock: bytes, target: str) -> None:
    """Reject solves, wrong-platform files and unhashed package entries before install."""
    try:
        lines = lock.decode("utf-8").splitlines()
    except UnicodeDecodeError as exc:
        raise ValueError("Micromamba explicit locks must be UTF-8.") from exc
    header = False
    packages = 0
    for line in lines:
        entry = line.strip()
        if not entry:
            continue
        if entry.startswith("#"):
            if (
                entry.startswith("# platform:")
                and entry.partition(":")[2].strip() != target
            ):
                raise ValueError(
                    f"Micromamba lock targets the wrong platform (expected {target})."
                )
            continue
        if not header:
            if entry != "@EXPLICIT":
                raise ValueError(
                    "Micromamba requires an @EXPLICIT lock, not an environment YAML or solve spec."
                )
            header = True
            continue
        parsed = urlsplit(entry)
        if (
            parsed.scheme not in {"https", "file"}
            or not parsed.path.endswith((".conda", ".tar.bz2"))
            or parsed.query
            or not re.fullmatch(r"[a-fA-F0-9]{32}", parsed.fragment)
        ):
            raise ValueError(
                "Micromamba explicit lock packages need HTTPS or file URLs with MD5 hashes."
            )
        packages += 1
    if not header or not packages:
        raise ValueError("Micromamba requires a nonempty @EXPLICIT lock.")


_DIST_INFO = re.compile(r"(?:^|/)site-packages/([^/]+?)-([^/-]+)\.dist-info/")


def conda_python_distributions(prefix: Path) -> dict[str, tuple[str, str]]:
    """Map Python distributions installed by conda to their conda package and version."""
    found: dict[str, tuple[str, str]] = {}
    for path in sorted((prefix / "conda-meta").glob("*.json")):
        record = json.loads(path.read_text(encoding="utf-8"))
        for file in record.get("files", []):
            match = _DIST_INFO.search(str(file).replace("\\", "/"))
            if match:
                found[applications.canonical_name(match[1])] = (
                    str(record.get("name", path.stem)),
                    match[2],
                )
    return found


def requirement_pins(
    contents: bytes, python_version: str, markers: Mapping[str, str] | None = None
) -> dict[str, str]:
    """Return exact pins in a hashed requirements lock that apply to ``python_version``.

    Other environment markers use the current host unless given in ``markers``.
    """
    from packaging.requirements import InvalidRequirement, Requirement

    major_minor = ".".join(python_version.split(".")[:2])
    environment = {
        **(markers or {}),
        "python_version": major_minor,
        "python_full_version": python_version,
    }
    pins: dict[str, str] = {}
    for line in re.sub(r"\\\r?\n", " ", contents.decode("utf-8")).splitlines():
        text = line.split("--hash=", 1)[0].strip()
        if not text or text.startswith("#"):
            continue
        try:
            requirement = Requirement(text)
        except InvalidRequirement:
            continue
        if requirement.marker is not None and not requirement.marker.evaluate(
            environment
        ):
            continue
        exact = [spec.version for spec in requirement.specifier if spec.operator == "=="]
        if len(exact) == 1:
            pins[applications.canonical_name(requirement.name)] = exact[0]
    return pins


def check_lock_overlap(prefix: Path, requirements: bytes) -> None:
    """Fail before pip replaces a conda-installed distribution at another version."""
    from packaging.version import InvalidVersion, Version

    records = sorted((prefix / "conda-meta").glob("python-[0-9]*.json"))
    if not records:
        raise ProvisioningError("Micromamba lock must include Python.")
    version = str(json.loads(records[0].read_text(encoding="utf-8"))["version"])
    installed = conda_python_distributions(prefix)
    if "pip" not in installed:
        raise ProvisioningError(
            "Micromamba lock must include pip to install Python requirements."
        )
    conflicts = []
    for name, pinned in sorted(requirement_pins(requirements, version).items()):
        if name not in installed:
            continue
        package, provided = installed[name]
        try:
            same = Version(provided) == Version(pinned)
        except InvalidVersion:
            same = provided == pinned
        if not same:
            conflicts.append(
                f"{name} (conda package {package} {provided}; Python lock {pinned})"
            )
    if conflicts:
        raise ProvisioningError(
            "The conda and Python locks pin different versions of: "
            + ", ".join(conflicts)
            + ". Regenerate the conda lock with the Python lock's pins."
        )


class MicromambaProvisioner(UVProvisioner):
    """Install a conda lock and exact application wheels into its Python prefix."""

    method = "micromamba"
    tool_version = MICROMAMBA_VERSION
    supports_editables = True
    micromamba_executable: str | Path | None = None
    python_requirements: bytes | None = None
    settings = EnvironmentProvisioner.settings | {
        "locks",
        "requirements",
        "check_imports",
        "check_commands",
        "verify_application",
        "executables",
        "min_glibc",
        "python_environment",
    }

    @property
    def python_environment(self) -> bool:
        """Whether the lock provides Python; false for, e.g., Julia or native tools."""
        return self.definition.get("python_environment", True)

    @property
    def verify_application(self) -> bool:
        if self.python_environment is False:
            return False
        return self.definition.get("verify_application", True)

    def accepts_editable_sources(self) -> bool:
        return self.python_environment is not False

    def python_path(self, prefix: Path) -> Path:
        return prefix / ("python.exe" if os.name == "nt" else "bin/python")

    def finish_prefix(self, prefix: Path, environment: Environment, root: Path) -> None:
        """Complete a newly created prefix before verification; subclasses can extend."""

    def identity_definition(self) -> dict[str, Any]:
        definition = {
            key: value
            for key, value in self.definition.items()
            if key
            not in {
                "locks",
                "requirements",
                "check_imports",
                "verify_application",
                "min_glibc",
                "platforms",
            }
        }
        if self.python_requirements is not None:
            definition["requirements_sha256"] = hashlib.sha256(
                self.python_requirements
            ).hexdigest()
        return definition

    def prepare(self, source: str, variables: Mapping[str, str]) -> bytes:
        from .. import relative_source
        from ..catalogue import read_bytes

        EnvironmentProvisioner.prepare(self, source, variables)
        self._check_min_glibc()
        locks = self.definition.get("locks")
        if (
            not isinstance(locks, dict)
            or not locks
            or any(
                not isinstance(key, str) or not isinstance(value, str) or not value
                for key, value in locks.items()
            )
        ):
            raise ValueError(
                "Micromamba locks must map target platforms to explicit lock paths."
            )
        target = target_platform()
        if target not in locks:
            raise ValueError(f"No micromamba explicit lock for {target}.")
        reference = locks[target]
        contents = read_bytes(
            self.app,
            (
                reference
                if reference.startswith("builtin://")
                else relative_source(source, reference)
            ),
        )
        validate_lock(contents, target)
        if not isinstance(self.python_environment, bool):
            raise ValueError("python_environment must be a boolean.")
        if not self.python_environment:
            python_settings = {"requirements", "check_imports"} & self.definition.keys()
            if python_settings or self.definition.get("verify_application"):
                raise ValueError(
                    "Micromamba environments without Python cannot use "
                    "requirements, check_imports or verify_application."
                )
        reference = self.definition.get("requirements")
        self.python_requirements = None
        if reference is not None:
            if not isinstance(reference, str) or not reference:
                raise ValueError("Micromamba requirements must be a lock path.")
            self.python_requirements = read_bytes(
                self.app,
                (
                    reference
                    if reference.startswith("builtin://")
                    else relative_source(source, reference)
                ),
            )
            validate_requirements_lock(self.python_requirements)
        extra = self.definition.get("executables", [])
        if not isinstance(extra, list) or any(
            not isinstance(item, dict) for item in extra
        ):
            raise ValueError(
                "Micromamba executables must be a list of executable definitions."
            )
        labels = [item.get("label") for item in extra]
        if (
            any(not isinstance(label, str) or not label for label in labels)
            or "python_script" in labels
            or len(labels) != len(set(labels))
        ):
            raise ValueError(
                "Additional executables must have unique labels and cannot replace python_script."
            )
        self._additional_executables()
        modules = self.definition.get("check_imports", [])
        if not isinstance(modules, list) or any(
            not isinstance(item, str)
            or not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", item)
            for item in modules
        ):
            raise ValueError("Invalid check import; use a list of Python module names.")
        if not isinstance(self.verify_application, bool):
            raise ValueError("verify_application must be a boolean.")
        validate_check_commands(
            self.app, self.definition.get("check_commands", [])
        )
        return contents

    def _check_commands(
        self, environment: Environment, root: Path
    ) -> list[dict[str, Any]]:
        commands = validate_check_commands(
            self.app, self.definition.get("check_commands", [])
        )
        results = []
        for command in commands:
            if isinstance(command, dict):
                results.append(
                    run_validated_check_command(
                        self.app, environment, command, DEFAULT_PYTHON_CHECK_TIMEOUT
                    )
                )
            else:
                run_command(self.app, command, environment.setup or (), root)
                results.append({"command": command, "status": "passed"})
        return results

    def check(self, environment: Environment) -> dict[str, Any]:
        result = super().check(environment) if self.python_environment else {}
        installation = (environment.provisioning or {}).get("installation", {})
        prefix = installation.get("prefix")
        if self.definition.get("check_commands"):
            if not isinstance(prefix, str) or not prefix:
                raise ProvisioningError("Missing prefix for micromamba command checks.")
            command_checks = self._check_commands(
                environment, Path(prefix).parent.parent
            )
            result["commands"] = (
                command_checks
                if any(
                    isinstance(command, dict)
                    for command in self.definition.get("check_commands", [])
                )
                else self.definition["check_commands"]
            )
        return result

    def installation_prefix(self, root: Path, fingerprint: str) -> Path:
        return root / "envs" / f"micromamba-{fingerprint}"

    def pip_command(self, prefix: Path, uv: Path | None, *args: str) -> list[str]:
        # Use the lock's own pip, so this method does not depend on UV.
        return [
            str(self.python_path(prefix)),
            "-m",
            "pip",
            "--isolated",
            "--disable-pip-version-check",
            "--no-input",
            *args,
        ]

    def run(self, command: list[str], root: Path) -> None:
        if command[1:3] != ["-m", "pip"]:
            super().run(command, root)
            return
        interpreter = Path(command[0])
        prefix = interpreter.parent if os.name == "nt" else interpreter.parent.parent
        environment = self.get_environment(prefix)
        run_command(self.app, command, environment.setup or (), root)

    def get_environment(self, prefix: Path | None = None) -> Environment:
        environment = super().get_environment(prefix)
        assert prefix is not None
        if self.micromamba_executable is not None:
            found = shutil.which(str(self.micromamba_executable))
            if found is None:
                raise ProvisioningError(
                    f"Micromamba executable not found: {self.micromamba_executable}"
                )
            tool = Path(found).resolve()
        else:
            tool = (
                prefix.parent.parent
                / "tools"
                / "micromamba"
                / MICROMAMBA_VERSION
                / target_platform()
                / ("micromamba.exe" if os.name == "nt" else "micromamba")
            )
        root = prefix.parent.parent / "micromamba"
        if self.app.config.default_shell == "bash":
            hook = f'eval "$({shlex.quote(str(tool))} shell hook -s bash -r {shlex.quote(str(root))})"'
            activate = f"micromamba activate {shlex.quote(str(prefix))}"
        else:
            quoted_tool = "'" + str(tool).replace("'", "''") + "'"
            quoted_root = "'" + str(root).replace("'", "''") + "'"
            quoted_prefix = "'" + str(prefix).replace("'", "''") + "'"
            hook = f"& {quoted_tool} shell hook -s powershell -r {quoted_root} | Out-String | Invoke-Expression"
            activate = f"micromamba activate {quoted_prefix}"
        return self.app.Environment(
            name=self.name,
            specifiers=self.specifiers,
            setup=[*(environment.setup or ()), hook, activate],
            setup_label=self.method,
            executables=list(environment.executables),
        )

    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        if plan.prefix is None or plan.requirements is None or plan.record_root is None:
            raise ProvisioningError("Incomplete micromamba plan.")
        prefix, managed = plan.prefix, plan.record_root
        marker = prefix / ".hpcflow-provisioning.json"
        reuse = prefix.exists()
        records: list[dict[str, Any]] = []
        if reuse:
            if prefix.is_symlink() or marker.is_symlink():
                raise ProvisioningError(
                    f"Unrecognised environment at {prefix}; refusing to overwrite it."
                )
            try:
                data = json.loads(marker.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                raise ProvisioningError(
                    f"Unrecognised environment at {prefix}; refusing to overwrite it."
                ) from exc
            if not isinstance(data, dict) or (
                data.get("fingerprint") != plan.fingerprint
                or data.get("method") != self.method
            ):
                raise ProvisioningError(
                    f"Unrecognised environment at {prefix}; refusing to overwrite it."
                )
            saved_records = data.get("application_packages")
            if not isinstance(saved_records, list) or any(
                not isinstance(item, dict) for item in saved_records
            ):
                raise ProvisioningError(
                    f"Invalid application package records at {prefix}; refusing to reuse it."
                )
            records = saved_records
            applications.validate_records(plan.application_packages, records)
        else:
            micromamba = ensure_micromamba(managed, self.micromamba_executable)
            managed.mkdir(parents=True, exist_ok=True)
            prefix.parent.mkdir(parents=True, exist_ok=True)
            try:
                with tempfile.TemporaryDirectory(
                    dir=managed, prefix="conda-lock-"
                ) as directory:
                    lock = Path(directory) / "explicit.txt"
                    lock.write_bytes(plan.requirements)
                    self.run(
                        [
                            str(micromamba),
                            "--no-rc",
                            "-r",
                            str(managed / "micromamba"),
                            "create",
                            "-y",
                            "-p",
                            str(prefix),
                            "-f",
                            str(lock),
                        ],
                        managed,
                    )
                if self.python_environment and not self.python_path(prefix).is_file():
                    raise ProvisioningError(
                        f"Micromamba lock for {plan.name!r} must include Python, "
                        "or set python_environment: false."
                    )
                if (
                    self.python_requirements is not None
                    or plan.application_packages
                    or plan.editable_sources
                ):
                    if self.python_requirements is not None:
                        check_lock_overlap(prefix, self.python_requirements)
                        with tempfile.TemporaryDirectory(
                            dir=managed, prefix="requirements-"
                        ) as directory:
                            requirements = Path(directory) / "requirements.txt"
                            requirements.write_bytes(self.python_requirements)
                            self.run(
                                self.pip_command(
                                    prefix,
                                    None,
                                    "install",
                                    "--no-deps",
                                    "--only-binary",
                                    ":all:",
                                    "--require-hashes",
                                    "--requirement",
                                    str(requirements),
                                ),
                                managed,
                            )
                    records = self._install_applications(plan, None, managed)
                    self._install_editables(plan, None, managed)
                    self._check_dependencies(plan, None, managed)
                self.finish_prefix(prefix, environment, managed)
                verification = self._verify(plan, environment)
                command_checks = self._check_commands(environment, managed)
                if command_checks and isinstance(verification, dict) and any(
                    isinstance(command, dict)
                    for command in self.definition.get("check_commands", [])
                ):
                    verification["commands"] = command_checks
                marker.write_text(
                    json.dumps(
                        {
                            "fingerprint": plan.fingerprint,
                            "method": self.method,
                            "micromamba": MICROMAMBA_VERSION,
                            "application_packages": records,
                        }
                    )
                    + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
            except BaseException:
                if (
                    prefix.exists()
                    and not prefix.is_symlink()
                    and prefix.resolve().parent == (managed / "envs").resolve()
                ):
                    remove_tree(prefix)
                raise
        if reuse:
            ensure_micromamba(managed, self.micromamba_executable)
            if (
                self.python_requirements is not None
                or plan.application_packages
                or plan.editable_sources
            ):
                self._install_editables(plan, None, managed)
                self._check_dependencies(plan, None, managed)
            verification = self._verify(plan, environment)
            command_checks = self._check_commands(environment, managed)
            if command_checks and isinstance(verification, dict) and any(
                isinstance(command, dict)
                for command in self.definition.get("check_commands", [])
            ):
                verification["commands"] = command_checks
        return InstallResult(
            "reused" if reuse else "created", True, verification, records
        )

    def _verify(self, plan: ProvisionPlan, environment: Environment) -> Any:
        if not self.python_environment:
            return {"commands": self.definition.get("check_commands", [])}
        return check_python_environment(
            self.app,
            name=plan.name,
            environment=environment,
            modules=plan.implementation.get("check_imports", []),
            timeout=plan.python_check_timeout,
            expected_editable_sources={
                source.package: str(source.path) for source in plan.editable_sources
            },
            require_application=self.verify_application,
        )
