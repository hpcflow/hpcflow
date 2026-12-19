"""Pinned UV bootstrap; never runs an installer script or changes shell profiles."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import tempfile
import re
import shlex
import shutil
from typing import TYPE_CHECKING, Any, Mapping

from .base import (
    EnvironmentProvisioner,
    InstallResult,
    ProvisioningError,
    log_provisioning_output,
)
from .. import applications
from hpcflow.sdk.environment_checks import check_python_environment
from hpcflow.sdk.utils.envs import get_python_executables, python_path_setup
from hpcflow.sdk.utils.files import remove_tree

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment, Executable
    from .. import ProvisionPlan
from typing import Iterator
from zipfile import ZipFile

import requests

UV_VERSION = "0.13.14"


def validate_requirements_lock(contents: bytes) -> None:
    """Reject requirements files that delegate to other files or indexes."""
    for line in contents.decode("utf-8").splitlines():
        stripped = line.strip()
        if stripped.startswith("-") and not stripped.startswith("--hash="):
            raise ValueError(
                "Use a self-contained hashed requirements lock; includes and index directives are not supported."
            )


def target_platform() -> str:
    system = {
        "Windows": "pc-windows-msvc",
        "Linux": "unknown-linux-gnu",
        "Darwin": "apple-darwin",
    }.get(platform.system())
    machine = {
        "AMD64": "x86_64",
        "x86_64": "x86_64",
        "aarch64": "aarch64",
        "arm64": "aarch64",
        "ARM64": "aarch64",
    }.get(platform.machine())
    if system is None or machine is None:
        raise ValueError(
            "Vendored UV does not support this platform; specify --uv-executable."
        )
    return f"{machine}-{system}"


@contextmanager
def exclusive_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise RuntimeError(
            f"Provisioning is already locked: {path}. Check for a running setup before removing a stale lock."
        ) from None
    try:
        os.write(descriptor, str(os.getpid()).encode())
        yield
    finally:
        os.close(descriptor)
        path.unlink()


def ensure_uv(root: Path, executable: str | Path | None = None) -> Path:
    """Use an explicit executable, or install the pinned official binary privately."""
    if executable is not None:
        import shutil

        found = shutil.which(str(executable))
        if found is None:
            raise ValueError(f"UV executable not found: {executable}")
        selected = Path(found).resolve()
    else:
        target = target_platform()
        directory = root / "tools" / "uv" / UV_VERSION / target
        selected = directory / ("uv.exe" if os.name == "nt" else "uv")
        with exclusive_lock(directory.with_suffix(".lock")):
            if not selected.is_file():
                metadata = json.loads(
                    (Path(__file__).parents[2] / "data/uv_releases.json").read_text(
                        encoding="utf-8"
                    )
                )
                suffix = ".zip" if "windows" in target else ".tar.gz"
                asset = f"uv-{target}{suffix}"
                response = requests.get(
                    f"https://github.com/astral-sh/uv/releases/download/{UV_VERSION}/{asset}",
                    timeout=(15, 120),
                )
                response.raise_for_status()
                payload = response.content
                if hashlib.sha256(payload).hexdigest() != metadata["sha256"][asset]:
                    raise RuntimeError("UV archive checksum mismatch; nothing installed.")
                if suffix == ".zip":
                    with ZipFile(BytesIO(payload)) as archive:
                        matches = [
                            name
                            for name in archive.namelist()
                            if Path(name).name == selected.name
                        ]
                        if len(matches) != 1:
                            raise RuntimeError(
                                "UV archive does not contain exactly one executable."
                            )
                        binary = archive.read(matches[0])
                else:
                    with tarfile.open(fileobj=BytesIO(payload), mode="r:gz") as archive:
                        members = [
                            member
                            for member in archive.getmembers()
                            if member.isfile() and Path(member.name).name == selected.name
                        ]
                        if len(members) != 1:
                            raise RuntimeError(
                                "UV archive does not contain exactly one executable."
                            )
                        stream = archive.extractfile(members[0])
                        if stream is None:
                            raise RuntimeError("Cannot read UV executable.")
                        binary = stream.read()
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
    version = result.stdout.split()
    if version[:2] != ["uv", UV_VERSION]:
        raise RuntimeError(
            f"Expected UV {UV_VERSION}; got {' '.join(version)}. Select a matching executable or use the vendored default."
        )
    return selected


class UVProvisioner(EnvironmentProvisioner):
    """Install a locked Python stack, exact application wheels and source overrides."""

    method = "uv"
    supports_editables = True
    python_only = True
    tool_version = UV_VERSION
    #: An existing interpreter to install into instead of a managed prefix.
    interpreter: Path | None = None
    settings = EnvironmentProvisioner.settings | {
        "python",
        "python_versions",
        "min_glibc",
        "requirements",
        "check_imports",
        "verify_application",
        "base_installation",
        "executables",
    }

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        # Subclasses usually install more than a Python stack, so they must opt in.
        if "python_only" not in vars(cls):
            cls.python_only = False

    def python_path(self, prefix: Path) -> Path:
        if self.interpreter is not None:
            return self.interpreter
        return prefix / ("Scripts/python.exe" if os.name == "nt" else "bin/python")

    @property
    def python_environment(self) -> bool:
        """Whether this installation provides a Python interpreter."""
        return True

    @property
    def verify_application(self) -> bool:
        return self.definition.get("verify_application", True)

    def identity_definition(self) -> dict[str, Any]:
        return {
            key: value
            for key, value in self.definition.items()
            if key
            not in {
                "requirements",
                "check_imports",
                "verify_application",
                "platforms",
                "python_versions",
                "min_glibc",
            }
        }

    def _check_min_glibc(self) -> None:
        if "min_glibc" not in self.definition:
            return
        minimum = self.definition["min_glibc"]
        if not isinstance(minimum, str) or not re.fullmatch(r"[0-9]+\.[0-9]+", minimum):
            raise ValueError(
                f"{self.method} min_glibc must be a quoted 'major.minor' version."
            )
        if platform.system() != "Linux":
            return

        confstr = getattr(os, "confstr", None)
        try:
            reported = confstr("CS_GNU_LIBC_VERSION") if confstr else None
        except (ValueError, OSError):
            reported = None  # The host libc does not provide CS_GNU_LIBC_VERSION.
        match = re.fullmatch(r"glibc ([0-9]+)\.([0-9]+)(?:\.[0-9]+)*", reported or "")
        if match and tuple(map(int, match.groups())) >= tuple(
            map(int, minimum.split("."))
        ):
            return
        detected = f"reported {reported!r}" if reported else "could not identify glibc"
        raise ValueError(
            f"Environment {self.name!r} requires glibc {minimum} or newer on Linux; "
            f"the provisioning host {detected}. Check `getconf GNU_LIBC_VERSION` "
            "and provision on a compatible Linux host."
        )

    def prepare(self, source: str, variables: Mapping[str, str]) -> bytes:
        from ..catalogue import BUILTIN_CATALOGUE, contained_reference, read_document

        base_name = self.definition.get("base_installation")
        if base_name is not None:
            if not isinstance(base_name, str) or not base_name:
                raise ValueError(
                    "base_installation must name a built-in UV installation."
                )
            document = read_document(self.app, BUILTIN_CATALOGUE)
            try:
                base = dict(document["installations"][base_name]["implementations"]["uv"])
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(
                    f"No built-in UV installation named {base_name!r}."
                ) from exc
            if "base_installation" in base or base.get("type", "uv") != "uv":
                raise ValueError(
                    "Use a concrete built-in UV installation, without another custom provisioner."
                )
            reference = base.get("requirements")
            if not isinstance(reference, str):
                raise ValueError("The base UV installation needs a requirements lock.")
            if not reference.startswith("builtin://"):
                base["requirements"] = "builtin://" + contained_reference(reference)
            base_setup = base.get("setup", [])
            if not isinstance(base_setup, list):
                raise ValueError("The base UV setup must be a list of commands.")
            self.definition = {
                **base,
                **self.definition,
                "setup": [*base_setup, *self.definition.get("setup", [])],
            }
        super().prepare(source, variables)
        self._check_min_glibc()
        extra = self.definition.get("executables", [])
        if not isinstance(extra, list) or any(
            not isinstance(item, dict) for item in extra
        ):
            raise ValueError("UV executables must be a list of executable definitions.")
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
        for key in ("python", "requirements"):
            if not isinstance(self.definition.get(key), str) or not self.definition[key]:
                raise ValueError(f"UV {key} must be a nonempty string.")
        versions = self.definition.get("python_versions")
        if versions is not None and (
            not isinstance(versions, list)
            or not versions
            or any(
                not isinstance(item, str) or not re.fullmatch(r"\d+\.\d+", item)
                for item in versions
            )
            or ".".join(self.definition["python"].split(".")[:2]) not in versions
        ):
            raise ValueError(
                "UV python_versions must list the 'major.minor' Python versions the "
                "lock supports, including the version of 'python'."
            )
        modules = self.definition.get("check_imports", [])
        if not isinstance(modules, list) or any(
            not isinstance(item, str)
            or not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*", item)
            for item in modules
        ):
            raise ValueError("Invalid check import; use a list of Python module names.")
        if not isinstance(self.verify_application, bool):
            raise ValueError("verify_application must be a boolean.")
        from .. import relative_source
        from ..catalogue import read_bytes

        reference = self.definition["requirements"]
        contents = read_bytes(
            self.app,
            (
                reference
                if reference.startswith("builtin://")
                else relative_source(source, reference)
            ),
        )
        validate_requirements_lock(contents)
        return contents

    def get_uv(self, root: Path, executable: str | Path | None = None) -> Path:
        """Select the provisioning tool; applications can specialise this hook."""
        return ensure_uv(root, executable)

    def _additional_executables(self) -> list[Executable]:
        executables = []
        for item in self.definition.get("executables", []):
            try:
                executable = self.app.Executable.from_json_like(item)
            except TypeError as exc:
                raise ValueError(f"Invalid additional UV executable: {exc}") from exc
            if executable is None:
                raise ValueError("Additional UV executable definitions cannot be empty.")
            executables.append(executable)
        return executables

    def check(self, environment: Environment) -> dict[str, Any]:
        from dataclasses import asdict

        installation = (environment.provisioning or {}).get("installation", {})
        return asdict(
            check_python_environment(
                self.app,
                name=environment.name,
                environment=environment,
                modules=self.definition.get("check_imports", []),
                require_application=self.verify_application,
                expected_editable_sources={
                    source["package"]: source["path"]
                    for source in installation.get("editable_sources", [])
                },
            )
        )

    def installation_prefix(self, root: Path, fingerprint: str) -> Path:
        return root / "envs" / f"uv-{fingerprint}"

    def get_environment(self, prefix: Path | None = None) -> Environment:
        if prefix is None:
            raise ProvisioningError("UV implementation needs an installation prefix.")
        shell = self.app.config.default_shell
        if shell not in ("bash", "powershell"):
            raise ProvisioningError("UV provisioning supports Bash or PowerShell.")
        python = self.python_path(prefix)
        command = (
            shlex.quote(str(python))
            if shell == "bash"
            else "& '" + str(python).replace("'", "''") + "'"
        )
        extra = self._additional_executables()
        python_executables = (
            get_python_executables(
                self.app, command, include_repl=all(exe.label != "repl" for exe in extra)
            )
            if self.python_environment
            else []
        )
        setup = list(self.definition.get("setup", []))
        if self.python_environment:
            setup.append(python_path_setup(shell, python))
        return self.app.Environment(
            name=self.name,
            specifiers=self.specifiers,
            setup=setup,
            setup_label=self.method,
            executables=[*python_executables, *extra],
        )

    def pip_command(self, prefix: Path, uv: Path | None, *args: str) -> list[str]:
        """Build a pip subcommand, such as ``install``, targeting ``prefix``."""
        assert uv is not None
        command, *options = args
        return [
            str(uv),
            "--no-config",
            "pip",
            command,
            "--python",
            str(self.python_path(prefix)),
            *options,
        ]

    def _install_editables(
        self, plan: ProvisionPlan, uv: Path | None, managed: Path
    ) -> None:
        if not plan.editable_sources:
            return
        assert plan.prefix is not None
        editables: list[str] = []
        for source in plan.editable_sources:
            editables.extend(["--editable", str(source.path)])
        self.run(
            self.pip_command(plan.prefix, uv, "install", "--no-deps", *editables),
            managed,
        )

    def _check_dependencies(
        self, plan: ProvisionPlan, uv: Path | None, managed: Path
    ) -> None:
        assert plan.prefix is not None
        self.run(self.pip_command(plan.prefix, uv, "check"), managed)

    def _install_applications(
        self, plan: ProvisionPlan, uv: Path | None, managed: Path
    ) -> list[dict[str, Any]]:
        assert plan.prefix is not None
        records = []
        paths = []
        for package in plan.application_packages:
            path, record = applications.materialise(package, managed)
            paths.append(str(path))
            records.append(record)
        if paths:
            self.run(
                self.pip_command(plan.prefix, uv, "install", "--no-deps", *paths),
                managed,
            )
        return records

    def _install_current(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        uv_executable: str | Path | None,
    ) -> InstallResult:
        """Install the lock into the active environment without removing packages.

        The running application is already installed there, so application wheels
        are not installed; verification confirms the interpreter imports it.
        """
        assert plan.requirements is not None and plan.record_root is not None
        managed = plan.record_root
        python = self.python_path(managed)
        uv = self.get_uv(managed, uv_executable)
        managed.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            dir=managed, prefix="requirements-"
        ) as directory:
            lock = Path(directory) / "requirements.txt"
            lock.write_bytes(plan.requirements)
            self.run(
                [
                    str(uv),
                    "--no-config",
                    "pip",
                    "install",
                    "--python",
                    str(python),
                    "--require-hashes",
                    "--requirements",
                    str(lock),
                ],
                managed,
            )
        self._check_dependencies(plan, uv, managed)
        verification = check_python_environment(
            self.app,
            name=plan.name,
            environment=environment,
            modules=plan.implementation.get("check_imports", []),
            timeout=plan.python_check_timeout,
            require_application=plan.implementation.get("verify_application", True),
        )
        return InstallResult("installed-current", True, verification, [])

    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        if plan.prefix is None or plan.requirements is None:
            raise ProvisioningError("Incomplete UV plan.")
        if self.interpreter is not None:
            return self._install_current(plan, environment, uv_executable)
        prefix = plan.prefix
        managed = prefix.parent.parent
        marker = prefix / ".hpcflow-provisioning.json"
        reuse = prefix.exists()
        if reuse:
            try:
                marker_data = json.loads(marker.read_text(encoding="utf-8"))
                fingerprint = marker_data.get("fingerprint")
            except (OSError, ValueError, AttributeError):
                fingerprint = None
            if prefix.is_symlink() or fingerprint != plan.fingerprint:
                raise ProvisioningError(
                    f"Unrecognised or incomplete environment at {prefix}; refusing to overwrite it."
                )
            application_records = marker_data.get("application_packages", [])
            applications.validate_records(plan.application_packages, application_records)
        else:
            uv = self.get_uv(managed, uv_executable)
            prefix.parent.mkdir(parents=True, exist_ok=True)
            try:
                self.run(
                    [
                        str(uv),
                        "--no-config",
                        "venv",
                        "--python",
                        plan.implementation["python"],
                        str(prefix),
                    ],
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
                    self.run(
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
                        managed,
                    )
                application_records = self._install_applications(plan, uv, managed)
                self._install_editables(plan, uv, managed)
                self._check_dependencies(plan, uv, managed)
                verification = check_python_environment(
                    self.app,
                    name=plan.name,
                    environment=environment,
                    modules=plan.implementation.get("check_imports", []),
                    timeout=plan.python_check_timeout,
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
                            "method": self.method,
                            "uv": UV_VERSION,
                            "application_packages": application_records,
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
                    remove_tree(prefix)
                raise
        if reuse:
            uv = self.get_uv(managed, uv_executable)
            self._install_editables(plan, uv, managed)
            self._check_dependencies(plan, uv, managed)
            verification = check_python_environment(
                self.app,
                name=plan.name,
                environment=environment,
                modules=plan.implementation.get("check_imports", []),
                timeout=plan.python_check_timeout,
                expected_editable_sources={
                    source.package: str(source.path) for source in plan.editable_sources
                },
                require_application=plan.implementation.get("verify_application", True),
            )
        return InstallResult(
            "reused" if reuse else "created", True, verification, application_records
        )
