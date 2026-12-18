"""Provision pinned OCI images as local SIF files for Linux HPC systems."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import platform
import re
import shlex
import shutil
import subprocess
import tempfile
from typing import TYPE_CHECKING, Any, Mapping

from .base import (
    EnvironmentProvisioner,
    InstallResult,
    ProvisioningError,
    log_provisioning_output,
    validate_check_output,
)
from .container_sources import (
    pin_local_file,
    pin_docker_archive,
    verify_local_file,
)
from hpcflow.sdk.submission.shells import get_shell

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


class ApptainerProvisioner(EnvironmentProvisioner):
    """Pull once, verify, and execute a managed SIF using Apptainer.

    Override get_run_arguments/get_environment_variables for application policy.
    An empty command uses the image runscript; otherwise use exec.
    """

    method = "apptainer"
    implementation_version = "2"
    settings = EnvironmentProvisioner.settings | {
        "image",
        "sif",
        "archive",
        "engine",
        "platform",
        "executable",
        "command",
        "args",
        "verify_args",
        "verify_validator",
        "run_args",
        "environment",
        "workdir",
        "mount_workdir",
        "binds",
        "cleanenv",
        "num_cores",
        "parallel_mode",
    }
    marker_name = ".hpcflow-provisioning.json"

    def prepare(self, source: str, variables: Mapping[str, str]) -> None:
        super().prepare(source, variables)
        definition = self.definition
        sources = [key for key in ("image", "sif", "archive") if key in definition]
        if len(sources) != 1:
            raise ValueError(
                "Choose exactly one container source: image, sif or archive."
            )
        if "sif" in definition:
            definition["sif"] = pin_local_file(definition["sif"], source)
        elif "archive" in definition:
            definition["archive"] = pin_docker_archive(
                definition["archive"], source, single_image=True
            )
        engine = definition.get("engine", self.method)
        if not isinstance(engine, str) or not engine or any(c in engine for c in "\r\n"):
            raise ValueError("Container engine must be an executable name or path.")
        if "image" in definition and (
            not isinstance(definition.get("image"), str)
            or not re.fullmatch(
                r"docker://[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}",
                definition["image"],
            )
        ):
            raise ValueError("SIF provisioning requires a digest-pinned docker:// image.")
        if definition.get("platform") not in {"linux/amd64", "linux/arm64"}:
            raise ValueError("Specify platform: linux/amd64 or linux/arm64.")
        label = definition.get("executable")
        if not isinstance(label, str) or not label.isidentifier():
            raise ValueError("Container executable must be a valid executable label.")
        for key in ("command", "args", "verify_args", "run_args", "binds"):
            value = definition.get(key, [])
            if not isinstance(value, list) or any(not isinstance(v, str) for v in value):
                raise ValueError(f"Container {key} must be a list of strings.")
        if not definition.get("verify_args"):
            raise ValueError("Container verify_args must declare a readiness check.")
        if "verify_validator" in definition and (
            not isinstance(definition["verify_validator"], str)
            or definition["verify_validator"] not in self.app.env_check_validators
        ):
            raise ValueError(
                "Container verify_validator must name an application-registered validator."
            )
        for key in ("cleanenv", "mount_workdir"):
            if key in definition and not isinstance(definition[key], bool):
                raise ValueError(f"Container {key} must be a boolean.")
        workdir = definition.get("workdir", "/work")
        if not isinstance(workdir, str) or not re.fullmatch(
            r"/[A-Za-z0-9_./-]*", workdir
        ):
            raise ValueError("Container workdir must be an absolute path.")
        for binding in definition.get("binds", []):
            parts = binding.split(":")
            if (
                len(parts) > 3
                or any(not p.startswith("/") for p in parts[:2])
                or (len(parts) == 3 and parts[2] not in {"ro", "rw"})
                or any(c in binding for c in "\n\r,")
            ):
                raise ValueError(
                    "Container binds must use /source[:/destination[:ro|rw]]."
                )
        environment = definition.get("environment", {})
        if not isinstance(environment, dict) or any(
            not isinstance(key, str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key)
            or not isinstance(value, str)
            for key, value in environment.items()
        ):
            raise ValueError("Container environment must map variable names to strings.")

    def installation_prefix(self, root: Path, fingerprint: str) -> Path:
        return root / "envs" / f"{self.method}-{fingerprint}"

    def get_environment_variables(self) -> Mapping[str, str]:
        return self.definition.get("environment", {})

    def get_run_arguments(self) -> list[str]:
        """Options shared by readiness checks and workflow commands."""
        arguments = ["exec" if self.definition.get("command") else "run", "--no-eval"]
        if self.definition.get("cleanenv", True):
            arguments.append("--cleanenv")
        arguments.extend(["--pwd", self.definition.get("workdir", "/work")])
        for name, value in sorted(self.get_environment_variables().items()):
            arguments.extend(["--env", f"{name}={value}"])
        for binding in self.definition.get("binds", []):
            arguments.extend(["--bind", binding])
        return [*arguments, *self.definition.get("run_args", [])]

    def get_command(
        self,
        image: str | Path,
        workdir: Path | None = None,
    ) -> str:
        """Render a Bash command, keeping workflow arguments outside the image."""
        command = shlex.join(
            [self.definition.get("engine", self.method), *self.get_run_arguments()]
        )
        if self.definition.get("mount_workdir", True):
            destination = self.definition.get("workdir", "/work")
            binding = (
                shlex.quote(f"{workdir}:{destination}")
                if workdir is not None
                else '"${PWD}:' + destination + '"'
            )
            command += " --bind " + binding
        return (
            command
            + " "
            + shlex.join(
                [
                    str(image),
                    *self.definition.get("command", []),
                    *self.definition.get("args", []),
                ]
            )
        )

    def get_environment(self, prefix: Path | None = None) -> Environment:
        if prefix is None:
            raise ProvisioningError("SIF provisioning needs an installation prefix.")
        if self.app.config.default_shell != "bash":
            raise ProvisioningError("Apptainer/Singularity environments require Bash.")
        return self.app.Environment(
            name=self.name,
            specifiers=self.specifiers,
            setup=self.definition.get("setup", []),
            setup_label=self.method,
            executables=[
                self.app.Executable(
                    label=self.definition["executable"],
                    instances=[
                        self.app.ExecutableInstance(
                            command=self.get_command(prefix / "image.sif"),
                            num_cores=self.definition.get("num_cores", 1),
                            parallel_mode=self.definition.get("parallel_mode"),
                        ),
                    ],
                )
            ],
        )

    def _check_host(self) -> None:
        architecture = {"x86_64": "amd64", "aarch64": "arm64"}.get(
            platform.machine().lower(),
            platform.machine().lower(),
        )
        if (
            platform.system() != "Linux"
            or "linux/" + architecture != self.definition["platform"]
        ):
            raise ProvisioningError(
                f"{self.method} requires a Linux host matching {self.definition['platform']}."
            )

    def _run(self, command: str, directory: Path) -> str:
        """Run through the configured Bash, including site module setup."""
        if self.app.config.default_shell != "bash":
            raise ProvisioningError("Apptainer/Singularity provisioning requires Bash.")
        settings = self.app.config.shells.get("bash")
        shell = get_shell("bash", **(settings["defaults"] if settings else {}))
        with tempfile.TemporaryDirectory(prefix="hpcflow-container-") as temporary:
            script = Path(temporary) / "check.sh"
            script.write_text(
                "set -e\n"
                + "\n".join(self.definition.get("setup", []))
                + "\n"
                + command
                + "\n",
                encoding="utf-8",
                newline="\n",
            )
            result = subprocess.run(
                shell.get_command_file_launch_command(str(script)),
                cwd=directory,
                capture_output=True,
                text=True,
                check=False,
                timeout=1800,
            )
        log_provisioning_output(result.stdout, result.stderr)
        if result.returncode:
            raise ProvisioningError(
                f"{self.method} command failed (exit {result.returncode}): "
                f"{(result.stderr or result.stdout).strip()[-2000:]}"
            )
        return result.stdout.strip()

    @staticmethod
    def _sha256(image: Path) -> str:
        digest = hashlib.sha256()
        with image.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def get_archive_build_command(
        self, archive: str | Path, destination: str | Path
    ) -> list[str]:
        command = [self.definition.get("engine", self.method), "build"]
        if self.definition.get("platform"):
            command.extend(["--arch", self.definition["platform"].split("/")[1]])
        return [*command, str(destination), "docker-archive:" + str(archive)]

    def _source_identity(self) -> dict[str, Any]:
        return {
            key: self.definition[key]
            for key in ("image", "sif", "archive")
            if key in self.definition
        }

    def _read_marker(self, prefix: Path, fingerprint: str) -> dict[str, Any]:
        image, marker = prefix / "image.sif", prefix / self.marker_name
        if prefix.is_symlink() or image.is_symlink() or marker.is_symlink():
            raise ProvisioningError("Managed SIF installations must not be symlinks.")
        try:
            data = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ProvisioningError(
                f"Incomplete or unrecognised SIF installation: {prefix}"
            ) from exc
        if not isinstance(data, dict) or (
            data.get("fingerprint") != fingerprint
            or data.get("source") != self._source_identity()
        ):
            raise ProvisioningError(
                "SIF installation does not match its saved definition."
            )
        if not image.is_file() or self._sha256(image) != data.get("sif_sha256"):
            raise ProvisioningError("Managed SIF is missing or its SHA-256 has changed.")
        return data

    def _verify(self, prefix: Path) -> dict[str, Any]:
        version = self._run(
            shlex.join([self.definition.get("engine", self.method), "--version"]), prefix
        )
        with tempfile.TemporaryDirectory(prefix="hpcflow-container-work-") as temporary:
            workdir = Path(temporary)
            output = self._run(
                self.get_command(prefix / "image.sif", workdir)
                + " "
                + shlex.join(self.definition["verify_args"]),
                workdir,
            )
        report = {
            "kind": self.method,
            "engine_version": version,
            "image": self.definition.get("image"),
            "source": self._source_identity(),
            "platform": self.definition["platform"],
            "sif_sha256": self._sha256(prefix / "image.sif"),
            "verify_args": self.definition["verify_args"],
            "verify_validator": self.definition.get("verify_validator"),
            "returncode": 0,
        }
        validator_name = self.definition.get("verify_validator")
        if validator_name:
            report["version_check"] = validate_check_output(
                self.app,
                self.definition["verify_args"],
                validator_name,
                output,
                self.specifiers,
                environment_name=self.name,
            )
        return report

    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        self._check_host()
        assert plan.prefix is not None
        prefix = plan.prefix
        if prefix.exists() or prefix.is_symlink():
            self._read_marker(prefix, plan.fingerprint)
            return InstallResult("reused", True, self._verify(prefix))
        prefix.parent.mkdir(parents=True, exist_ok=True)
        # Publish only a complete, verified installation. Failed pulls leave no prefix.
        with tempfile.TemporaryDirectory(dir=prefix.parent, prefix=".sif-") as staging:
            staged = Path(staging)
            if "sif" in self.definition:
                original = verify_local_file(self.definition["sif"])
                shutil.copyfile(original, staged / "image.sif")
                if self._sha256(staged / "image.sif") != self.definition["sif"]["sha256"]:
                    raise ProvisioningError("Source SIF changed while copying.")
            else:
                engine = self.definition.get("engine", self.method)
                architecture = self.definition["platform"].split("/")[1]
                if "archive" in self.definition:
                    archive = verify_local_file(self.definition["archive"])
                    command = self.get_archive_build_command(
                        archive, staged / "image.sif"
                    )
                else:
                    command = [
                        engine,
                        "pull",
                        "--arch",
                        architecture,
                        str(staged / "image.sif"),
                        self.definition["image"],
                    ]
                self._run(shlex.join(command), staged)
                if "archive" in self.definition:
                    verify_local_file(self.definition["archive"])
            report = self._verify(staged)
            (staged / self.marker_name).write_text(
                json.dumps(
                    {
                        "fingerprint": plan.fingerprint,
                        "source": self._source_identity(),
                        "sif_sha256": report["sif_sha256"],
                    }
                ),
                encoding="utf-8",
                newline="\n",
            )
            staged.rename(prefix)
        return InstallResult("created", True, report)

    def check(self, environment: Environment) -> dict[str, Any]:
        self._check_host()
        installation = (environment.provisioning or {})["installation"]
        prefix = Path(installation["prefix"])
        self._read_marker(prefix, installation["fingerprint"])
        return self._verify(prefix)


class SingularityProvisioner(ApptainerProvisioner):
    """The same managed-SIF lifecycle using the site's singularity command."""

    method = "singularity"
