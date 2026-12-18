"""Extensible digest-pinned Docker image provisioning and executable interfaces."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
from typing import TYPE_CHECKING, Any, Mapping

from .base import (
    EnvironmentProvisioner,
    InstallResult,
    log_provisioning_output,
    validate_check_output,
)
from .container_sources import (
    pin_docker_archive,
    verify_local_file,
)

if TYPE_CHECKING:
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


class DockerProvisioner(EnvironmentProvisioner):
    """Generic container implementation; applications specialise command policy."""

    method = "docker"
    implementation_version = "2"
    settings = EnvironmentProvisioner.settings | {
        "image",
        "archive",
        "engine",
        "platform",
        "executable",
        "args",
        "verify_args",
        "verify_validator",
        "entrypoint",
        "run_args",
        "environment",
        "network",
        "workdir",
        "mount_workdir",
        "map_user",
        "num_cores",
        "parallel_mode",
    }

    def prepare(self, source: str, variables: Mapping[str, str]) -> None:
        super().prepare(source, variables)
        definition = self.definition
        if "archive" in definition:
            if "image" in definition:
                raise ValueError("Choose either a registry image or a Docker archive.")
            definition["archive"] = pin_docker_archive(definition["archive"], source)
            definition["image"] = definition["archive"]["image_id"]
        engine = definition.get("engine", "docker")
        if not isinstance(engine, str) or not engine or any(c in engine for c in "\r\n"):
            raise ValueError("Docker engine must be a nonempty executable name or path.")
        image = definition.get("image")
        if "archive" not in definition and (
            not isinstance(image, str)
            or not re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}", image
            )
        ):
            raise ValueError(
                "Docker images must use an immutable repository@sha256:digest reference."
            )
        if (
            not isinstance(definition.get("executable"), str)
            or not definition["executable"].isidentifier()
        ):
            raise ValueError("Docker executable must be a valid executable label.")
        if definition.get("platform") not in {"linux/amd64", "linux/arm64"}:
            raise ValueError(
                "Specify a supported Docker platform: linux/amd64 or linux/arm64."
            )
        for key in ("args", "verify_args", "run_args"):
            value = definition.get(key, [])
            if not isinstance(value, list) or any(
                not isinstance(item, str) for item in value
            ):
                raise ValueError(f"Docker {key} must be a list of strings.")
        if not definition.get("verify_args"):
            raise ValueError(
                "Docker verify_args must declare a nonempty entrypoint readiness check."
            )
        if "verify_validator" in definition and (
            not isinstance(definition["verify_validator"], str)
            or definition["verify_validator"] not in self.app.env_check_validators
        ):
            raise ValueError(
                "Docker verify_validator must name an application-registered validator."
            )
        environment = definition.get("environment", {})
        if not isinstance(environment, dict) or any(
            not isinstance(key, str)
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key)
            or not isinstance(value, str)
            for key, value in environment.items()
        ):
            raise ValueError(
                "Docker environment must map variable names to string values."
            )
        for key in ("network", "entrypoint"):
            if key in definition and not isinstance(definition[key], str):
                raise ValueError(f"Docker {key} must be a string.")
        for key in ("map_user", "mount_workdir"):
            if key in definition and not isinstance(definition[key], bool):
                raise ValueError(f"Docker {key} must be a boolean.")
        if not isinstance(definition.get("workdir", "/work"), str) or not re.fullmatch(
            r"/[A-Za-z0-9_./-]*", definition.get("workdir", "/work")
        ):
            raise ValueError("Docker workdir must be an absolute container path.")

    def get_environment_variables(self) -> Mapping[str, str]:
        return self.definition.get("environment", {})

    def get_runtime_environment_variables(self) -> Mapping[str, str]:
        """Map Docker environment keys to workflow-shell variable names."""
        return {}

    def get_network(self) -> str | None:
        return self.definition.get("network")

    def get_run_arguments(self) -> list[str]:
        """Static docker-run arguments, shared by readiness checks and execution."""
        arguments = [
            "run",
            "--rm",
            "--pull",
            "never",
            "--platform",
            self.definition["platform"],
            "--workdir",
            self.definition.get("workdir", "/work"),
        ]
        if (network := self.get_network()) is not None:
            arguments.extend(["--network", network])
        for name, value in sorted(self.get_environment_variables().items()):
            arguments.extend(["--env", f"{name}={value}"])
        if "entrypoint" in self.definition:
            arguments.extend(["--entrypoint", self.definition["entrypoint"]])
        return [*arguments, *self.definition.get("run_args", [])]

    def get_command(self) -> str:
        """Construct the command; subclasses can replace this or smaller hooks."""
        shell = self.app.config.default_shell
        if shell not in {"bash", "powershell"}:
            raise ValueError("Docker executable definitions support Bash and PowerShell.")

        def quote(value: str) -> str:
            return (
                shlex.quote(value)
                if shell == "bash"
                else "'" + value.replace("'", "''") + "'"
            )

        arguments = self.get_run_arguments()
        runtime_variables = self.get_runtime_environment_variables()
        command_arguments = []
        index = 0
        while index < len(arguments):
            argument = arguments[index]
            if argument == "--env" and index + 1 < len(arguments):
                name, separator, value = arguments[index + 1].partition("=")
                variable = runtime_variables.get(name)
                if variable is not None and separator:
                    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", variable):
                        raise ValueError(
                            f"Invalid runtime environment variable name: {variable!r}."
                        )
                    if not re.fullmatch(r"[A-Za-z0-9_.+-]*", value):
                        raise ValueError(
                            "Runtime environment defaults must be simple values."
                        )
                    if shell == "bash":
                        rendered = f'"{name}=${{{variable}:-{value}}}"'
                    else:
                        escaped_default = value.replace("'", "''")
                        rendered = (
                            f'"{name}=$(if ([string]::IsNullOrEmpty($env:{variable})) '
                            f"{{ '{escaped_default}' }} "
                            f'else {{ $env:{variable} }})"'
                        )
                    command_arguments.extend([quote(argument), rendered])
                    index += 2
                    continue
            command_arguments.append(quote(argument))
            index += 1
        command = ("& " if shell == "powershell" else "") + " ".join(
            [
                quote(self.definition.get("engine", "docker")),
                *command_arguments,
            ]
        )
        if self.definition.get("mount_workdir", True):
            command += (
                ' --volume "${PWD}:' + self.definition.get("workdir", "/work") + '"'
            )
        if os.name == "posix" and self.definition.get("map_user", True):
            if shell != "bash":
                raise ValueError(
                    "Docker execution on POSIX currently requires Bash for user mapping."
                )
            command += ' --user "$(id -u):$(id -g)"'
        return (
            command
            + " "
            + " ".join(
                quote(arg)
                for arg in [self.definition["image"], *self.definition.get("args", [])]
            )
        )

    def get_environment(self, prefix: Path | None = None) -> Environment:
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
                            command=self.get_command(),
                            num_cores=self.definition.get("num_cores", 1),
                            parallel_mode=self.definition.get("parallel_mode"),
                        )
                    ],
                )
            ],
        )

    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        status, report = self.provision_image()
        return InstallResult(status, True, report)

    def check(self, environment: Environment) -> dict[str, Any]:
        return self.provision_image(allow_pull=False)[1]

    def get_archive_load_command(
        self, archive: str | Path, *, engine: str | None = None
    ) -> list[str]:
        return [
            engine or self.definition.get("engine", "docker"),
            "load",
            "--input",
            str(archive),
        ]

    def provision_image(self, *, allow_pull: bool = True) -> tuple[str, dict[str, Any]]:
        definition = self.definition
        executable = shutil.which(definition.get("engine", "docker"))
        if executable is None:
            raise RuntimeError(
                "Docker was not found. Install/start a Docker runtime before provisioning this implementation."
            )
        server = json.loads(
            _call([executable, "version", "--format", "{{json .Server}}"]).stdout
        )
        image = definition["image"]
        inspect_command = [
            executable,
            "image",
            "inspect",
            image,
            "--format",
            "{{json .}}",
        ]
        inspection = _call(inspect_command, check=False)
        status = "reused"
        if inspection.returncode:
            if not allow_pull:
                raise RuntimeError(
                    f"Docker image {image!r} is unavailable: {inspection.stderr.strip()}. "
                    "Provision the environment before submitting."
                )
            if "no such image" not in inspection.stderr.lower():
                raise RuntimeError(
                    f"Docker image inspection failed: {inspection.stderr.strip()}"
                )
            if "archive" in definition:
                archive = verify_local_file(definition["archive"])
                transfer = _call(
                    self.get_archive_load_command(archive, engine=executable)
                )
            else:
                transfer = _call(
                    [
                        executable,
                        "image",
                        "pull",
                        "--platform",
                        definition["platform"],
                        image,
                    ]
                )
            log_provisioning_output(transfer.stdout)
            inspection = _call(inspect_command)
            status = "created"
        details = json.loads(inspection.stdout)
        actual = f"{details.get('Os')}/{details.get('Architecture')}"
        if actual != definition["platform"]:
            raise RuntimeError(
                f"Docker image platform mismatch: expected {definition['platform']}, found {actual}."
            )
        if "archive" in definition:
            if details.get("Id") != definition["archive"]["image_id"]:
                raise RuntimeError("Docker image ID does not match the pinned archive.")
        else:
            expected = image.rsplit("@", 1)[1]
            if not any(
                item.endswith("@" + expected) for item in details.get("RepoDigests", [])
            ):
                raise RuntimeError(
                    "Docker image digest does not match the pinned definition."
                )
        command = [
            executable,
            *self.get_readiness_run_arguments(),
            image,
            *definition.get("args", []),
            *definition["verify_args"],
        ]
        readiness = _call(command)
        log_provisioning_output(readiness.stdout)
        report = {
            "kind": "docker",
            "image": image,
            "image_id": details["Id"],
            "platform": actual,
            "docker_server_version": server.get("Version"),
            "verify_args": definition["verify_args"],
            "returncode": 0,
            **(
                {"archive_sha256": definition["archive"]["sha256"]}
                if "archive" in definition
                else {}
            ),
        }
        validator_name = definition.get("verify_validator")
        if validator_name:
            report["version_check"] = validate_check_output(
                self.app,
                command,
                validator_name,
                readiness.stdout,
                self.specifiers,
                environment_name=self.name,
            )
        return status, report

    def get_readiness_run_arguments(self) -> list[str]:
        """Return container arguments for host-side readiness checks."""
        return self.get_run_arguments()


def _call(command: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=1800
    )
    log_provisioning_output(result.stderr)
    if check and result.returncode:
        detail = (result.stderr or result.stdout).strip()[-2000:]
        raise RuntimeError(f"Docker command failed (exit {result.returncode}): {detail}")
    return result
