"""Provision digest-pinned Docker images and expose their entrypoints."""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment


def validate(definition: dict[str, Any]) -> None:
    if definition.keys() - {
        "image",
        "platform",
        "executable",
        "args",
        "verify_args",
        "setup",
        "platforms",
    }:
        raise ValueError("Unknown Docker implementation settings.")
    image = definition.get("image")
    if not isinstance(image, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._:/-]*@sha256:[0-9a-f]{64}", image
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
    for key in ("args", "verify_args", "setup"):
        value = definition.get(key, [])
        if not isinstance(value, list) or any(
            not isinstance(item, str) for item in value
        ):
            raise ValueError(f"Docker {key} must be a list of strings.")
    if not definition.get("verify_args"):
        raise ValueError(
            "Docker verify_args must declare a nonempty entrypoint readiness check."
        )


def environment(
    app: BaseApp, name: str, specifiers: dict[str, str], definition: dict[str, Any]
) -> Environment:
    shell = app.config.default_shell
    if shell not in {"bash", "powershell"}:
        raise ValueError("Docker executable definitions support Bash and PowerShell.")

    def quote(value: str) -> str:
        return (
            shlex.quote(value)
            if shell == "bash"
            else "'" + value.replace("'", "''") + "'"
        )

    arguments = [
        "docker",
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--platform",
        definition["platform"],
        "--workdir",
        "/work",
        "--env",
        "OMP_NUM_THREADS=1",
    ]
    command = ("& " if shell == "powershell" else "") + " ".join(
        quote(arg) for arg in arguments
    )
    command += ' --volume "${PWD}:/work"'
    if os.name == "posix":
        if shell != "bash":
            raise ValueError(
                "Docker execution on POSIX currently requires Bash for user mapping."
            )
        command += ' --user "$(id -u):$(id -g)"'
    command += " " + " ".join(
        quote(arg) for arg in [definition["image"], *definition.get("args", [])]
    )
    return app.Environment(
        name=name,
        specifiers=specifiers,
        setup=definition.get("setup", []),
        setup_label="docker",
        executables=[
            app.Executable(
                label=definition["executable"],
                instances=[
                    app.ExecutableInstance(
                        command=command, num_cores=1, parallel_mode=None
                    )
                ],
            )
        ],
    )


def _call(command: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        command, check=False, capture_output=True, text=True, timeout=1800
    )
    if check and result.returncode:
        detail = (result.stderr or result.stdout).strip()[-2000:]
        raise RuntimeError(f"Docker command failed (exit {result.returncode}): {detail}")
    return result


def provision(definition: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Pull only if absent, inspect platform/digest, then test the declared entrypoint."""
    executable = shutil.which("docker")
    if executable is None:
        raise RuntimeError(
            "Docker was not found. Install/start a Docker runtime before provisioning this implementation."
        )
    server = json.loads(
        _call([executable, "version", "--format", "{{json .Server}}"]).stdout
    )
    image = definition["image"]
    inspect_command = [executable, "image", "inspect", image, "--format", "{{json .}}"]
    inspection = _call(inspect_command, check=False)
    status = "reused"
    if inspection.returncode:
        if "no such image" not in inspection.stderr.lower():
            raise RuntimeError(
                f"Docker image inspection failed: {inspection.stderr.strip()}"
            )
        _call([executable, "image", "pull", "--platform", definition["platform"], image])
        inspection = _call(inspect_command)
        status = "created"
    details = json.loads(inspection.stdout)
    actual = f"{details.get('Os')}/{details.get('Architecture')}"
    if actual != definition["platform"]:
        raise RuntimeError(
            f"Docker image platform mismatch: expected {definition['platform']}, found {actual}."
        )
    expected = image.rsplit("@", 1)[1]
    if not any(item.endswith("@" + expected) for item in details.get("RepoDigests", [])):
        raise RuntimeError("Docker image digest does not match the pinned definition.")
    command = [
        executable,
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "none",
        "--platform",
        definition["platform"],
        image,
        *definition.get("args", []),
        *definition["verify_args"],
    ]
    _call(command)
    return status, {
        "kind": "docker",
        "image": image,
        "image_id": details["Id"],
        "platform": actual,
        "docker_server_version": server.get("Version"),
        "verify_args": definition["verify_args"],
        "returncode": 0,
    }
