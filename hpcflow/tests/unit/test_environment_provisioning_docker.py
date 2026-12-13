"""Docker provisioning without requiring a daemon or pulling solver images."""

import json
from pathlib import Path
from subprocess import CompletedProcess
from unittest.mock import Mock

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk import env_impl
from hpcflow.sdk.core.utils import write_YAML_file
from hpcflow.sdk.env_impl import docker

DIGEST = "sha256:" + "a" * 64
IMAGE = "example/solver@" + DIGEST


@pytest.fixture
def definition():
    return {
        "image": IMAGE,
        "platform": "linux/amd64",
        "executable": "damask_grid",
        "verify_args": ["--help"],
    }


@pytest.fixture
def catalogue(tmp_path, modifiable_config, monkeypatch, definition):
    monkeypatch.setattr(hf, "_user_data_dir", tmp_path / "app-data")
    hf._load_template_components("environments")
    path = tmp_path / "env.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {
                "docker_solver_env": {
                    "prefer": ["docker"],
                    "implementations": {"docker": definition},
                }
            },
        },
        path,
    )
    yield path
    hf._environments = None


@pytest.fixture
def image_calls(monkeypatch):
    calls = []

    def call(command, *, check=True):
        calls.append(command)
        if "version" in command:
            return CompletedProcess(command, 0, json.dumps({"Version": "test"}), "")
        if "inspect" in command:
            return CompletedProcess(
                command,
                0,
                json.dumps(
                    {
                        "Id": "sha256:image",
                        "Os": "linux",
                        "Architecture": "amd64",
                        "RepoDigests": [IMAGE],
                    }
                ),
                "",
            )
        return CompletedProcess(command, 0, "solver ready", "")

    monkeypatch.setattr(docker.shutil, "which", lambda name: "docker")
    monkeypatch.setattr(docker, "_call", call)
    return calls


def test_docker_dry_run_does_not_contact_runtime(catalogue, monkeypatch):
    probe = Mock(side_effect=AssertionError("unexpected Docker call"))
    monkeypatch.setattr(docker, "_call", probe)
    plan = hf.provision_environments(catalogue, dry_run=True)
    assert plan[0]["method"] == "docker"
    probe.assert_not_called()


def test_existing_image_reused_and_entrypoint_checked(definition, image_calls):
    status, report = docker.provision(definition)
    assert status == "reused"
    assert not any("pull" in call for call in image_calls)
    assert image_calls[-1][-2:] == [IMAGE, "--help"]
    assert report["image"] == IMAGE
    assert report["platform"] == "linux/amd64"


def test_missing_image_is_pulled_by_digest(definition, image_calls, monkeypatch):
    original = docker._call
    first = True

    def call(command, *, check=True):
        nonlocal first
        if "inspect" in command and first:
            first = False
            return CompletedProcess(command, 1, "", "Error: No such image")
        return original(command, check=check)

    monkeypatch.setattr(docker, "_call", call)
    status, _ = docker.provision(definition)
    assert status == "created"
    assert ["docker", "image", "pull", "--platform", "linux/amd64", IMAGE] in image_calls


@pytest.mark.parametrize(
    "field,value,error",
    [
        ("Architecture", "arm64", "platform mismatch"),
        ("RepoDigests", ["example/solver@sha256:wrong"], "digest does not match"),
    ],
)
def test_wrong_platform_or_digest_is_rejected(
    definition, image_calls, monkeypatch, field, value, error
):
    original = docker._call

    def call(command, *, check=True):
        result = original(command, check=check)
        if "inspect" in command:
            data = json.loads(result.stdout)
            data[field] = value
            result.stdout = json.dumps(data)
        return result

    monkeypatch.setattr(docker, "_call", call)
    with pytest.raises(RuntimeError, match=error):
        docker.provision(definition)
    assert not any("run" in call for call in image_calls)


def test_runtime_failure_does_not_register_environment(catalogue, monkeypatch):
    monkeypatch.setattr(
        docker, "provision", Mock(side_effect=RuntimeError("daemon unavailable"))
    )
    before = hf.config.config_file_contents
    with pytest.raises(RuntimeError, match="daemon unavailable"):
        hf.provision_environments(catalogue)
    assert hf.config.config_file_contents == before
    assert all(env.name != "docker_solver_env" for env in hf.envs)


def test_success_registers_definition_and_verification_record(catalogue, image_calls):
    result = hf.provision_environments(catalogue)[0]
    assert result["verified"] is True
    record = json.loads(Path(result["resolution_file"]).read_text())
    assert record["verification"]["kind"] == "docker"
    assert record["verification"]["image"] == IMAGE
    executable = hf.envs.get(name="docker_solver_env").executables[0]
    assert executable.label == "damask_grid"
    assert IMAGE in executable.instances[0].command
    again = hf.provision_environments(catalogue)[0]
    assert again["status"] == "reused"
    assert len([env for env in hf.envs if env.name == "docker_solver_env"]) == 1


def test_mutable_image_tag_rejected(catalogue):
    data = {
        "schema_version": 1,
        "environments": {
            "docker_solver_env": {
                "implementations": {
                    "docker": {
                        "image": "example:latest",
                        "executable": "damask_grid",
                        "platform": "linux/amd64",
                        "verify_args": ["--help"],
                    }
                }
            }
        },
    }
    write_YAML_file(data, catalogue)
    with pytest.raises(env_impl.ProvisioningError, match="immutable"):
        hf.provision_environments(catalogue, dry_run=True)


def test_missing_docker_has_actionable_error(definition, monkeypatch):
    monkeypatch.setattr(docker.shutil, "which", lambda name: None)
    with pytest.raises(RuntimeError, match="Docker was not found"):
        docker.provision(definition)


@pytest.mark.skipif(
    __import__("os").name != "nt", reason="PowerShell argument transport on Windows"
)
def test_generated_command_preserves_workdir_and_arguments(
    catalogue, definition, tmp_path
):
    import subprocess
    from hpcflow.sdk.submission.shells import get_shell

    directory = tmp_path / "working directory with spaces"
    directory.mkdir()
    report = directory / "arguments.json"
    candidate = docker.environment(hf, "solver", {}, definition)
    command = candidate.executables[0].instances[0].command
    script = directory / "check.ps1"
    script.write_text(
        "function docker { $args | ConvertTo-Json -Compress | Set-Content -LiteralPath 'arguments.json' }\n"
        + command
        + ' --geom "geom file.vti"\n',
        encoding="utf-8",
    )
    subprocess.run(
        get_shell("powershell").get_command_file_launch_command(str(script)),
        cwd=directory,
        check=True,
        capture_output=True,
    )
    arguments = json.loads(report.read_text(encoding="utf-8-sig"))
    assert str(directory) + ":/work" in arguments
    assert arguments[-2:] == ["--geom", "geom file.vti"]
    assert IMAGE in arguments
