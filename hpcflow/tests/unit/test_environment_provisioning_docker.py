"""Docker provisioning without requiring a daemon or pulling solver images."""

import json
from pathlib import Path
import shlex
import subprocess
from subprocess import CompletedProcess
from unittest.mock import Mock

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk import environments
from hpcflow.sdk.core.utils import write_YAML_file
from hpcflow.sdk.environments.provisioners import docker
from hpcflow.sdk.submission.shells import get_shell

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
    status, report = docker.DockerProvisioner(
        hf, "solver", {}, definition
    ).provision_image()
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
    status, _ = docker.DockerProvisioner(hf, "solver", {}, definition).provision_image()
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
        docker.DockerProvisioner(hf, "solver", {}, definition).provision_image()
    assert not any("run" in call for call in image_calls)


def test_runtime_failure_does_not_register_environment(catalogue, monkeypatch):
    monkeypatch.setattr(
        docker.DockerProvisioner,
        "provision_image",
        Mock(side_effect=RuntimeError("daemon unavailable")),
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
    with pytest.raises(environments.ProvisioningError, match="immutable"):
        hf.provision_environments(catalogue, dry_run=True)


def test_missing_docker_has_actionable_error(definition, monkeypatch):
    monkeypatch.setattr(docker.shutil, "which", lambda name: None)
    with pytest.raises(RuntimeError, match="Docker was not found"):
        docker.DockerProvisioner(hf, "solver", {}, definition).provision_image()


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
    candidate = docker.DockerProvisioner(hf, "solver", {}, definition).get_environment()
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


def test_generic_docker_has_no_solver_specific_runtime_policy(definition):
    provider = docker.DockerProvisioner(hf, "solver", {}, definition)
    arguments = provider.get_run_arguments()
    assert not any("OMP_NUM_THREADS" in item for item in arguments)
    assert "--network" not in arguments
    definition.update(
        entrypoint="another_solver",
        environment={"SOLVER_MODE": "a b"},
        run_args=["--ipc", "host"],
    )
    custom = docker.DockerProvisioner(hf, "solver", {}, definition)
    custom.prepare("unused", {})
    assert "another_solver" in custom.get_run_arguments()
    assert "SOLVER_MODE=a b" in custom.get_run_arguments()
    assert "--ipc" in custom.get_command()


@pytest.mark.parametrize("runtime_value", ["7", None])
def test_runtime_environment_is_expanded_only_for_workflow_commands(
    definition, tmp_path, runtime_value
):
    class RuntimeDocker(docker.DockerProvisioner):
        def get_environment_variables(self):
            return {"OMP_NUM_THREADS": "1"}

        def get_runtime_environment_variables(self):
            return {"OMP_NUM_THREADS": "MATFLOW_RUN_NUM_THREADS"}

    provider = RuntimeDocker(hf, "solver", {}, definition)
    assert "OMP_NUM_THREADS=1" in provider.get_run_arguments()
    command = provider.get_command()
    shell_name = hf.config.default_shell
    output = tmp_path / "docker-arguments.txt"
    if shell_name == "bash":
        assignment = (
            f"export MATFLOW_RUN_NUM_THREADS={runtime_value}"
            if runtime_value is not None
            else "unset MATFLOW_RUN_NUM_THREADS"
        )
        contents = (
            f"docker() {{ printf '%s\\n' \"$@\" > {shlex.quote(str(output))}; }}\n"
            f"{assignment}\n{command}\n"
        )
    else:
        assignment = (
            f"$env:MATFLOW_RUN_NUM_THREADS = '{runtime_value}'"
            if runtime_value is not None
            else "Remove-Item Env:MATFLOW_RUN_NUM_THREADS -ErrorAction SilentlyContinue"
        )
        contents = (
            f"function docker {{ $args | Set-Content -LiteralPath '{output}' }}\n"
            f"{assignment}\n{command}\n"
        )
    script = tmp_path / ("check.sh" if shell_name == "bash" else "check.ps1")
    script.write_text(contents, encoding="utf-8", newline="\n")
    settings = hf.config.shells.get(shell_name)
    shell = get_shell(shell_name, **(settings["defaults"] if settings else {}))
    subprocess.run(
        shell.get_command_file_launch_command(str(script)),
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )
    arguments = output.read_text(encoding="utf-8").splitlines()
    environment_arg = arguments[arguments.index("--env") + 1]
    assert environment_arg == f"OMP_NUM_THREADS={runtime_value or '1'}"


def test_readiness_check_uses_runtime_environment_default(definition, image_calls):
    class RuntimeDocker(docker.DockerProvisioner):
        def get_environment_variables(self):
            return {"OMP_NUM_THREADS": "1"}

        def get_runtime_environment_variables(self):
            return {"OMP_NUM_THREADS": "MATFLOW_RUN_NUM_THREADS"}

    provider = RuntimeDocker(hf, "solver", {}, definition)
    provider.check(provider.get_environment())
    arguments = image_calls[-1]
    assert arguments[arguments.index("--env") + 1] == "OMP_NUM_THREADS=1"


def test_app_docker_subclass_is_selected_recorded_and_scoped(
    catalogue, definition, image_calls, monkeypatch
):
    from types import SimpleNamespace
    from hpcflow.sdk.core.utils import read_YAML_file
    from hpcflow.sdk.environments.provisioners.registry import create_implementation

    class SolverDocker(docker.DockerProvisioner):
        implementation_version = "2"

        def get_run_arguments(self):
            return [*super().get_run_arguments(), "--ipc", "host"]

    monkeypatch.setattr(hf, "env_implementation_classes", {"solver-docker": SolverDocker})
    data = read_YAML_file(catalogue)
    data["environments"]["docker_solver_env"]["implementations"]["docker"][
        "type"
    ] = "solver-docker"
    write_YAML_file(data, catalogue)
    planned = environments.plan_environments(hf, catalogue)[0]
    result = hf.provision_environments(catalogue)[0]
    assert (
        "--ipc"
        in hf.envs.get(name="docker_solver_env").executables[0].instances[0].command
    )
    identity = result["resolution"]["installation"]["implementation"]
    assert identity["class"].endswith("SolverDocker") and identity["version"] == "2"
    monkeypatch.setattr(SolverDocker, "implementation_version", "3")
    assert (
        environments.plan_environments(hf, catalogue)[0].fingerprint
        != planned.fingerprint
    )
    other = SimpleNamespace(env_implementation_classes={})
    default = create_implementation(other, "docker", "other", {}, definition)
    assert type(default) is docker.DockerProvisioner
    assert "--ipc" not in default.get_run_arguments()


def test_unknown_class_selector_does_not_import_python(catalogue, monkeypatch):
    from hpcflow.sdk.core.utils import read_YAML_file

    data = read_YAML_file(catalogue)
    data["environments"]["docker_solver_env"]["implementations"]["docker"][
        "type"
    ] = "unregistered.python:Class"
    write_YAML_file(data, catalogue)
    call = Mock(side_effect=AssertionError("must not contact Docker"))
    monkeypatch.setattr(docker, "_call", call)
    with pytest.raises(
        environments.ProvisioningError, match="register it on the application"
    ):
        hf.provision_environments(catalogue, dry_run=True)
    call.assert_not_called()


def test_app_can_supply_an_entirely_new_implementation_method(catalogue, monkeypatch):
    from hpcflow.sdk.environments.provisioners import (
        EnvironmentProvisioner,
        InstallResult,
    )

    class LocalImplementation(EnvironmentProvisioner):
        method = "local"

        def get_environment(self, prefix=None):
            return self.app.Environment(
                name=self.name,
                specifiers=self.specifiers,
                executables=[
                    self.app.Executable(
                        label="local",
                        instances=[
                            self.app.ExecutableInstance(
                                command="echo local", num_cores=1, parallel_mode=None
                            )
                        ],
                    )
                ],
            )

        def install(self, plan, environment, *, reuse_definition, uv_executable=None):
            return InstallResult(
                "reused" if reuse_definition else "created", True, {"tool": "local"}
            )

    monkeypatch.setattr(hf, "env_implementation_classes", {"local": LocalImplementation})
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {
                "custom_env": {"prefer": ["local"], "implementations": {"local": {}}}
            },
        },
        catalogue,
    )
    first = hf.provision_environments(catalogue)[0]
    assert first["verified"] is True and first["method"] == "local"
    assert (
        hf.envs.get(name="custom_env").executables[0].instances[0].command == "echo local"
    )
    assert hf.provision_environments(catalogue)[0]["status"] == "reused"
    from click.testing import CliRunner
    from hpcflow.sdk.cli import _make_env_CLI

    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(
        cli,
        [
            "provision",
            "--source",
            str(catalogue),
            "--all",
            "--method",
            "local",
            "--dry-run",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)[0]["method"] == "local"


def test_application_can_override_the_default_class(catalogue, monkeypatch):
    class SiteDocker(docker.DockerProvisioner):
        pass

    monkeypatch.setattr(hf, "env_implementation_classes", {"docker": SiteDocker})
    assert isinstance(
        environments.plan_environments(hf, catalogue)[0].provider, SiteDocker
    )


def test_type_selector_must_match_the_method_family(catalogue, monkeypatch):
    from hpcflow.sdk.core.utils import read_YAML_file
    from hpcflow.sdk.environments.provisioners import UVProvisioner

    monkeypatch.setattr(hf, "env_implementation_classes", {"wrong-family": UVProvisioner})
    data = read_YAML_file(catalogue)
    data["environments"]["docker_solver_env"]["implementations"]["docker"][
        "type"
    ] = "wrong-family"
    write_YAML_file(data, catalogue)
    with pytest.raises(environments.ProvisioningError, match="does not implement method"):
        hf.provision_environments(catalogue, dry_run=True)


def test_submission_check_never_pulls_missing_image(definition, image_calls, monkeypatch):
    original = docker._call

    def call(command, *, check=True):
        if "inspect" in command:
            return CompletedProcess(command, 1, "", "No such image")
        return original(command, check=check)

    monkeypatch.setattr(docker, "_call", call)
    provider = docker.DockerProvisioner(hf, "solver", {}, definition)
    with pytest.raises(RuntimeError, match="Provision the environment before submitting"):
        provider.check(provider.get_environment())
    assert not any("pull" in command for command in image_calls)


def test_submission_check_runs_readiness_for_existing_image(definition, image_calls):
    provider = docker.DockerProvisioner(hf, "solver", {}, definition)
    report = provider.check(provider.get_environment())
    assert report["returncode"] == 0
    assert image_calls[-1][-2:] == [IMAGE, "--help"]
    assert not any("pull" in command for command in image_calls)
