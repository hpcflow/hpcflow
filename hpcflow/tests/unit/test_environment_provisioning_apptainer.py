"""Managed SIF lifecycle and command transport without a cluster runtime."""

import hashlib
from pathlib import Path
import shlex
from subprocess import CompletedProcess
from unittest.mock import Mock

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.environments import (
    ProvisioningError,
    apply_plan,
    plan_environments,
)
from hpcflow.sdk.environments.checks import check_environment, EnvironmentCheckError
from hpcflow.sdk.environments.provisioners import (
    ApptainerProvisioner,
    SingularityProvisioner,
)
from hpcflow.sdk.environments.provisioners import apptainer
from hpcflow.sdk.core.utils import write_YAML_file

IMAGE = "docker://example/solver@sha256:" + "a" * 64


@pytest.fixture
def definition():
    return {
        "image": IMAGE,
        "platform": "linux/amd64",
        "executable": "solver",
        "verify_args": ["--help"],
        "setup": ["module load containers"],
    }


@pytest.fixture
def catalogue(tmp_path, modifiable_config, monkeypatch, definition):
    monkeypatch.setattr(type(hf.config), "default_shell", property(lambda self: "bash"))
    monkeypatch.setattr(hf, "_user_data_dir", tmp_path / "app-data")
    hf._load_template_components("environments")
    path = tmp_path / "catalogue.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {
                "sif_solver_env": {
                    "prefer": ["apptainer"],
                    "implementations": {
                        "apptainer": definition,
                        "singularity": definition,
                    },
                }
            },
        },
        path,
    )
    yield path
    hf._environments = None


@pytest.fixture
def runtime(monkeypatch):
    calls = []

    def run(self, command, directory):
        arguments = shlex.split(command)
        calls.append(arguments)
        if "pull" in arguments:
            Path(arguments[-2]).write_bytes(b"verified SIF contents")
        if "--version" in arguments:
            return self.method + " version 1.4.0"
        return "ready"

    monkeypatch.setattr(ApptainerProvisioner, "_check_host", lambda self: None)
    monkeypatch.setattr(ApptainerProvisioner, "_run", run)
    return calls


def test_dry_run_does_not_contact_runtime(catalogue, monkeypatch):
    probe = Mock(side_effect=AssertionError("unexpected runtime call"))
    monkeypatch.setattr(ApptainerProvisioner, "_run", probe)
    result = hf.provision_environments(catalogue, dry_run=True)
    assert result[0]["method"] == "apptainer"
    probe.assert_not_called()


@pytest.mark.parametrize("engine", ["apptainer", "singularity"])
def test_pull_reuse_and_submission_check(catalogue, runtime, tmp_path, engine):
    first = hf.provision_environments(catalogue, method=engine)[0]
    assert first["status"] == "created" and first["verified"]
    assert sum("pull" in call for call in runtime) == 1
    assert runtime[0] == [
        engine,
        "pull",
        "--arch",
        "amd64",
        str(Path(runtime[0][-2])),
        IMAGE,
    ]
    environment = hf.envs.get(name="sif_solver_env")
    command = environment.executables[0].instances[0].command
    assert shlex.split(command)[0] == engine
    assert first["prefix"] in command
    assert environment.setup == ("module load containers",)
    second = hf.provision_environments(catalogue, method=engine)[0]
    assert second["status"] == "reused"
    assert check_environment(hf, environment)["status"] == "passed"
    assert sum("pull" in call for call in runtime) == 1
    verification = environment.provisioning["verification"]
    assert (
        verification["sif_sha256"] == hashlib.sha256(b"verified SIF contents").hexdigest()
    )
    # Every readiness command uses a local image, never an OCI URI.
    assert all(IMAGE not in call for call in runtime if "pull" not in call)


def test_check_rejects_changed_or_missing_sif_without_pull(catalogue, runtime):
    result = hf.provision_environments(catalogue)[0]
    environment = hf.envs.get(name="sif_solver_env")
    image = Path(result["prefix"]) / "image.sif"
    image.write_bytes(b"changed")
    runtime.clear()
    with pytest.raises(EnvironmentCheckError, match="SHA-256 has changed"):
        check_environment(hf, environment)
    assert runtime == []
    image.unlink()
    with pytest.raises(EnvironmentCheckError, match="missing"):
        check_environment(hf, environment)
    assert runtime == []


def test_partial_installation_is_not_reused(catalogue, runtime):
    plan = plan_environments(hf, catalogue)[0]
    plan.prefix.mkdir(parents=True)
    with pytest.raises(ProvisioningError, match="Incomplete or unrecognised"):
        apply_plan(hf, plan)
    assert runtime == []


def test_failed_readiness_is_not_published(catalogue, runtime, monkeypatch):
    original = ApptainerProvisioner._run

    def run(self, command, directory):
        if "--help" in command:
            raise ProvisioningError("solver cannot start")
        return original(self, command, directory)

    monkeypatch.setattr(ApptainerProvisioner, "_run", run)
    plan = plan_environments(hf, catalogue)[0]
    with pytest.raises(ProvisioningError, match="cannot start"):
        apply_plan(hf, plan)
    assert not plan.prefix.exists()
    assert not list(plan.prefix.parent.glob(".sif-*"))
    assert not any(env.name == "sif_solver_env" for env in hf.envs)


def test_command_quotes_arguments_and_supports_exec(definition, tmp_path):
    definition.update(
        command=["/opt/solver tool"],
        args=["literal $(date)", "two words"],
        binds=["/shared/data:/data:ro"],
        environment={"EXAMPLE": "literal $VALUE"},
    )
    provider = ApptainerProvisioner(hf, "solver", {}, definition)
    provider.prepare("unused", {})
    image = tmp_path / "image with spaces.sif"
    arguments = shlex.split(provider.get_command(image))
    assert arguments[:3] == ["apptainer", "exec", "--no-eval"]
    assert "--cleanenv" in arguments
    assert "EXAMPLE=literal $VALUE" in arguments
    assert "/shared/data:/data:ro" in arguments
    assert "${PWD}:/work" in arguments
    assert arguments[-4:] == [
        str(image),
        "/opt/solver tool",
        "literal $(date)",
        "two words",
    ]


def test_site_setup_applies_to_engine_calls(catalogue, monkeypatch, tmp_path, definition):
    calls = []

    def run(arguments, **kwargs):
        script = Path(arguments[-1]).read_text(encoding="utf-8")
        calls.append(script)
        return CompletedProcess(arguments, 0, "engine version", "")

    monkeypatch.setattr(apptainer.subprocess, "run", run)
    shell = Mock()
    shell.get_command_file_launch_command.side_effect = lambda path: ["bash", path]
    monkeypatch.setattr(apptainer, "get_shell", Mock(return_value=shell))
    provider = ApptainerProvisioner(hf, "solver", {}, definition)
    assert provider._run("apptainer --version", tmp_path) == "engine version"
    assert "set -e\nmodule load containers\napptainer --version" in calls[0]


@pytest.mark.parametrize(
    "changes",
    [
        {"image": "docker://solver:latest"},
        {"platform": "windows/amd64"},
        {"verify_args": []},
        {"environment": {"BAD-NAME": "1"}},
        {"binds": ["relative:/data"]},
        {"binds": ["/source:/data:invalid"]},
        {"workdir": "/work;echo unsafe"},
        {"cleanenv": "yes"},
    ],
)
def test_invalid_definitions_rejected(definition, changes):
    provider = ApptainerProvisioner(hf, "solver", {}, {**definition, **changes})
    with pytest.raises(ValueError):
        provider.prepare("unused", {})


def test_host_must_match_image_platform(definition, monkeypatch):
    provider = ApptainerProvisioner(hf, "solver", {}, definition)
    monkeypatch.setattr(apptainer.platform, "system", lambda: "Linux")
    monkeypatch.setattr(apptainer.platform, "machine", lambda: "aarch64")
    with pytest.raises(ProvisioningError, match="matching linux/amd64"):
        provider._check_host()


def test_app_can_specialise_runtime_policy(catalogue, definition, monkeypatch):
    class SolverApptainer(ApptainerProvisioner):
        def get_run_arguments(self):
            return [*super().get_run_arguments(), "--nv"]

    monkeypatch.setattr(
        hf, "env_implementation_classes", {"solver-apptainer": SolverApptainer}
    )
    from hpcflow.sdk.environments.provisioners.registry import create_implementation

    provider = create_implementation(
        hf,
        "apptainer",
        "solver",
        {},
        {
            **definition,
            "type": "solver-apptainer",
        },
    )
    assert "--nv" in provider.get_run_arguments()
    assert SingularityProvisioner(hf, "solver", {}, definition).method == "singularity"
