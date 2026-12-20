"""Local container identities and lifecycle without a container runtime."""

import hashlib
import io
import json
from pathlib import Path
import shlex
from subprocess import CompletedProcess
import tarfile
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.environments.provisioners import (
    DockerProvisioner,
    SingularityProvisioner,
)
from hpcflow.sdk.environments.provisioners.base import ProvisioningError
from hpcflow.sdk.environments.provisioners import docker
from hpcflow.sdk.environments.provisioners.container_sources import pin_docker_archive
from hpcflow.sdk.environments.provisioners.registry import implementation_class


def make_archive(path, *, two_images=False):
    configs = [b'{"os":"linux","architecture":"amd64"}']
    if two_images:
        configs.append(b'{"os":"linux","architecture":"arm64"}')
    image_ids = ["sha256:" + hashlib.sha256(config).hexdigest() for config in configs]
    with tarfile.open(path, "w") as bundle:
        manifest = []
        for index, config in enumerate(configs):
            name = str(index) + ".json"
            member = tarfile.TarInfo(name)
            member.size = len(config)
            bundle.addfile(member, io.BytesIO(config))
            manifest.append({"Config": name, "RepoTags": [f"solver:{index}"]})
        data = json.dumps(manifest).encode()
        member = tarfile.TarInfo("manifest.json")
        member.size = len(data)
        bundle.addfile(member, io.BytesIO(data))
    return image_ids


@pytest.fixture
def archive(tmp_path):
    path = tmp_path / "solver archive.tar"
    image_id = make_archive(path)[0]
    return path, image_id


@pytest.fixture
def bash(monkeypatch, modifiable_config):
    monkeypatch.setattr(type(hf.config), "default_shell", property(lambda self: "bash"))


def docker_provider(archive, tmp_path):
    path, _ = archive
    provider = DockerProvisioner(
        hf,
        "solver",
        {},
        {
            "archive": {"source": str(path)},
            "platform": "linux/amd64",
            "executable": "solver",
            "verify_args": ["--help"],
            "engine": "/custom/docker",
            "run_args": ["--read-only"],
        },
    )
    provider.prepare(str(tmp_path / "catalogue.yaml"), {})
    return provider


@pytest.fixture
def docker_runtime(monkeypatch, archive):
    _, image_id = archive
    calls = []
    state = {"loaded": False}

    def call(command, *, check=True):
        calls.append(command)
        if "version" in command:
            return CompletedProcess(command, 0, '{"Version":"test"}', "")
        if "load" in command:
            state["loaded"] = True
        if "inspect" in command:
            if not state["loaded"]:
                return CompletedProcess(command, 1, "", "No such image")
            return CompletedProcess(
                command,
                0,
                json.dumps(
                    {
                        "Id": image_id,
                        "Os": "linux",
                        "Architecture": "amd64",
                        "RepoDigests": [],
                    }
                ),
                "",
            )
        return CompletedProcess(command, 0, "ready", "")

    monkeypatch.setattr(docker, "_call", call)
    monkeypatch.setattr(docker.shutil, "which", lambda name: name)
    return calls


def test_archive_loads_and_runs_by_config_id_without_registry_pull(
    archive, tmp_path, docker_runtime
):
    provider = docker_provider(archive, tmp_path)
    status, report = provider.provision_image()
    assert status == "created"
    assert report["image_id"] == archive[1]
    assert report["archive_sha256"] == hashlib.sha256(archive[0].read_bytes()).hexdigest()
    assert all(call[0] == "/custom/docker" for call in docker_runtime)
    assert any("load" in call for call in docker_runtime)
    assert not any("pull" in call[1:3] for call in docker_runtime)
    assert docker_runtime[-1][-2:] == [archive[1], "--help"]
    archive[0].unlink()
    provider.provision_image(allow_pull=False)
    assert sum("load" in call for call in docker_runtime) == 1


def test_archive_check_cannot_load_a_missing_image(archive, tmp_path, docker_runtime):
    provider = docker_provider(archive, tmp_path)
    with pytest.raises(RuntimeError, match="unavailable"):
        provider.provision_image(allow_pull=False)
    assert not any("load" in call for call in docker_runtime)


def test_changed_archive_is_rejected_before_load(archive, tmp_path, docker_runtime):
    provider = docker_provider(archive, tmp_path)
    archive[0].write_bytes(b"changed")
    with pytest.raises(ProvisioningError, match="changed after planning"):
        provider.provision_image()
    assert not any("load" in call for call in docker_runtime)


def test_multi_image_archive_requires_selection_and_cannot_build_ambiguous_sif(tmp_path):
    path = tmp_path / "multiple.tar"
    ids = make_archive(path, two_images=True)
    source = str(tmp_path / "catalogue.yaml")
    with pytest.raises(ValueError, match="exactly one"):
        pin_docker_archive({"source": str(path)}, source)
    pinned = pin_docker_archive({"source": str(path), "image": "solver:1"}, source)
    assert pinned["image_id"] == ids[1]
    with pytest.raises(ValueError, match="one image"):
        pin_docker_archive(
            {"source": str(path), "image": "solver:1"}, source, single_image=True
        )


def test_conflicting_sources_bad_checksum_and_mutable_registry_tag_fail(
    archive, tmp_path
):
    with pytest.raises(ValueError, match="either"):
        DockerProvisioner(
            hf,
            "solver",
            {},
            {"image": "solver:latest", "archive": {"source": str(archive[0])}},
        ).prepare(str(tmp_path), {})
    with pytest.raises(ValueError, match="immutable"):
        DockerProvisioner(hf, "solver", {}, {"image": "solver:latest"}).prepare(
            str(tmp_path), {}
        )
    with pytest.raises(ValueError, match="checksum"):
        pin_docker_archive({"source": str(archive[0]), "sha256": "0" * 64}, str(tmp_path))


@pytest.fixture
def sif_runtime(monkeypatch, bash):
    calls = []

    def run(self, command, directory):
        args = shlex.split(command)
        calls.append(args)
        if "build" in args:
            Path(args[-2]).write_bytes(b"built SIF")
        return "ready"

    monkeypatch.setattr(SingularityProvisioner, "_check_host", lambda self: None)
    monkeypatch.setattr(SingularityProvisioner, "_run", run)
    return calls


def sif_provider(tmp_path, source):
    provider = SingularityProvisioner(
        hf,
        "solver",
        {},
        {
            **source,
            "engine": "/custom/singularity",
            "platform": "linux/amd64",
            "executable": "solver",
            "verify_args": ["--help"],
        },
    )
    provider.prepare(str(tmp_path / "catalogue.yaml"), {})
    return provider


def test_existing_sif_is_copied_checked_and_reusable_without_original(
    tmp_path, sif_runtime
):
    original = tmp_path / "original.sif"
    original.write_bytes(b"source SIF")
    provider = sif_provider(tmp_path, {"sif": {"source": str(original)}})
    prefix = tmp_path / "managed"
    plan = SimpleNamespace(prefix=prefix, fingerprint="test")
    environment = provider.get_environment(prefix)
    result = provider.install(plan, environment, reuse_definition=False)
    assert result.verified and result.status == "created"
    assert (prefix / "image.sif").read_bytes() == original.read_bytes()
    assert not any("build" in call or "pull" in call for call in sif_runtime)
    assert all(call[0] == "/custom/singularity" for call in sif_runtime)
    original.unlink()
    assert provider.install(plan, environment, reuse_definition=True).status == "reused"
    environment.provisioning = {
        "installation": {"prefix": str(prefix), "fingerprint": "test"}
    }
    provider.check(environment)
    (prefix / "image.sif").write_bytes(b"tampered")
    with pytest.raises(ProvisioningError, match="SHA-256"):
        provider.check(environment)


def test_existing_sif_relative_to_packaged_catalogue_uses_cwd_and_splits_run_args(
    tmp_path, monkeypatch
):
    (tmp_path / "solver.sif").write_bytes(b"source SIF")
    monkeypatch.chdir(tmp_path)
    definition = {
        "sif": {"source": "solver.sif"},
        "platform": "linux/amd64",
        "executable": "solver",
        "verify_args": ["--help"],
        "run_args": "--bind '/scratch dir' --nv",
    }
    provider = SingularityProvisioner(hf, "solver", {}, dict(definition))
    provider.prepare("builtin://catalogue.yaml", {})
    assert provider.definition["sif"]["source"] == str(tmp_path / "solver.sif")
    assert provider.get_run_arguments()[-3:] == ["--bind", "/scratch dir", "--nv"]
    with pytest.raises(ValueError, match="remote catalogue"):
        SingularityProvisioner(hf, "solver", {}, dict(definition)).prepare(
            "https://example.org/catalogue.yaml", {}
        )


@pytest.mark.parametrize(
    "method, engine",
    [("apptainer-sif", "apptainer"), ("singularity-sif", "singularity")],
)
def test_sif_only_methods_use_their_engine_and_reject_other_sources(
    method, engine, tmp_path, bash
):
    (tmp_path / "solver.sif").write_bytes(b"source SIF")
    definition = {
        "platform": "linux/amd64",
        "executable": "solver",
        "verify_args": ["--help"],
    }
    provider_class = implementation_class(hf, method, definition)
    provider = provider_class(
        hf, "solver", {}, {**definition, "sif": {"source": "solver.sif"}}
    )
    provider.prepare(str(tmp_path / "catalogue.yaml"), {})
    assert provider.get_command(tmp_path / "image.sif").startswith(engine + " run ")
    assert provider.get_environment(tmp_path).setup_label == method
    image = "docker://solver@sha256:" + "0" * 64
    with pytest.raises(ValueError, match="requires a sif source only"):
        provider_class(hf, "solver", {}, {**definition, "image": image}).prepare(
            str(tmp_path / "catalogue.yaml"), {}
        )



def test_in_place_sif_is_used_where_it_is_and_is_external(tmp_path, sif_runtime):
    original = tmp_path / "original.sif"
    original.write_bytes(b"source SIF")
    provider = sif_provider(
        tmp_path, {"sif": {"source": "original.sif"}, "in_place": True}
    )
    assert "sha256" not in provider.definition["sif"]
    assert not provider.is_managed
    prefix = tmp_path / "managed"
    environment = provider.get_environment(prefix)
    result = provider.install(
        SimpleNamespace(prefix=prefix, fingerprint="test"),
        environment,
        reuse_definition=False,
    )
    assert result.verified and result.status == "in-place"
    assert not prefix.exists()
    assert shlex.quote(str(original)) in str(
        environment.executables[0].instances[0].command
    )
    environment.provisioning = {
        "installation": {"prefix": str(prefix), "fingerprint": "test"}
    }
    provider.check(environment)
    original.unlink()
    with pytest.raises(ProvisioningError, match="original.sif"):
        provider.check(environment)


@pytest.mark.parametrize(
    "source, match",
    [
        ({"sif": {"source": "x.sif", "sha256": "0" * 64}}, "sha256"),
        ({"image": "docker://solver@sha256:" + "0" * 64}, "sif"),
    ],
)
def test_in_place_requires_an_unpinned_sif_source(tmp_path, bash, source, match):
    (tmp_path / "x.sif").write_bytes(b"source SIF")
    with pytest.raises(ValueError, match=match):
        sif_provider(tmp_path, {**source, "in_place": True})


def test_archive_sif_build_is_local_and_checksum_pinned(archive, tmp_path, sif_runtime):
    provider = sif_provider(tmp_path, {"archive": {"source": str(archive[0])}})
    prefix = tmp_path / "managed"
    result = provider.install(
        SimpleNamespace(prefix=prefix, fingerprint="test"),
        provider.get_environment(prefix),
        reuse_definition=False,
    )
    assert result.verified
    assert sif_runtime[0] == [
        "/custom/singularity",
        "build",
        "--arch",
        "amd64",
        str(Path(sif_runtime[0][-2])),
        "docker-archive:" + str(archive[0]),
    ]
    assert not any("pull" in call for call in sif_runtime)


def test_failed_sif_check_does_not_publish_prefix(tmp_path, sif_runtime, monkeypatch):
    original = tmp_path / "original.sif"
    original.write_bytes(b"source SIF")
    provider = sif_provider(tmp_path, {"sif": {"source": str(original)}})
    prefix = tmp_path / "managed"
    monkeypatch.setattr(
        provider, "_verify", Mock(side_effect=ProvisioningError("not ready"))
    )
    with pytest.raises(ProvisioningError, match="not ready"):
        provider.install(
            SimpleNamespace(prefix=prefix, fingerprint="test"),
            provider.get_environment(prefix),
            reuse_definition=False,
        )
    assert not prefix.exists()


def test_loaded_archive_must_match_the_expected_config_id(
    archive, tmp_path, docker_runtime, monkeypatch
):
    provider = docker_provider(archive, tmp_path)
    original = docker._call

    def wrong_id(command, *, check=True):
        result = original(command, check=check)
        if "inspect" in command and result.returncode == 0:
            content = json.loads(result.stdout)
            content["Id"] = "sha256:" + "0" * 64
            result.stdout = json.dumps(content)
        return result

    monkeypatch.setattr(docker, "_call", wrong_id)
    with pytest.raises(RuntimeError, match="ID does not match"):
        provider.provision_image()
    assert not any("run" in command for command in docker_runtime)


def test_archive_changed_during_sif_build_is_not_published(
    archive, tmp_path, sif_runtime, monkeypatch
):
    provider = sif_provider(tmp_path, {"archive": {"source": str(archive[0])}})
    prefix = tmp_path / "managed"
    original = provider._run

    def mutate(command, directory):
        result = original(command, directory)
        if "build" in shlex.split(command):
            archive[0].write_bytes(b"changed during build")
        return result

    monkeypatch.setattr(provider, "_run", mutate)
    with pytest.raises(ProvisioningError, match="changed after planning"):
        provider.install(
            SimpleNamespace(prefix=prefix, fingerprint="test"),
            provider.get_environment(prefix),
            reuse_definition=False,
        )
    assert not prefix.exists()


@pytest.mark.parametrize("method", ["docker", "singularity"])
def test_local_sources_round_trip_through_planning_registration_and_submission_checks(
    method,
    archive,
    tmp_path,
    docker_runtime,
    sif_runtime,
):
    from hpcflow.sdk.environments import plan_environments, apply_plan
    from hpcflow.sdk.environments.checks import check_environment
    from hpcflow.sdk.core.utils import write_YAML_file

    original = tmp_path / "original.sif"
    original.write_bytes(b"source SIF")
    source = (
        {"archive": {"source": str(archive[0])}}
        if method == "docker"
        else {"sif": {"source": str(original)}}
    )
    name = "local_" + method + "_solver_env"
    catalogue = tmp_path / "catalogue.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {
                name: {
                    "prefer": [method],
                    "implementations": {
                        method: {
                            **source,
                            "platform": "linux/amd64",
                            "executable": "solver",
                            "verify_args": ["--help"],
                        }
                    },
                }
            },
        },
        catalogue,
    )
    try:
        plan = plan_environments(hf, catalogue, root=tmp_path / "managed")[0]
        result = apply_plan(hf, plan)
        assert result["verified"]
        environment = hf.envs.get(name=name)
        definition = environment.provisioning["installation"]["definition"]
        key = "archive" if method == "docker" else "sif"
        assert len(definition[key]["sha256"]) == 64
        if method == "docker":
            assert definition["image"] == archive[1]
        archive[0].unlink()
        original.unlink()
        assert check_environment(hf, environment)["status"] == "passed"
    finally:
        hf._environments = None


def test_in_place_provisioning_records_an_external_environment(
    tmp_path, sif_runtime, docker_runtime, archive
):
    from hpcflow.sdk.environments import (
        apply_plan,
        environment_status,
        plan_environments,
    )
    from hpcflow.sdk.environments.provisioners.base import ProvisioningError
    from hpcflow.sdk.core.utils import write_YAML_file

    (tmp_path / "solver.sif").write_bytes(b"source SIF")
    catalogue = tmp_path / "catalogue.yaml"
    common = {
        "platform": "linux/amd64",
        "executable": "solver",
        "verify_args": ["--help"],
    }
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {
                "in_place_solver_env": {
                    "implementations": {
                        "singularity": {"sif": {"source": "solver.sif"}, **common}
                    },
                },
                "in_place_docker_env": {
                    "implementations": {
                        "docker": {"archive": {"source": str(archive[0])}, **common}
                    },
                },
            },
        },
        catalogue,
    )
    root = tmp_path / "managed"
    with pytest.raises(ProvisioningError, match="--in-place"):
        plan_environments(
            hf, catalogue, names=["in_place_docker_env"], root=root, in_place=True
        )
    try:
        (plan,) = plan_environments(
            hf, catalogue, names=["in_place_solver_env"], root=root, in_place=True
        )
        assert plan.summary()["managed"] is False
        assert apply_plan(hf, plan)["verified"]
        environment = hf.envs.get(name="in_place_solver_env")
        assert environment.provisioning_managed is False
        (status,) = [
            item
            for item in environment_status(hf)
            if item["environment"] == "in_place_solver_env"
        ]
        assert status["status"] == "external"
        assert status["installed_versions"] is None
    finally:
        hf._environments = None
