"""Provisioning tests use local manifests; installers and downloads are isolated."""

from contextlib import nullcontext
from collections.abc import Mapping
import hashlib
from io import BytesIO, StringIO
import json
import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.request import Request
from zipfile import ZipFile

from click.testing import CliRunner
import pytest
from rich.console import Console

from hpcflow.app import app as hf
from hpcflow.sdk.cli import _make_env_CLI, _make_site_setup_CLI, _make_workflow_CLI
from hpcflow.sdk.core.utils import read_YAML_file, write_YAML_file
from hpcflow.sdk import environments as provision
from hpcflow.sdk.environment_checks import PythonEnvironmentCheckError
from hpcflow.sdk.environments import checks as environment_checks
from hpcflow.sdk.environments.provisioners import uv
from hpcflow.sdk.environments.provisioners import micromamba
from hpcflow.sdk.environments.provisioners.base import validation_failures_as_warnings
from hpcflow.sdk.core.object_list import ObjectListMultipleMatchError
from hpcflow.sdk.monitoring.environment_versions import (
    EnvironmentVersionObservation,
    _lock_requirements,
    _print_distributions,
    _summary_table,
    compare_provisioning,
)
from hpcflow.sdk.submission import environment_versions
from hpcflow.sdk.utils.envs import get_env_py_exe, get_python_executables


@pytest.fixture(autouse=True)
def isolated_environments(modifiable_config, monkeypatch, tmp_path):
    monkeypatch.setattr(hf, "_user_data_dir", tmp_path / "app-data")
    hf._load_template_components("environments")
    yield
    hf._environments = None


@pytest.fixture
def manifest(tmp_path):
    (tmp_path / "python.txt").write_text(
        "demo==1.0 --hash=sha256:abc\n", encoding="utf-8"
    )
    data = {
        "schema_version": 1,
        "environments": {
            "provision_test_env": {
                "specifiers": {"site": "test"},
                "implementations": {
                    "uv": {
                        "python": "3.12",
                        "requirements": "python.txt",
                        "check_imports": ["json"],
                    },
                    "import": {"source": "recipes.yaml"},
                },
            }
        },
    }
    write_YAML_file(
        [
            {
                "name": "provision_test_env",
                "specifiers": {"site": "test"},
                "setup": "echo site",
            }
        ],
        tmp_path / "recipes.yaml",
    )
    path = tmp_path / "environments.yaml"
    write_YAML_file(data, path)
    return path


@pytest.fixture
def installation(monkeypatch, modifiable_config):
    installer = Mock()

    def install(self, command, root):
        if "venv" in command:
            Path(command[-1]).mkdir()
        installer(command)

    original_materialise = provision.applications.materialise

    def materialise(package, root):
        if package.wheel is not None:
            return original_materialise(package, root)
        path = root / (package.package + ".whl")
        return path, {
            "package": package.package,
            "version": package.version,
            "sha256": "a" * 64,
            "filename": path.name,
            "source": "test",
        }

    monkeypatch.setattr(provision.applications, "materialise", materialise)
    monkeypatch.setattr(uv.UVProvisioner, "run", install)
    monkeypatch.setattr(uv, "ensure_uv", Mock(return_value=Path("uv")))
    probe = Mock()
    monkeypatch.setattr(uv, "check_python_environment", probe)
    return installer, probe


def test_plan_is_stable_and_dry_run_has_no_writes(manifest, tmp_path, modifiable_config):
    root = tmp_path / "managed"
    before = hf.config.config_file_contents
    first = hf.provision_environments(manifest, dry_run=True, root=root)
    assert first == hf.provision_environments(manifest, dry_run=True, root=root)
    assert first[0]["method"] == "uv"
    assert not root.exists()
    assert hf.config.config_file_contents == before
    (tmp_path / "python.txt").write_text("changed==2\n", encoding="utf-8")
    assert (
        first[0]["fingerprint"]
        != hf.provision_environments(manifest, dry_run=True, root=root)[0]["fingerprint"]
    )


@pytest.mark.parametrize(
    ("system", "reported", "compatible"),
    [
        ("Linux", "glibc 2.9", False),
        ("Linux", "glibc 2.28", True),
        ("Linux", "glibc 2.39", True),
        ("Linux", None, False),
        ("Linux", "musl 1.2", False),
        ("Windows", None, True),
        ("Darwin", None, True),
    ],
)
def test_uv_glibc_preflight(
    manifest, tmp_path, monkeypatch, system, reported, compatible
):
    root = tmp_path / "managed"
    monkeypatch.setattr(uv.platform, "system", lambda: system)
    probe = Mock(return_value=reported)
    monkeypatch.setattr(uv.os, "confstr", probe, raising=False)
    previous = hf.provision_environments(manifest, root=root, dry_run=True)[0]
    probe.assert_not_called()

    data = read_YAML_file(manifest)
    data["environments"]["provision_test_env"]["implementations"]["uv"][
        "min_glibc"
    ] = "2.28"
    write_YAML_file(data, manifest)
    if compatible:
        plan = hf.provision_environments(manifest, root=root, dry_run=True)[0]
        assert plan["fingerprint"] == previous["fingerprint"]
    else:
        with pytest.raises(provision.ProvisioningError, match=r"glibc 2\.28.*getconf"):
            hf.provision_environments(manifest, root=root)
    if system == "Linux":
        probe.assert_called_once_with("CS_GNU_LIBC_VERSION")
    else:
        probe.assert_not_called()
    assert not root.exists()


def test_preferences_and_explicit_selection(manifest, modifiable_config):
    assert (
        provision.plan_environments(hf, manifest, prefer=["conda", "import", "uv"])[
            0
        ].method
        == "import"
    )
    assert (
        provision.plan_environments(hf, manifest, method="uv", prefer=["import"])[
            0
        ].method
        == "uv"
    )
    with pytest.raises(provision.ProvisioningError, match="No supported implementation"):
        provision.plan_environments(hf, manifest, method="conda")
    with pytest.raises(provision.ProvisioningError, match="Unknown provisioning"):
        provision.plan_environments(hf, manifest, names=["missing"])


@pytest.mark.parametrize(
    "reference", ["../escape", "C:/escape", "/escape", "https://other/escape"]
)
def test_references_stay_with_the_manifest(reference):
    with pytest.raises(provision.ProvisioningError, match="relative paths"):
        provision.relative_source("https://site/profiles/site.yaml", reference)


def test_remote_relative_paths():
    assert (
        provision.relative_source("https://site/profiles/site.yaml", "envs/python.yaml")
        == "https://site/profiles/envs/python.yaml"
    )


def test_create_verify_register_then_reuse(manifest, tmp_path, installation):
    installer, probe = installation
    root = tmp_path / "managed"
    first = hf.provision_environments(manifest, root=root)
    assert first[0]["status"] == "created"
    assert first[0]["verified"] is True
    assert installer.call_count == 4
    assert any("--require-hashes" in call.args[0] for call in installer.call_args_list)
    assert probe.call_args.kwargs["environment"].name == "provision_test_env"
    environment = hf.envs.get(name="provision_test_env", site="test")
    assert "python" in environment.executables[0].instances[0].command
    sources = list(hf.config.environment_sources)
    assert any(Path(source).name == "provisioned_envs.yaml" for source in sources)
    second = hf.provision_environments(manifest, root=root)
    assert second[0]["status"] == "reused"
    assert installer.call_count == 5
    assert probe.call_count == 2
    assert hf.config.environment_sources == sources
    assert len([env for env in hf.envs if env.name == "provision_test_env"]) == 1


def test_method_specifier_keeps_provisioned_methods_side_by_side(
    manifest, installation, tmp_path
):
    name = "provision_test_env"
    data = read_YAML_file(manifest)
    del data["environments"][name]["specifiers"]
    write_YAML_file(data, manifest)
    recipes = read_YAML_file(tmp_path / "recipes.yaml")
    del recipes[0]["specifiers"]
    write_YAML_file(recipes, tmp_path / "recipes.yaml")
    root = tmp_path / "managed"
    options = {"names": [name], "root": root}
    untagged = hf.provision_environments(manifest, **options)[0]
    assert untagged["specifiers"] == {}

    cli, _ = _make_env_CLI(hf)
    args = [
        "provision",
        name,
        "--source",
        str(manifest),
        "--root",
        str(root),
        "--with-method-specifier",
        "--json",
    ]
    runner = CliRunner()
    dry_run = runner.invoke(cli, [*args, "--dry-run"])
    assert dry_run.exit_code == 0, dry_run.output
    planned = json.loads(dry_run.stdout)[0]
    assert planned["specifiers"] == {"method": "uv"}
    assert planned["fingerprint"] == untagged["fingerprint"]

    for method in ("uv", "import"):
        result = runner.invoke(cli, [*args, "--method", method])
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)[0]["specifiers"] == {"method": method}
        assert hf.envs.get(name=name, method=method).specifiers == {"method": method}

    with pytest.raises(ObjectListMultipleMatchError):
        hf.envs.get(name=name)

    # Reapplying an untagged definition must replace only the exact registration.
    hf.provision_environments(manifest, **options)
    assert sorted(
        env.specifiers.get("method", "") for env in hf.envs.get_all(name=name)
    ) == ["", "import", "uv"]


def test_method_specifier_cannot_override_catalogue_value(manifest):
    data = read_YAML_file(manifest)
    data["environments"]["provision_test_env"]["specifiers"]["method"] = "custom"
    write_YAML_file(data, manifest)
    with pytest.raises(provision.ProvisioningError, match="already declares method="):
        hf.provision_environments(manifest, with_method_specifier=True, dry_run=True)


@pytest.mark.parametrize("with_method_specifier", [False, True])
def test_environment_status_reports_stale_versions_and_refresh_command(
    manifest, tmp_path, installation, with_method_specifier
):
    from hpcflow import __version__ as engine_version
    from hpcflow.sdk.environment_checks import PythonEnvironmentCheck

    _, probe = installation
    probe.return_value = PythonEnvironmentCheck(
        environment="provision_test_env",
        source=None,
        shell="powershell",
        python_executable="python",
        python_version="3.12.12",
        application_version=hf.version,
        application_path="matflow.py",
        hpcflow_version=engine_version,
        imports=("json",),
    )
    selection = tmp_path / "selection.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": manifest.name,
            "environments": {"provision_test_env": {"specifiers": {"site": "test"}}},
        },
        selection,
    )
    hf.provision_environments(
        selection,
        root=tmp_path / "managed",
        with_method_specifier=with_method_specifier,
    )
    environment = hf.envs.get(name="provision_test_env", site="test")
    current = provision.environment_status(hf)
    assert current[0]["status"] == "current"
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(cli, ["status"])
    assert result.exit_code == 0, result.output
    specifiers = "method=uv, site=test" if with_method_specifier else "site=test"
    assert result.output.startswith(
        f"current: provision_test_env [{specifiers}] (hpcflow {hf.version}; "
        f"hpcflow {engine_version})"
    )

    environment.provisioning["verification"]["application_version"] = "0.0.0"
    stale = provision.environment_status(hf)[0]
    assert stale["status"] == "stale"
    assert stale["reprovision_command"].startswith("& 'hpcflow' 'env' 'provision'")
    assert str(selection) in stale["reprovision_command"]
    assert all(
        value in stale["reprovision_command"] for value in ("--specifier", "site", "test")
    )
    assert "--replace" in stale["reprovision_command"]
    command = stale["reprovision_command"]
    assert "'--method' 'uv'" in command
    assert (
        "'--method' 'uv' '--with-method-specifier'" in command
    ) == with_method_specifier
    result = CliRunner().invoke(cli, ["status"])
    assert f"(hpcflow 0.0.0 -> {hf.version};" in result.output
    result = CliRunner().invoke(cli, ["status", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)[0]["status"] == "stale"


def test_env_list_show_and_info_display_provisioned_environment(
    manifest, tmp_path, installation, monkeypatch
):
    record = hf.provision_environments(manifest, root=tmp_path / "managed")[0]
    source = hf.config.config_directory / "provisioned_envs.yaml"
    monkeypatch.setenv("COLUMNS", "320")
    cli, _ = _make_env_CLI(hf)
    runner = CliRunner()
    selection = ["--name", record["name"], "--specifier", "site", "test"]

    listed = runner.invoke(cli, ["list"])
    assert listed.exit_code == 0, listed.output
    assert re.search(rf"uv\s+yes\s+{record['fingerprint']}", listed.output)
    assert "Source" not in listed.output
    assert source.name not in listed.output

    with_source = runner.invoke(cli, ["list", "--show-source"])
    assert with_source.exit_code == 0, with_source.output
    assert "Source" in with_source.output
    assert str(source) in with_source.output
    assert "<builtin>" in with_source.output

    shown = runner.invoke(cli, ["show", *selection])
    assert shown.exit_code == 0, shown.output
    assert re.search(rf"fingerprint\s+{record['fingerprint']}", shown.output)
    assert str(source) in shown.output
    assert "env provision --replace" in shown.output

    info = runner.invoke(cli, ["info", "source_file", *selection])
    assert info.exit_code == 0, info.output
    assert info.output.strip() == str(source)


def test_site_metadata_and_provisioning_method_selector(manifest: Path) -> None:
    recipe = manifest.with_name("recipes.yaml")
    write_YAML_file(
        [{"name": "solver", "specifiers": {"version": "1"}, "setup": "echo solver"}],
        recipe,
    )
    selection = manifest.with_name("selection.yaml")
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": manifest.name,
            "environments": {
                "solver": {
                    "site": "test-cluster",
                    "specifiers": {"version": "1"},
                    "implementations": {"import": {"source": recipe.name}},
                }
            },
        },
        selection,
    )
    hf.provision_environments(selection, method="import")
    environment = hf.envs.get(name="solver", version="1")
    assert environment.specifiers == {"version": "1"}
    assert environment.site == "test-cluster"

    cli, _ = _make_env_CLI(hf)
    runner = CliRunner()
    list_args = ["list", "--method", "import"]
    listed = runner.invoke(cli, list_args, env={"COLUMNS": "160"})
    assert listed.exit_code == 0, listed.output
    assert "Label" not in listed.output
    assert "null_env" not in listed.output
    assert re.search(r"\bsolver\s+version: 1\s+import\b", listed.output)
    assert "Site" not in listed.output
    assert "test-cluster" not in listed.output

    with_site = runner.invoke(cli, [*list_args, "--show-site"], env={"COLUMNS": "160"})
    assert with_site.exit_code == 0, with_site.output
    assert "Site" in with_site.output
    assert re.search(
        r"\bsolver\s+version: 1\s+import\s+no\s+\S+\s+test-cluster\b", with_site.output
    )

    info = runner.invoke(cli, ["info", "site", "--method", "import"])
    assert info.exit_code == 0, info.output
    assert info.output.strip() == "test-cluster"


def test_env_remove_all_confirms_and_clears_only_local_definitions(
    manifest, tmp_path, tmp_path_factory, installation
):
    record = hf.provision_environments(manifest, root=tmp_path / "managed")[0]
    provisioned = hf.config.config_directory / "provisioned_envs.yaml"
    configured = hf.add_env("local_env")
    shared = tmp_path_factory.mktemp("shared-envs") / "environments.yaml"
    write_YAML_file([{"name": "local_env"}], shared)
    hf.config.append("environment_sources", str(shared))
    originals = {path: path.read_bytes() for path in (provisioned, configured, shared)}

    cli, _ = _make_env_CLI(hf)
    runner = CliRunner()
    declined = runner.invoke(cli, ["remove", "--all"], input="\n")
    assert declined.exit_code == 1, declined.output
    assert "Remove all definitions from these files?" in declined.output
    assert configured.name in declined.output
    assert provisioned.name in declined.output
    assert str(shared) not in declined.output
    assert all(path.read_bytes() == data for path, data in originals.items())

    confirmed = runner.invoke(cli, ["remove", "--all"], input="y\n")
    assert confirmed.exit_code == 0, confirmed.output
    assert read_YAML_file(configured) == []
    assert read_YAML_file(provisioned) == []
    assert shared.read_bytes() == originals[shared]
    assert hf.envs.get(name="local_env").source_file == shared
    assert hf.envs.get(name="null_env").source_file == "<builtin>"
    assert Path(record["prefix"]).is_dir()

    empty = runner.invoke(cli, ["remove", "--all"])
    assert empty.exit_code == 0, empty.output
    assert "No local environment definitions to remove." in empty.output


@pytest.mark.parametrize(
    "selector",
    [["0"], ["--name", "local_env"], ["--label", "local"], ["-s", "site", "test"]],
)
def test_env_remove_all_cannot_be_combined_with_selectors(selector: list[str]) -> None:
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(cli, ["remove", "--all", *selector], input="y\n")
    assert result.exit_code == 2, result.output
    assert "--all cannot be combined" in result.output


def test_clean_installations_dry_run_and_apply_preserve_references_and_unknown_dirs(
    manifest, tmp_path, installation
):
    root = tmp_path / "managed"
    first = hf.provision_environments(manifest, root=root)[0]
    (tmp_path / "python.txt").write_text(
        "demo==2.0 --hash=sha256:def\n", encoding="utf-8"
    )
    second = hf.provision_environments(manifest, root=root, replace=True)[0]
    old_prefix = Path(first["prefix"])
    active_prefix = Path(second["prefix"])
    unknown_prefix = root / "envs" / "user-data"
    unknown_prefix.mkdir()

    cli, _ = _make_env_CLI(hf)
    runner = CliRunner()
    result = runner.invoke(cli, ["clean", "--root", str(root)])
    assert result.exit_code == 0, result.output
    assert f"Would remove:\n  {old_prefix}\n" in result.output
    assert "--apply" in result.output
    result = runner.invoke(cli, ["clean", "--root", str(root), "--json"])
    assert result.exit_code == 0, result.output
    preview = json.loads(result.output)
    assert preview["mode"] == "preview"
    assert preview["would_remove"] == [str(old_prefix)]
    assert preview["retained"] == [str(active_prefix)]
    assert old_prefix.is_dir()
    assert unknown_prefix.is_dir()

    result = runner.invoke(cli, ["clean", "--root", str(root), "--apply", "--json"])
    assert result.exit_code == 0, result.output
    applied = json.loads(result.output)
    assert applied["mode"] == "applied"
    assert applied["removed"] == [str(old_prefix)]
    assert applied["retained"] == [str(active_prefix)]
    assert not old_prefix.exists()
    assert active_prefix.is_dir()
    assert unknown_prefix.is_dir()


@pytest.mark.parametrize("failure", ["install", "verify"])
def test_failure_cleans_new_prefix_without_registering(
    manifest, tmp_path, installation, monkeypatch, failure
):
    installer, probe = installation
    if failure == "verify":
        probe.side_effect = RuntimeError("probe failed")
    else:
        installer.side_effect = RuntimeError("installation failed")
    root = tmp_path / "managed"
    plan = provision.plan_environments(hf, manifest, root=root)[0]
    with pytest.raises(RuntimeError, match="failed"):
        provision.apply_plan(hf, plan)
    assert plan.prefix is not None and not plan.prefix.exists()
    assert not any(env.name == "provision_test_env" for env in hf.envs)
    assert not list((root / "locks").glob("*.lock"))


def test_provisioned_python_script_matches_multicore_submission(
    manifest: Path, tmp_path: Path, installation: tuple[Mock, Mock]
) -> None:
    hf.provision_environments(manifest, root=tmp_path / "managed")
    task = hf.Task(
        schema=hf.TaskSchema(
            objective="multicore_python",
            actions=[
                hf.Action(
                    environments=[hf.ActionEnvironment(environment="provision_test_env")],
                    commands=[hf.Command(command="<<executable:python_script>>")],
                ),
            ],
        ),
    )
    template = hf.WorkflowTemplate(
        name="multicore_python", tasks=[task], resources={"any": {"num_cores": 8}}
    )
    workflow = hf.Workflow.from_template(template, path=tmp_path, store="json")
    submission = workflow.add_submission(record_env_versions=False)
    assert submission is not None
    submission.jobscripts[0]._set_shell_idx(0)
    script_path = submission.jobscripts[0].write_jobscript()
    script = script_path.read_text(encoding="utf-8")
    assert "record-python-environments" not in script
    assert not submission.environment_versions_path.exists()

    executables = hf.envs.get(name="provision_test_env").executables
    python_script = executables.get("python_script")
    (serial,) = python_script.filter_instances(num_cores=1)
    assert python_script.filter_instances(num_cores=8) == [serial]
    assert not executables.get("repl").filter_instances(num_cores=8)


def _write_test_distribution(
    directory: Path, name: str, direct_url: str | None = None
) -> None:
    info = directory / f"{name.replace('-', '_')}-1.0.dist-info"
    info.mkdir(parents=True)
    (info / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: {name}\nVersion: 1.0\n",
        encoding="utf-8",
        newline="\n",
    )
    if direct_url is not None:
        (info / "direct_url.json").write_text(direct_url, encoding="utf-8", newline="\n")


@pytest.mark.parametrize(
    ("shell_name", "shell_executable", "store"),
    (
        [
            ("powershell", "powershell.exe", "zarr"),
            ("powershell", "pwsh.exe", "json"),
        ]
        if os.name == "nt"
        else [("bash", "bash", "zarr"), ("bash", "bash", "json")]
    ),
)
def test_jobscript_records_runtime_python_inventory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    shell_name: str,
    shell_executable: str,
    store: str,
) -> None:
    executable = shutil.which(shell_executable)
    if executable is None:
        pytest.skip(f"{shell_executable} is not installed")
    powershell = shell_name == "powershell"
    specifiers = {"version": "3.1.0"}
    url = "https://user:synthetic-secret@example.invalid/package.git?token=not-a-token"
    for directory, commit in (("base", "a" * 40), ("changed", "b" * 40)):
        _write_test_distribution(
            tmp_path / directory,
            "test-vcs-package",
            json.dumps(
                {
                    "url": url,
                    "vcs_info": {
                        "vcs": "git",
                        "requested_revision": "main",
                        "commit_id": commit,
                    },
                }
            ),
        )
        monkeypatch.setenv(
            f"HPCFLOW_TEST_INVENTORY_{directory.upper()}", str(tmp_path / directory)
        )

    def with_packages(directory: str) -> str:
        variable = f"HPCFLOW_TEST_INVENTORY_{directory.upper()}"
        return (
            f"$env:PYTHONPATH = $env:{variable}"
            if powershell
            else f'export PYTHONPATH="${variable}"'
        )

    noisy_setup = "Write-Output 'setup output'" if powershell else "echo 'setup output'"
    failing_setup = (
        "throw 'test setup failed'"
        if powershell
        else "echo 'test setup failed' >&2; exit 1"
    )
    setups = {
        "working_env": (noisy_setup, with_packages("base")),
        "failing_env": failing_setup,
        "other_env": (noisy_setup, with_packages("base")),
        "changed_env": (noisy_setup, with_packages("changed")),
    }
    for name, setup in setups.items():
        hf.save_env(
            hf.Environment(
                name=name,
                specifiers=specifiers,
                setup=setup,
                executables=get_python_executables(
                    hf, get_env_py_exe("powershell" if powershell else "bash")
                ),
            )
        )
    hf._load_template_components("environments")
    task = hf.Task(
        schema=hf.TaskSchema(
            objective="inventory_capture",
            actions=[
                hf.Action(
                    environments=[hf.ActionEnvironment(environment=name)],
                    commands=[hf.Command(command="<<executable:python_script>>")],
                )
                for name in setups
            ],
        ),
    )
    workflow_root = tmp_path / "workflow files"
    workflow_root.mkdir()
    workflow = hf.Workflow.from_template(
        hf.WorkflowTemplate(
            name="inventory_capture",
            tasks=[task],
            resources={
                "any": {"shell": shell_name, "shell_args": {"executable": executable}}
            },
        ),
        path=workflow_root,
        store=store,
    )
    submission = workflow.add_submission(record_env_versions=True)
    assert submission is not None
    (jobscript,) = submission.jobscripts
    jobscript._set_shell_idx(0)
    script = jobscript.write_jobscript().read_text(encoding="utf-8")
    capture_line = (
        'wkflow_app internal workflow "$WK_PATH_ARG" '
        'record-python-environments "$SUB_IDX" "$JS_IDX"'
    )
    assert [
        line for line in script.splitlines() if "record-python-environments" in line
    ] == [capture_line]
    assert list(submission.environment_versions_path.iterdir()) == []
    shell = jobscript.shell
    functions = shell.JS_FUNCS.format(
        workflow_app_alias=jobscript.workflow_app_alias,
        env_setup="",
        app_invoc=get_env_py_exe("powershell" if powershell else "bash")
        + " -m hpcflow.cli",
        app_caps="HPCFLOW",
        config_dir=hf.config.config_directory,
        config_invoc_key=hf.config.config_key,
    )
    header = (
        "$ErrorActionPreference = 'Stop'\n"
        "$env:HPCFLOW_LOG_PATH = ' '\n"
        "$WK_PATH_ARG = (Get-Location).Path\n"
        "$SUB_IDX = 0\n"
        "$JS_IDX = 0\n"
        if powershell
        else "set -e\nHPCFLOW_LOG_PATH=' '\nWK_PATH_ARG=\"$PWD\"\nSUB_IDX=0\nJS_IDX=0\n"
    )
    launcher = tmp_path / ("test-capture" + shell.JS_EXT)
    launcher.write_text(
        header + functions + capture_line + "\necho 'Continued after capture'\n",
        encoding="utf-8-sig" if powershell else "utf-8",
        newline="\n",
    )
    result = subprocess.run(
        shell.get_command_file_launch_command(str(launcher)),
        cwd=workflow.path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "Continued after capture" in result.stdout
    persisted = hf.Workflow(workflow.path).submissions[0].environment_versions
    observations = {item["name"]: item for item in persisted["jobscripts"][0].values()}
    assert observations.keys() == setups.keys()
    working = observations["working_env"]
    assert working["specifiers"] == specifiers
    assert working["status"] == "captured", working
    fingerprint = working["fingerprint"]
    assert observations["other_env"]["fingerprint"] == fingerprint
    changed = observations["changed_env"]
    assert changed["status"] == "captured", changed
    changed_fingerprint = changed["fingerprint"]
    assert changed_fingerprint != fingerprint
    assert set(persisted["records"]) == {fingerprint, changed_fingerprint}
    for captured, commit in ((fingerprint, "a" * 40), (changed_fingerprint, "b" * 40)):
        inventory = persisted["records"][captured]
        assert inventory["python_version"] == sys.version.split()[0]
        (package,) = (
            item
            for item in inventory["distributions"]
            if item["name"] == "test-vcs-package"
        )
        assert package == {
            "name": "test-vcs-package",
            "version": "1.0",
            "provenance": {"type": "git", "commit_id": commit},
        }
    assert {path.name for path in submission.environment_versions_path.iterdir()} == {
        f"{fingerprint}.json",
        f"{changed_fingerprint}.json",
    }
    failed = observations["failing_env"]
    assert failed["status"] == "unavailable"
    assert "test setup failed" in failed["error"]


def test_runtime_inventory_samples_editable_checkout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    git = shutil.which("git")
    if git is None:
        pytest.skip("Git is not installed")
    checkout = tmp_path / "editable checkout #%"
    checkout.mkdir()

    def run_git(*args: str) -> str:
        return subprocess.check_output(
            [git, "-C", str(checkout), *args], text=True, timeout=10
        ).strip()

    run_git("init", "-q")
    run_git(
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-qm",
        "initial",
        "--allow-empty",
    )
    head = run_git("rev-parse", "HEAD")
    packages = tmp_path / "packages"
    _write_test_distribution(
        packages,
        "test-editable-package",
        json.dumps({"url": checkout.as_uri(), "dir_info": {"editable": True}}),
    )
    _write_test_distribution(packages, "test-plain-package")
    _write_test_distribution(packages, "test-invalid-package", "{invalid json")
    monkeypatch.setenv("PYTHONPATH", str(packages))
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "not the checkout"))
    probe = tmp_path / "probe.py"
    result = tmp_path / "inventory.json"
    probe.write_text(
        environment_versions._PROBE.replace("__APP_DIST__", repr("hpcflow")).replace(
            "__OUTPUT__", repr(str(result))
        ),
        encoding="utf-8",
        newline="\n",
    )

    def capture() -> dict[str, dict[str, object]]:
        subprocess.run(
            [sys.executable, "-S", str(probe)], cwd=tmp_path, check=True, timeout=15
        )
        return {
            item["name"]: item
            for item in json.loads(result.read_text(encoding="utf-8"))["distributions"]
        }

    clean = capture()
    assert clean["test-editable-package"]["provenance"] == {
        "type": "editable",
        "commit_id": head,
        "dirty": False,
    }
    assert "provenance" not in clean["test-plain-package"]
    assert clean["test-invalid-package"]["provenance"] == {
        "type": "unknown",
        "reason": "invalid_direct_url",
    }
    (checkout / "untracked.txt").write_text("changed", encoding="utf-8", newline="\n")
    assert capture()["test-editable-package"]["provenance"] == {
        "type": "editable",
        "commit_id": head,
        "dirty": True,
    }
    monkeypatch.setenv("PATH", str(tmp_path / "no-git"))
    assert capture()["test-editable-package"]["provenance"] == {
        "type": "editable",
        "commit_id": None,
        "dirty": None,
    }


def test_runtime_inventory_timeout_is_recorded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    python = get_env_py_exe("powershell" if os.name == "nt" else "bash")
    hf.save_env(
        hf.Environment(
            name="slow_probe",
            setup=f'{python} -c "import time; time.sleep(30)"',
            executables=get_python_executables(hf, python),
        )
    )
    hf._load_template_components("environments")
    task = hf.Task(
        schema=hf.TaskSchema(
            objective="inventory_timeout",
            actions=[
                hf.Action(
                    environments=[hf.ActionEnvironment(environment="slow_probe")],
                    commands=[hf.Command(command="<<executable:python_script>>")],
                )
            ],
        )
    )
    workflow = hf.Workflow.from_template(
        hf.WorkflowTemplate(name="inventory_timeout", tasks=[task]),
        path=tmp_path,
        store="json",
    )
    submission = workflow.add_submission(record_env_versions=True)
    assert submission is not None
    monkeypatch.setattr(environment_versions, "DEFAULT_PYTHON_CHECK_TIMEOUT", 2)

    workflow._record_python_environments(0, 0)

    persisted = hf.Workflow(workflow.path).submissions[0].environment_versions
    (observation,) = persisted["jobscripts"][0].values()
    assert observation["status"] == "unavailable"
    assert observation["error"] == "Python inventory probe timed out after 2 seconds."
    assert persisted["records"] == {}
    assert list(submission.environment_versions_path.iterdir()) == []


def _recorded_inventory_workflow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    inventory = {
        "python_executable": "/opt/parser/bin/python",
        "python_version": "3.12.1",
        "hpcflow_version": "1.0.0",
        "application_version": "1.0.0",
        "marker_environment": {
            "python_full_version": "3.12.1",
            "python_version": "3.12",
            "sys_platform": sys.platform,
            "platform_system": platform.system(),
        },
        "distributions": [
            {
                "name": "damask-parse",
                "version": "0.2.0",
                "provenance": {"type": "git", "commit_id": "a" * 40},
            },
            {
                "name": "MatFlow",
                "version": "0.6.0",
                "provenance": {"type": "editable", "commit_id": "b" * 40, "dirty": True},
            },
            {"name": "hpcflow", "version": "1.0.0"},
            {"name": "numpy", "version": "2.0.0"},
            {"name": "extra-package", "version": "9.0.0"},
        ],
    }

    def probe(jobscript, environment, command):
        if environment.name == "broken_env":
            raise environment_versions._InventoryProbeError("setup failed")
        return inventory

    monkeypatch.setattr(environment_versions, "_probe", probe)
    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    for name in ("parser_env", "broken_env"):
        provisioning_record = (
            {
                "installation": {
                    "method": "uv",
                    "requirements_lock": (
                        "damask-parse==0.2.0 --hash=sha256:abc\n"
                        "numpy==2.1.0; python_version >= '3.12' "
                        "--hash=sha256:def\n"
                        "missing-lib==1.0 --hash=sha256:ghi\n"
                        "future-only==1.0; python_version < '3.12' "
                        "--hash=sha256:jkl\n"
                    ),
                    "application_packages": [
                        {"package": "hpcflow", "version": "1.0.0", "source": "pypi"}
                    ],
                    "editable_sources": [
                        {
                            "package": "MatFlow",
                            "path": str(tmp_path / "matflow"),
                            "revision": "c" * 40,
                            "dirty": False,
                        }
                    ],
                }
            }
            if name == "parser_env"
            else None
        )
        hf.save_env(
            hf.Environment(
                name=name,
                executables=get_python_executables(hf, "python"),
                provisioning=provisioning_record,
            )
        )
    hf._load_template_components("environments")
    task = hf.Task(
        schema=hf.TaskSchema(
            objective="inventory_listing",
            actions=[
                hf.Action(
                    environments=[hf.ActionEnvironment(environment=name)],
                    commands=[hf.Command(command="<<executable:python_script>>")],
                )
                for name in ("parser_env", "broken_env")
            ],
        )
    )
    workflow = hf.Workflow.from_template(
        hf.WorkflowTemplate(name="inventory_listing", tasks=[task]),
        path=tmp_path,
        store="json",
    )
    assert workflow.add_submission(record_env_versions=True) is not None
    workflow._record_python_environments(0, 0)
    return workflow


def _show_env_versions(workflow, *args: str):
    return CliRunner().invoke(
        _make_workflow_CLI(hf),
        [str(workflow.path), "show-env-versions", *args],
        env={"COLUMNS": "200"},
    )


def test_show_env_versions_summarises_and_lists_distributions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow = _recorded_inventory_workflow(tmp_path, monkeypatch)
    parser_run, broken_run = sorted(
        int(i) for i in workflow.submissions[0].jobscripts[0].all_EAR_IDs
    )

    summary = _show_env_versions(workflow)
    assert summary.exit_code == 0, summary.output
    for text in (
        "parser_env",
        "captured",
        "3.12.1",
        "broken_env",
        "unavailable",
        "setup failed",
    ):
        assert text in summary.output

    listed = _show_env_versions(
        workflow, "--run-id", str(parser_run), "-p", "damask*,matflow"
    )
    assert listed.exit_code == 0, listed.output
    assert "git aaaaaaaaaaaa" in listed.output
    assert "editable (bbbbbbbbbbbb, dirty)" in listed.output
    assert "Python 3.12.1 at /opt/parser/bin/python" in listed.output
    assert "numpy" not in listed.output and "broken_env" not in listed.output

    checked = _show_env_versions(
        workflow, "--run-id", str(parser_run), "--check-provisioning", "--dists"
    )
    assert checked.exit_code == 0, checked.output
    for text in (
        "Check",
        "drift",
        "version-mismatch",
        "commit-mismatch",
        "missing",
        "unlocked",
    ):
        assert text in checked.output
    assert "extra-package" in checked.output
    assert "missing-lib" in checked.output

    failed = _show_env_versions(workflow, "--run-id", str(broken_run), "--dists")
    assert failed.exit_code == 0, failed.output
    assert (
        "broken_env: submission 0, jobscript 0 - unavailable: setup failed"
        in failed.output
    )

    # The environment-name suffix is optional, as for other environment commands.
    as_json = _show_env_versions(workflow, "--env", "parser", "--json")
    assert as_json.exit_code == 0, as_json.output
    data = json.loads(as_json.output)
    (observation,) = data["observations"]
    assert observation["name"] == "parser_env"
    assert observation["status"] == "captured"
    assert {
        item["name"]
        for item in data["records"][observation["fingerprint"]]["distributions"]
    } == {"damask-parse", "MatFlow", "hpcflow", "numpy", "extra-package"}

    checked_json = _show_env_versions(
        workflow,
        "--env",
        "parser",
        "--check-provisioning",
        "--json",
    )
    assert checked_json.exit_code == 0, checked_json.output
    (checked_observation,) = json.loads(checked_json.output)["observations"]
    comparison = checked_observation["provisioning_check"]
    assert comparison["status"] == "drift"
    checks = {item["name"]: item["status"] for item in comparison["packages"]}
    assert checks == {
        "damask-parse": "match",
        "extra-package": "unlocked",
        "MatFlow": "commit-mismatch",
        "hpcflow": "match",
        "missing-lib": "missing",
        "numpy": "version-mismatch",
    }

    combined = _show_env_versions(workflow, "--run-id", str(parser_run), "--sub", "0")
    assert combined.exit_code == 2
    assert "cannot be combined" in combined.output


def test_show_env_versions_explains_unrecorded_submissions(tmp_path: Path) -> None:
    hf.save_env(
        hf.Environment(name="plain_env", executables=get_python_executables(hf, "python"))
    )
    hf._load_template_components("environments")
    task = hf.Task(
        schema=hf.TaskSchema(
            objective="inventory_absent",
            actions=[
                hf.Action(
                    environments=[hf.ActionEnvironment(environment="plain_env")],
                    commands=[hf.Command(command="<<executable:python_script>>")],
                )
            ],
        )
    )
    workflow = hf.Workflow.from_template(
        hf.WorkflowTemplate(name="inventory_absent", tasks=[task]),
        path=tmp_path,
        store="json",
    )
    assert workflow.add_submission(record_env_versions=False) is not None
    result = _show_env_versions(workflow)
    assert result.exit_code == 0, result.output
    assert "Submit with --record-env-versions" in result.output


def test_old_inventory_does_not_guess_lock_markers_from_viewing_host() -> None:
    requirements, marker_unknown = _lock_requirements(
        'linux-only==1.0; sys_platform == "linux"\n',
        {"python_version": "3.12.1"},
    )
    assert requirements == {}
    assert marker_unknown is True


def test_partial_provisioning_check_shows_all_reasons() -> None:
    observation = EnvironmentVersionObservation(
        submission=0,
        jobscript=0,
        array=False,
        name="parser",
        specifiers={},
        status="captured",
        captured_at=None,
        fingerprint="a" * 64,
        error=None,
        inventory={
            "distributions": [
                {
                    "name": "hpcflow",
                    "version": "0.5.0",
                    "provenance": {
                        "type": "editable",
                        "commit_id": "b" * 40,
                        "dirty": True,
                    },
                }
            ]
        },
        provisioning={
            "installation": {
                "method": "uv",
                "requirements_lock": (
                    'linux-only==1.0; sys_platform == "linux"\n'
                ),
                "editable_sources": [
                    {"package": "hpcflow", "revision": None, "dirty": True}
                ],
            }
        },
    )

    comparison = compare_provisioning(observation)
    assert comparison["status"] == "partial"
    assert "platform-specific lock entries were not compared" in comparison["detail"]
    assert "hpcflow" in comparison["detail"]
    assert "baseline revision cannot be compared" in comparison["detail"]

    output = StringIO()
    Console(file=output, width=240).print(_summary_table([observation], True))
    assert "platform-specific lock entries were not compared" in output.getvalue()
    assert "baseline revision cannot be compared" in output.getvalue()

    output = StringIO()
    _print_distributions(Console(file=output, width=240), [observation], None, True)
    assert "platform-specific lock entries were not compared" in output.getvalue()
    assert "baseline revision cannot be compared" in output.getvalue()


def test_unknown_prefix_is_never_removed(manifest, tmp_path, installation):
    plan = provision.plan_environments(hf, manifest, root=tmp_path / "managed")[0]
    assert plan.prefix is not None
    plan.prefix.mkdir(parents=True)
    marker = plan.prefix / "keep.txt"
    marker.write_text("user data", encoding="utf-8")
    with pytest.raises(provision.ProvisioningError, match="refusing to overwrite"):
        provision.apply_plan(hf, plan, replace=True)
    assert marker.read_text() == "user data"


def test_import_backend_registers_recipe_without_installer(
    manifest, modifiable_config, monkeypatch
):
    bootstrap = Mock()
    monkeypatch.setattr(uv, "ensure_uv", bootstrap)
    result = hf.provision_environments(manifest, method="import")
    assert result[0]["verified"] is False
    assert hf.envs.get(name="provision_test_env", site="test").setup == ("echo site",)
    hf.provision_environments(manifest, method="import")
    assert len([env for env in hf.envs if env.name == "provision_test_env"]) == 1
    bootstrap.assert_not_called()


def test_import_checks_native_command_at_provisioning_and_preflight(
    manifest: Path, tmp_path: Path
) -> None:
    data = read_YAML_file(manifest)
    definition = data["environments"]["provision_test_env"]["implementations"]["import"]
    marker = tmp_path / "solver version.txt"
    definition["setup"] = [
        "$env:HPCFLOW_TEST_NATIVE = 'ready'"
        if hf.config.default_shell == "powershell"
        else "export HPCFLOW_TEST_NATIVE=ready"
    ]
    command = [
        sys.executable,
        "-c",
        "import os, sys; from pathlib import Path; "
        "assert os.environ['HPCFLOW_TEST_NATIVE'] == 'ready'; "
        "assert Path(sys.argv[1]).is_file(), 'solver version missing'; "
        "assert Path(sys.argv[1]).read_text() == sys.argv[2]; "
        "assert sys.argv[3] == 'literal; $HOME'",
        str(marker),
        "3.1.0",
        "literal; $HOME",
    ]
    definition["check_commands"] = [command]
    write_YAML_file(data, manifest)
    root = tmp_path / "managed"

    hf.provision_environments(manifest, method="import", root=root, dry_run=True)
    assert not root.exists()
    with pytest.raises(provision.ProvisioningError, match="failed .*exit code"):
        hf.provision_environments(manifest, method="import", root=root)
    assert not hf.envs.get_all(name="provision_test_env")

    marker.write_text("3.1.0", encoding="utf-8", newline="\n")
    (result,) = hf.provision_environments(manifest, method="import", root=root)
    assert result["verified"] is True
    saved = hf.envs.get(name="provision_test_env", site="test")
    assert environment_checks.check_environment(hf, saved)["verification"] == {
        "commands": [command]
    }
    marker.unlink()
    with pytest.raises(
        environment_checks.EnvironmentCheckError, match="solver version missing"
    ):
        environment_checks.check_environment(hf, saved)


def test_import_validates_captured_command_output(
    manifest: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = read_YAML_file(manifest)
    definition = data["environments"]["provision_test_env"]["implementations"]["import"]
    definition["check_commands"] = [
        {
            "argv": [sys.executable, "-c", "print('Version: 3.1.0')"],
            "validator": "test-version",
        }
    ]
    write_YAML_file(data, manifest)

    def validate(output: str, specifiers: Mapping[str, str]) -> dict[str, str]:
        assert specifiers == {"site": "test"}
        if "Version: 3.1.0" not in output:
            raise ValueError("expected version 3.1.0")
        return {"version": "3.1.0"}

    monkeypatch.setattr(hf, "env_check_validators", {"test-version": validate})
    (result,) = hf.provision_environments(manifest, method="import")
    (report,) = result["resolution"]["verification"]["commands"]
    assert report["validator"] == "test-version"
    assert report["result"] == {"version": "3.1.0"}

    saved = hf.envs.get(name="provision_test_env", site="test")
    assert saved.provisioning is not None
    definition = saved.provisioning["installation"]["definition"]
    definition["check_commands"][0]["argv"][-1] = "print('Version: 3.0.0')"
    with pytest.raises(
        environment_checks.EnvironmentCheckError, match="expected version 3.1.0"
    ):
        environment_checks.check_environment(hf, saved)


def test_import_validation_failure_can_be_reported_as_warning(
    manifest: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = read_YAML_file(manifest)
    definition = data["environments"]["provision_test_env"]["implementations"]["import"]
    definition["check_commands"] = [
        {
            "argv": [sys.executable, "-c", "print('Version: 3.0.0')"],
            "validator": "test-version",
        }
    ]
    write_YAML_file(data, manifest)

    def validate(output: str, specifiers: Mapping[str, str]) -> dict[str, str]:
        raise ValueError("expected version 3.1.0")

    monkeypatch.setattr(hf, "env_check_validators", {"test-version": validate})
    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    with pytest.raises(provision.ProvisioningError, match="expected version 3.1.0"):
        hf.provision_environments(manifest, method="import")
    with pytest.raises(provision.ProvisioningError, match="not being provisioned: other"):
        hf.provision_environments(
            manifest, method="import", warn_on_validation_failure=["other"]
        )
    assert not hf.envs.get_all(name="provision_test_env")

    with pytest.warns(provision.ProvisioningWarning, match="expected version 3.1.0"):
        (result,) = hf.provision_environments(
            manifest, method="import", warn_on_validation_failure=["provision_test"]
        )
    assert result["verified"] is True
    (warning,) = result["warnings"]
    assert "'provision_test'" in warning
    (report,) = result["resolution"]["verification"]["commands"]
    assert report["status"] == "warning"

    saved = hf.envs.get(name="provision_test_env", site="test")
    with pytest.raises(
        environment_checks.EnvironmentCheckError, match="expected version 3.1.0"
    ):
        environment_checks.check_environment(hf, saved)
    with (
        pytest.warns(provision.ProvisioningWarning),
        validation_failures_as_warnings(["provision_test_env"]),
    ):
        report = environment_checks.check_environment(hf, saved)
    assert report["status"] == "warning"
    assert report["warnings"] == [warning]

    assert saved.provisioning is not None
    definition = saved.provisioning["installation"]["definition"]
    definition["check_commands"][0]["argv"][-1] = "raise SystemExit(3)"
    with (
        pytest.raises(environment_checks.EnvironmentCheckError, match="exit code 3"),
        validation_failures_as_warnings(["provision_test_env"]),
    ):
        environment_checks.check_environment(hf, saved)


def test_import_rejects_shell_expression_as_check_command(manifest: Path) -> None:
    data = read_YAML_file(manifest)
    definition = data["environments"]["provision_test_env"]["implementations"]["import"]
    definition["check_commands"] = ["solver --version"]
    write_YAML_file(data, manifest)
    with pytest.raises(provision.ProvisioningError, match="nonempty argument lists"):
        hf.provision_environments(manifest, method="import", dry_run=True)


def test_import_check_timeout_prevents_registration(
    manifest: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "hpcflow.sdk.environments.provisioners.imported.DEFAULT_PYTHON_CHECK_TIMEOUT",
        0.2,
    )
    data = read_YAML_file(manifest)
    definition = data["environments"]["provision_test_env"]["implementations"]["import"]
    definition["check_commands"] = [[sys.executable, "-c", "import time; time.sleep(30)"]]
    write_YAML_file(data, manifest)
    with pytest.raises(provision.ProvisioningError, match="timed out after 0.2 seconds"):
        hf.provision_environments(manifest, method="import", root=tmp_path / "managed")
    assert not hf.envs.get_all(name="provision_test_env")


def test_import_registers_in_provisioned_file_and_moves_legacy_import(manifest):
    config_dir = hf.config.config_directory
    hf.provision_environments(manifest, method="import")
    env = hf.envs.get(name="provision_test_env", site="test")
    assert env.source_file == config_dir / "provisioned_envs.yaml"

    # simulate a registration made by an earlier version, which used configured_envs:
    hf._remove_envs_from_files([env])
    hf._load_template_components("environments")
    hf.save_env(env, file_name="configured_envs.yaml")
    hf._load_template_components("environments")

    assert hf.provision_environments(manifest, method="import")[0]["status"] == "reused"
    moved = hf.envs.get_all(name="provision_test_env", site="test")
    assert [item.source_file for item in moved] == [config_dir / "provisioned_envs.yaml"]
    assert read_YAML_file(config_dir / "configured_envs.yaml") == []


def test_env_list_groups_equivalent_names_under_canonical_name(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    monkeypatch.setenv("COLUMNS", "240")
    for name, specifiers in (
        ("solver_env", {}),
        ("other", {}),
        ("solver", {"site": "test", "version": "3.0.2"}),
    ):
        hf.save_env(hf.Environment(name=name, specifiers=specifiers))
    hf._load_template_components("environments")
    cli, _ = _make_env_CLI(hf)

    listed = CliRunner().invoke(cli, ["list"])
    assert listed.exit_code == 0, listed.output
    rows = [line.split() for line in listed.output.splitlines()]
    rows = [row for row in rows if len(row) > 3 and row[0].isdigit()]
    solver_rows = [row for row in rows if row[1] == "solver"]
    assert len(solver_rows) == 2
    assert solver_rows[0][1:3] == ["solver", "-"]
    assert "(solver_env)" not in listed.output
    assert " ".join(solver_rows[1][2:6]) == "site: test, version: 3.0.2"
    ids = [int(row[0]) for row in rows if row[1] == "solver"]
    assert ids[1] == ids[0] + 1
    shown = CliRunner().invoke(cli, ["show", str(ids[0])])
    assert "solver_env" in shown.output


def test_import_recipe_change_after_planning_is_rejected(
    manifest, tmp_path, modifiable_config
):
    plan = provision.plan_environments(hf, manifest, method="import")[0]
    (tmp_path / "recipes.yaml").write_text("[]\n", encoding="utf-8")
    with pytest.raises(provision.ProvisioningError, match="exactly one recipe"):
        provision.apply_plan(hf, plan)


def test_site_setup_dry_run_and_repeat_preserve_registered_sources(
    manifest, tmp_path, installation
):
    profile = tmp_path / "site.yaml"
    write_YAML_file(
        {
            "config": {"machine": "test-site", "environment_sources": []},
            "provisioning": {"source": manifest.name, "prefer": ["uv"]},
        },
        profile,
    )
    before = hf.config.config_file_contents
    result = hf.setup_site(
        "test-site", profile=profile, dry_run=True, root=tmp_path / "managed"
    )
    assert not result["configuration_only"]
    assert hf.config.config_file_contents == before
    hf.setup_site("test-site", profile=profile, root=tmp_path / "managed")
    sources = list(hf.config.environment_sources)
    assert hf.config.machine == "test-site"
    result = hf.setup_site("test-site", profile=profile, root=tmp_path / "managed")
    assert result["environments"][0]["status"] == "reused"
    assert hf.config.environment_sources == sources


def test_existing_profile_is_configuration_only(tmp_path, modifiable_config):
    profile = tmp_path / "site.yaml"
    write_YAML_file({"config": {"machine": "existing-site"}}, profile)
    result = hf.setup_site("existing-site", profile=profile)
    assert result["configuration_only"] is True
    assert hf.config.machine == "existing-site"


def test_cli_dry_run_and_errors(manifest, tmp_path, modifiable_config):
    runner = CliRunner()
    result = runner.invoke(
        _make_env_CLI(hf)[0],
        [
            "provision",
            "--source",
            str(manifest),
            "--all",
            "--dry-run",
            "--json",
            "--root",
            str(tmp_path / "managed"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)[0]["method"] == "uv"
    assert not (tmp_path / "managed").exists()
    readable = runner.invoke(
        _make_env_CLI(hf)[0],
        ["provision", "--source", str(manifest), "--all", "--dry-run"],
    )
    assert readable.exit_code == 0, readable.output
    assert "Provisioning plan:" in readable.output
    assert re.search(
        r"provision_test_env\s+site=test\s+uv\s+\w{20}\s+planned", readable.output
    )
    assert "Provisioning completed successfully" not in readable.output
    result = runner.invoke(
        _make_env_CLI(hf)[0],
        ["provision", "--source", str(manifest), "--name", "missing", "--dry-run"],
    )
    assert result.exit_code == 1 and "Unknown provisioning" in result.output
    profile = tmp_path / "site.yaml"
    write_YAML_file({"config": {}}, profile)
    result = runner.invoke(
        _make_site_setup_CLI(hf), ["test", "--profile", str(profile), "--dry-run"]
    )
    assert result.exit_code == 0, result.output
    assert "no provisioning plan" in result.output


def test_cli_site_setup_plan(manifest: Path, tmp_path: Path) -> None:
    profile = tmp_path / "site.yaml"
    write_YAML_file(
        {"config": {}, "provisioning": {"source": manifest.name, "prefer": ["uv"]}},
        profile,
    )
    root = tmp_path / "managed"
    args = ["test-site", "--profile", str(profile), "--root", str(root), "--dry-run"]
    cli, runner = _make_site_setup_CLI(hf), CliRunner()
    before = hf.config.config_file_contents
    result = runner.invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert "Site setup plan: test-site" in result.stdout
    assert f"Profile: {profile}" in result.stdout
    assert re.search(
        r"provision_test_env\s+site=test\s+uv\s+\w{20}\s+planned", result.stdout
    )

    structured = runner.invoke(cli, [*args, "--json"])
    assert structured.exit_code == 0, structured.output
    summary = json.loads(structured.stdout)
    assert summary["site"] == "test-site"
    assert summary["environments"][0]["method"] == "uv"

    invalid = runner.invoke(cli, [*args, "--show-log"])
    assert invalid.exit_code == 2, invalid.output
    assert "--show-log cannot be used with --dry-run" in invalid.stderr

    invalid_timeout = runner.invoke(cli, [*args, "--timeout", "nan"])
    assert invalid_timeout.exit_code != 0, invalid_timeout.output
    assert "positive finite number" in invalid_timeout.stderr
    assert not root.exists()
    assert hf.config.config_file_contents == before


def test_cli_site_setup_retries_python_verification_with_longer_timeout(
    manifest: Path, tmp_path: Path, installation: tuple[Mock, Mock]
) -> None:
    profile = tmp_path / "site.yaml"
    write_YAML_file(
        {"config": {}, "provisioning": {"source": manifest.name, "prefer": ["uv"]}},
        profile,
    )
    root = tmp_path / "managed"
    cli, runner = _make_site_setup_CLI(hf), CliRunner()
    args = ["test-site", "--profile", str(profile), "--root", str(root), "--json"]
    _, probe = installation
    initial = runner.invoke(cli, args)
    assert initial.exit_code == 0, initial.output
    first = json.loads(initial.stdout)["environments"][0]
    assert probe.call_args.kwargs["timeout"] == 120

    def slow_probe(*args: object, timeout: float, **kwargs: object) -> None:
        if timeout < 150:
            raise PythonEnvironmentCheckError("Python environment check timed out")

    probe.side_effect = slow_probe
    failed = runner.invoke(cli, args)
    assert failed.exit_code == 1, failed.output
    assert "Python environment check timed out" in failed.stderr

    retried = runner.invoke(cli, [*args, "--timeout", "180"])
    assert retried.exit_code == 0, retried.output
    resumed = json.loads(retried.stdout)["environments"][0]
    assert resumed["status"] == "reused"
    assert resumed["fingerprint"] == first["fingerprint"]
    assert probe.call_args.kwargs["timeout"] == 180


@pytest.mark.parametrize("show_log", [False, True])
def test_cli_site_setup_progress(
    manifest: Path,
    tmp_path: Path,
    installation: tuple[Mock, Mock],
    monkeypatch: pytest.MonkeyPatch,
    show_log: bool,
) -> None:
    data = read_YAML_file(manifest)
    data["environments"]["native_env"] = {
        "implementations": {"import": {"source": "recipes.yaml"}}
    }
    write_YAML_file(data, manifest)
    recipes = tmp_path / "recipes.yaml"
    write_YAML_file(
        [*read_YAML_file(recipes), {"name": "native_env", "setup": "echo native"}],
        recipes,
    )
    profile = tmp_path / "site.yaml"
    write_YAML_file({"config": {}, "provisioning": {"source": manifest.name}}, profile)

    spinner = Mock()
    spinner_console = Mock()
    spinner_console.status.return_value = nullcontext(spinner)
    monkeypatch.setattr(
        "hpcflow.sdk.cli.Console",
        Mock(side_effect=lambda **kw: spinner_console if "file" in kw else Console(**kw)),
    )
    args = ["test-site", "--profile", str(profile), "--root", str(tmp_path)]
    if show_log:
        args += ["--show-log", "--json"]
    result = CliRunner().invoke(_make_site_setup_CLI(hf), args)
    assert result.exit_code == 0, result.output

    messages = [
        "[1/2] Provisioning native_env via import...",
        "[2/2] Provisioning provision_test_env via uv...",
    ]
    (log,) = (tmp_path / "logs").glob("provision-*.log")
    assert [
        line for line in log.read_text(encoding="utf-8").splitlines() if line in messages
    ] == messages
    if show_log:
        spinner_console.status.assert_not_called()
        assert [
            line for line in result.stderr.splitlines() if line in messages
        ] == messages
        assert [item["status"] for item in json.loads(result.stdout)["environments"]] == [
            "imported",
            "created",
        ]
    else:
        heading = f"Setting up {hf.name} for site test-site"
        spinner_console.status.assert_called_once()
        assert str(spinner_console.status.call_args.args[0]) == f"{heading}..."
        assert [str(call.args[0]) for call in spinner.update.call_args_list] == messages


@pytest.mark.parametrize("fail", [False, True])
def test_cli_site_setup_log(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fail: bool
) -> None:
    def setup_site(site: str, **kwargs: object) -> dict[str, object]:
        print("Applying site configuration")
        if fail:
            raise provision.ProvisioningError("Installer failed")
        return {
            "site": site,
            "profile": "test-site.yaml",
            "configuration_only": True,
            "environments": [],
        }

    monkeypatch.setattr(hf, "setup_site", setup_site)
    result = CliRunner().invoke(
        _make_site_setup_CLI(hf),
        ["test-site", "--root", str(tmp_path), "--show-log", "--json"],
    )
    (log,) = (tmp_path / "logs").glob("provision-*.log")
    assert result.stderr.splitlines()[:2] == [
        f"Provisioning log ({log}):",
        "Applying site configuration",
    ]
    assert f"See log at {log} for details." in result.stderr
    assert log.read_text(encoding="utf-8") == "Applying site configuration\n"
    if fail:
        assert result.exit_code == 1
        assert "Installer failed" in result.stderr
        assert result.stdout == ""
    else:
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["configuration_only"] is True


def test_cli_provision_summary_and_json(manifest, tmp_path, installation):
    cli, _ = _make_env_CLI(hf)
    runner = CliRunner()
    args = [
        "provision",
        "--source",
        str(manifest),
        "--all",
        "--root",
        str(tmp_path / "managed"),
    ]
    created = runner.invoke(cli, args)
    assert created.exit_code == 0, created.output
    completion, log_line, table = created.stdout.split("\n", 2)
    assert completion == "Provisioning completed successfully for 1 environment."
    (log,) = (tmp_path / "managed" / "logs").glob("provision-*.log")
    assert log_line == f"See log at {log} for details."

    reused = runner.invoke(cli, [*args, "--json"])
    assert reused.exit_code == 0, reused.output
    data = json.loads(reused.stdout)
    assert data[0]["status"] == "reused"
    assert data[0]["specifiers"] == {"site": "test"}
    assert re.search(
        rf"provision_test_env\s+site=test\s+uv\s+{data[0]['fingerprint']}\s+created\s+yes",
        table,
    )
    assert "resolution" not in data[0]
    assert "Saved a new environment" not in reused.output
    assert "Provisioning completed successfully" not in reused.output


@pytest.mark.parametrize("exit_code", [0, 9])
@pytest.mark.parametrize("show_log", [False, True])
def test_cli_provision_captures_installer_log(monkeypatch, tmp_path, exit_code, show_log):
    from hpcflow.sdk.environments.provisioners.base import run_command

    def provision(*args, **kwargs):
        print("application progress")
        run_command(
            hf,
            [
                sys.executable,
                "-c",
                "import sys; print('installer stdout'); "
                f"print('installer stderr', file=sys.stderr); sys.exit({exit_code})",
            ],
            [],
            tmp_path,
        )
        return []

    monkeypatch.setattr(hf, "provision_environments", provision)
    cli, _ = _make_env_CLI(hf)
    args = ["provision", "test_env", "--json", "--root", str(tmp_path)]
    if show_log:
        args.append("--show-log")
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == (0 if exit_code == 0 else 1), result.output
    if exit_code == 0:
        assert json.loads(result.stdout) == []
    else:
        assert result.stdout == ""
        assert "returned non-zero exit status 9" in result.stderr
    (log,) = (tmp_path / "logs").glob("provision-*.log")
    assert str(log) in result.stderr
    content = log.read_text(encoding="utf-8")
    for message in ("application progress", "installer stdout", "installer stderr"):
        assert message in content.splitlines()
        assert (message in result.stderr.splitlines()) == show_log
    if show_log:
        assert result.stderr.splitlines()[0] == f"Provisioning log ({log}):"


@pytest.mark.parametrize("exit_code", [0, 9])
def test_provisioning_output_echo_is_live(tmp_path, exit_code):
    from hpcflow.sdk.environments.provisioners.base import (
        capture_provisioning_output,
        run_command,
    )

    log, echo = StringIO(), StringIO()
    command = [
        sys.executable,
        "-c",
        "import sys; print('installer stdout'); "
        f"print('installer stderr', file=sys.stderr); sys.exit({exit_code})",
    ]
    with capture_provisioning_output(log, echo=echo):
        print("application progress")
        if exit_code:
            with pytest.raises(subprocess.CalledProcessError) as error:
                run_command(hf, command, [], tmp_path)
            assert error.value.returncode == exit_code
        else:
            run_command(hf, command, [], tmp_path)
        live = echo.getvalue().splitlines()
    assert live == log.getvalue().splitlines()
    assert set(live) == {"application progress", "installer stdout", "installer stderr"}


def test_exclusive_lock_rejects_second_writer_and_releases(tmp_path):
    path = tmp_path / "provision.lock"
    with uv.exclusive_lock(path):
        with pytest.raises(RuntimeError, match="already locked"):
            with uv.exclusive_lock(path):
                pytest.fail("second writer acquired lock")
    assert not path.exists()


def test_uv_checksum_failure_leaves_no_executable(tmp_path, monkeypatch):
    response = Mock(content=b"corrupt archive")
    monkeypatch.setattr(uv.requests, "get", Mock(return_value=response))
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        uv.ensure_uv(tmp_path)
    assert not list(tmp_path.rglob("uv.exe"))
    assert not [path for path in tmp_path.rglob("uv") if path.is_file()]


def test_explicit_uv_requires_no_download(tmp_path, monkeypatch):
    executable = tmp_path / ("uv.exe" if os.name == "nt" else "uv")
    executable.touch()
    monkeypatch.setattr("shutil.which", Mock(return_value=str(executable)))
    monkeypatch.setattr(
        uv.subprocess,
        "run",
        Mock(return_value=subprocess.CompletedProcess([], 0, f"uv {uv.UV_VERSION}", "")),
    )
    download = Mock()
    monkeypatch.setattr(uv.requests, "get", download)
    assert uv.ensure_uv(tmp_path, executable) == executable.resolve()
    download.assert_not_called()


def test_vendored_uv_download_checks_archive_and_reuses_binary(tmp_path, monkeypatch):
    # Exercise the ZIP path on all host platforms without altering global os.name.
    target = "x86_64-pc-windows-msvc"
    monkeypatch.setattr(uv, "target_platform", lambda: target)
    stream = BytesIO()
    binary_name = "uv.exe" if os.name == "nt" else "uv"
    with ZipFile(stream, "w") as archive:
        archive.writestr(binary_name, b"test executable")
        archive.writestr("unrelated", b"not installed")
    payload = stream.getvalue()
    metadata = {"sha256": {f"uv-{target}.zip": hashlib.sha256(payload).hexdigest()}}
    original_loads = json.loads
    monkeypatch.setattr(uv.json, "loads", lambda text: metadata)
    download = Mock(return_value=Mock(content=payload))
    monkeypatch.setattr(uv.requests, "get", download)
    monkeypatch.setattr(
        uv.subprocess,
        "run",
        Mock(return_value=subprocess.CompletedProcess([], 0, f"uv {uv.UV_VERSION}", "")),
    )
    path = uv.ensure_uv(tmp_path)
    assert path.read_bytes() == b"test executable"
    assert not (path.parent / "unrelated").exists()
    assert uv.ensure_uv(tmp_path) == path
    assert download.call_count == 1
    monkeypatch.setattr(uv.json, "loads", original_loads)


def test_conflicting_environment_requires_replace(manifest, tmp_path, installation):
    installer, probe = installation
    root = tmp_path / "managed"
    hf.provision_environments(manifest, root=root)
    (tmp_path / "python.txt").write_text(
        "changed==2 --hash=sha256:def\n", encoding="utf-8"
    )
    with pytest.raises(provision.ProvisioningError, match="--replace"):
        hf.provision_environments(manifest, root=root)
    assert installer.call_count == 4
    result = hf.provision_environments(manifest, root=root, replace=True)
    assert result[0]["status"] == "created"
    assert len([env for env in hf.envs if env.name == "provision_test_env"]) == 1


def test_import_does_not_substitute_unselected_recipes(manifest, tmp_path):
    recipes = tmp_path / "recipes.yaml"
    recipes.write_text(
        recipes.read_text() + '\n- name: unrelated\n  setup: "<<var:missing>>"\n',
        encoding="utf-8",
    )
    result = hf.provision_environments(manifest, method="import")
    assert result[0]["status"] == "imported"


def test_setup_uses_app_remote_root(manifest, tmp_path, monkeypatch):
    write_YAML_file(
        {"config": {}, "provisioning": {"source": manifest.name}},
        tmp_path / "test-site.yaml",
    )
    monkeypatch.setattr(hf, "remote_import_dir", str(tmp_path))
    result = hf.setup_site("test-site", dry_run=True, root=tmp_path / "managed")
    assert result["environments"][0]["method"] == "uv"


def test_setup_loads_nested_site_and_resolves_recipe_variables(
    manifest: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sites = tmp_path / "sites"
    site = sites / "test-site"
    site.mkdir(parents=True)
    config = site / "config.yaml"
    write_YAML_file({"config": {"machine": "test-site"}}, config)
    write_YAML_file(
        {"schema_version": 1, "id": "test-site", "requires": [f"hpcflow>={hf.version}"]},
        site / "site.yaml",
    )
    data = read_YAML_file(manifest)
    data["environments"]["provision_test_env"]["prefer"] = ["import"]
    write_YAML_file(data, site / manifest.name)
    write_YAML_file(
        [
            {
                "name": "provision_test_env",
                "specifiers": {"site": "test"},
                "setup": "echo <<var:recipe_value>>",
            }
        ],
        site / "recipes.yaml",
    )
    hf.config.set("site_profiles_dir", sites.as_uri())
    write_YAML_file({"config": {"machine": "legacy"}}, tmp_path / "test-site.yaml")
    monkeypatch.setattr(hf, "remote_import_dir", str(tmp_path))
    cli, runner = _make_site_setup_CLI(hf), CliRunner()
    args = ["test-site", "--var", "recipe_value", "from-site"]
    before = hf.config.config_file_contents
    missing_variable = runner.invoke(cli, ["test-site", "--dry-run"])
    assert missing_variable.exit_code == 1
    assert "recipe_value" in missing_variable.stderr

    preview = runner.invoke(cli, [*args, "--dry-run", "--json"])
    assert preview.exit_code == 0, preview.output
    result = json.loads(preview.stdout)
    assert result["profile"] == config.as_uri()
    assert result["site_revision"] == {
        "reference": sites.as_uri(),
        "commit": None,
    }
    assert [item["method"] for item in result["environments"]] == ["import"]
    assert hf.config.config_file_contents == before

    applied = runner.invoke(cli, args)
    assert applied.exit_code == 0, applied.output
    assert hf.config.machine == "test-site"
    assert hf.envs.get(name="provision_test_env", site="test").setup == (
        "echo from-site",
    )


def test_setup_rejects_incompatible_site_before_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sites = tmp_path / "sites"
    site = sites / "test-site"
    site.mkdir(parents=True)
    write_YAML_file({"config": {"machine": "test-site"}}, site / "config.yaml")
    write_YAML_file(
        {"schema_version": 1, "id": "test-site", "requires": ["hpcflow<0"]},
        site / "site.yaml",
    )
    write_YAML_file({"schema_version": 1, "environments": {}}, site / "environments.yaml")
    monkeypatch.setattr(hf, "site_profiles_dir", sites.as_uri())
    machine = hf.config.machine

    with pytest.raises(
        provision.ProvisioningError,
        match=f"Site 'test-site' requires hpcflow<0; found hpcflow {hf.version}",
    ):
        hf.setup_site("test-site", dry_run=True)

    assert hf.config.machine == machine


def test_setup_resolves_github_site_revision(monkeypatch: pytest.MonkeyPatch) -> None:
    commit = "a" * 40

    class Response:
        def __enter__(self) -> "Response":
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def read(self) -> bytes:
            return json.dumps({"sha": commit}).encode()

    def fake_urlopen(request: Request, timeout: float) -> Response:
        assert timeout == 15
        assert request.full_url == (
            "https://api.github.com/repos/hpcflow/matflow-sites/commits/v2026.12.1"
        )
        return Response()

    monkeypatch.setattr(provision, "urlopen", fake_urlopen)
    directory = "https://raw.githubusercontent.com/hpcflow/matflow-sites/v2026.12.1/sites"
    assert provision._resolve_site_revision(directory) == {
        "reference": "v2026.12.1",
        "commit": commit,
    }
    assert provision._site_profiles_dir_at_commit(directory, commit) == (
        "https://raw.githubusercontent.com/hpcflow/matflow-sites/" f"{commit}/sites"
    )


def test_setup_checks_requirements_in_exported_profile(tmp_path: Path) -> None:
    profile = tmp_path / "site.yaml"
    write_YAML_file(
        {"config": {}, "requires": ["hpcflow<0"]},
        profile,
    )
    with pytest.raises(
        provision.ProvisioningError,
        match=f"Site 'test-site' requires hpcflow<0; found hpcflow {hf.version}",
    ):
        hf.setup_site("test-site", profile=profile, dry_run=True)


def test_site_minimum_matflow_prerelease_is_enforced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(provision, "distribution_version", Mock(return_value="0.6.0a10"))
    with pytest.raises(
        provision.ProvisioningError,
        match=r"requires matflow>=0\.6\.0a11; found matflow 0\.6\.0a10",
    ):
        provision._check_site_requirements(hf, "test-site", ["matflow>=0.6.0a11"])


def test_setup_explicit_profile_overrides_nested_site(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hf, "site_profiles_dir", str(tmp_path / "unused"))
    profile = tmp_path / "custom.yaml"
    write_YAML_file({"config": {"machine": "custom"}}, profile)
    result = hf.setup_site("test-site", profile=profile)
    assert result["profile"] == str(profile)
    assert result["configuration_only"] is True
    assert hf.config.machine == "custom"


def test_lock_rejects_nested_requirements(manifest, tmp_path):
    (tmp_path / "python.txt").write_text("-r other.txt\n", encoding="utf-8")
    with pytest.raises(provision.ProvisioningError, match="self-contained"):
        hf.provision_environments(manifest, dry_run=True)


def test_uv_rejects_wrong_version(tmp_path, monkeypatch):
    monkeypatch.setattr("shutil.which", Mock(return_value=str(tmp_path / "uv")))
    monkeypatch.setattr(
        uv.subprocess,
        "run",
        Mock(return_value=subprocess.CompletedProcess([], 0, "uv unexpected", "")),
    )
    with pytest.raises(RuntimeError, match="Expected UV"):
        uv.ensure_uv(tmp_path, "uv")


@pytest.fixture
def micromamba_manifest(tmp_path):
    target = micromamba.target_platform()
    lock = tmp_path / "conda.lock"
    lock.write_text(
        f"# platform: {target}\n@EXPLICIT\n"
        f"https://conda.anaconda.org/conda-forge/{target}/python-3.13.0-0.conda"
        f"#{'a' * 32}\n",
        encoding="utf-8",
        newline="\n",
    )
    source = tmp_path / "catalogue.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {
                "conda_python": {
                    "implementations": {
                        "micromamba": {
                            "locks": {target: lock.name},
                            "check_imports": ["json"],
                            "executables": [
                                {
                                    "label": "solver",
                                    "instances": [
                                        {
                                            "command": "solver --help",
                                            "num_cores": 1,
                                            "parallel_mode": None,
                                        }
                                    ],
                                }
                            ],
                        }
                    }
                }
            },
        },
        source,
    )
    return source, lock


def _create_conda_prefix(self, command, packages=(("pip", "26.3.1"),)):
    prefix = Path(command[command.index("-p") + 1])
    prefix.mkdir()
    python = self.python_path(prefix)
    python.parent.mkdir(exist_ok=True)
    python.touch()
    meta = prefix / "conda-meta"
    meta.mkdir()
    (meta / "python-3.13.0-0.json").write_text(
        json.dumps({"name": "python", "version": "3.13.0", "files": []})
    )
    for name, version in packages:
        (meta / f"{name}-{version}-0.json").write_text(
            json.dumps(
                {
                    "name": name,
                    "version": version,
                    "files": [f"Lib/site-packages/{name}-{version}.dist-info/METADATA"],
                }
            )
        )


def test_micromamba_plans_explicit_lock_without_bootstrap(
    micromamba_manifest, tmp_path, monkeypatch
):
    source, lock = micromamba_manifest
    bootstrap = Mock()
    monkeypatch.setattr(micromamba, "ensure_micromamba", bootstrap)
    root = tmp_path / "managed"
    first = hf.provision_environments(
        source, method="micromamba", dry_run=True, root=root
    )
    assert first[0]["method"] == "micromamba"
    assert first[0]["prefix"].endswith(f"micromamba-{first[0]['fingerprint']}")
    assert not root.exists()
    bootstrap.assert_not_called()
    lock.write_text(
        lock.read_text(encoding="utf-8").replace("a" * 32, "b" * 32),
        encoding="utf-8",
        newline="\n",
    )
    assert (
        hf.provision_environments(source, dry_run=True, root=root)[0]["fingerprint"]
        != first[0]["fingerprint"]
    )


@pytest.mark.parametrize(
    "contents, error",
    [
        ("python=3.13\n", "@EXPLICIT"),
        ("@EXPLICIT\n", "nonempty"),
        ("@EXPLICIT\nhttps://example.org/linux-64/python.conda\n", "hash"),
        (
            "@EXPLICIT\nhttps://example.org/python.conda#sha256=" + "a" * 64 + "\n",
            "MD5",
        ),
        (
            "# platform: wrong-platform\n@EXPLICIT\nhttps://example.org/python.conda#"
            + "a" * 32
            + "\n",
            "wrong platform",
        ),
    ],
)
def test_micromamba_rejects_invalid_lock(micromamba_manifest, contents, error):
    source, lock = micromamba_manifest
    lock.write_text(contents, encoding="utf-8", newline="\n")
    with pytest.raises(provision.ProvisioningError, match=error):
        hf.provision_environments(source, method="micromamba", dry_run=True)


def test_micromamba_creates_reuses_and_checks_application(
    micromamba_manifest, installation, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    root = tmp_path / "managed"
    commands = []

    def run(self, command, directory):
        commands.append(command)
        if "create" in command:
            prefix = Path(command[command.index("-p") + 1])
            prefix.mkdir()
            python = self.python_path(prefix)
            python.parent.mkdir(exist_ok=True)
            python.touch()

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", run)
    bootstrap = Mock(return_value=Path("micromamba"))
    monkeypatch.setattr(micromamba, "ensure_micromamba", bootstrap)
    probe = Mock()
    monkeypatch.setattr(micromamba, "check_python_environment", probe)
    first = hf.provision_environments(source, method="micromamba", root=root)
    assert first[0]["status"] == "created"
    assert first[0]["verified"] is True
    assert commands[0][0] == "micromamba"
    assert commands[0][commands[0].index("-f") + 1].endswith("explicit.txt")
    assert any("pip" in command and "install" in command for command in commands)
    assert probe.call_count == 1
    saved = hf.envs.get(name="conda_python")
    assert {exe.label for exe in saved.executables} == {"python_script", "repl", "solver"}
    assert (
        saved.executables.get("python_script")
        .instances[0]
        .command.startswith(saved.executables.get("repl").instances[0].command + " ")
    )
    assert "micromamba activate" in "\n".join(saved.setup or ())
    assert first[0]["resolution"]["installation"]["method"] == "micromamba"
    retried = CliRunner().invoke(
        _make_env_CLI(hf)[0],
        [
            "provision",
            "conda_python",
            "--source",
            str(source),
            "--method",
            "micromamba",
            "--root",
            str(root),
            "--timeout",
            "120",
            "--json",
        ],
    )
    assert retried.exit_code == 0, retried.output
    again = json.loads(retried.stdout)
    assert again[0]["status"] == "reused"
    assert len([command for command in commands if "create" in command]) == 1
    assert bootstrap.call_count == 2
    assert probe.call_count == 2
    assert probe.call_args.kwargs["timeout"] == 120


def test_micromamba_cli_accepts_tool_override(micromamba_manifest):
    source, _ = micromamba_manifest
    result = CliRunner().invoke(
        _make_env_CLI(hf)[0],
        [
            "provision",
            "--source",
            str(source),
            "--method",
            "micromamba",
            "--micromamba-executable",
            "micromamba",
            "--dry-run",
            "--json",
            "conda_python",
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)[0]["method"] == "micromamba"


def test_micromamba_activates_prefix_for_pip_commands(
    micromamba_manifest, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    plan = provision.plan_environments(hf, source, root=tmp_path / "managed")[0]
    assert isinstance(plan.provider, micromamba.MicromambaProvisioner)
    assert plan.prefix is not None
    assert plan.record_root is not None
    command = plan.provider.pip_command(plan.prefix, None, "check")
    assert command[:3] == [str(plan.provider.python_path(plan.prefix)), "-m", "pip"]
    execute = Mock()
    monkeypatch.setattr(micromamba, "run_command", execute)
    plan.provider.run(command, plan.record_root)
    assert execute.call_args.args[1] == command
    setup = execute.call_args.args[2]
    assert any("shell hook" in item for item in setup)
    assert any("micromamba activate" in item for item in setup)


def test_micromamba_installs_hashed_python_lock_and_fingerprints_it(
    micromamba_manifest, installation, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    requirements = tmp_path / "python.txt"
    requirements.write_text("demo==1 --hash=sha256:abc\n", encoding="utf-8", newline="\n")
    data = read_YAML_file(source)
    data["environments"]["conda_python"]["implementations"]["micromamba"][
        "requirements"
    ] = requirements.name
    write_YAML_file(data, source)
    root = tmp_path / "managed"
    first = hf.provision_environments(source, dry_run=True, root=root)[0]
    commands = []

    def run(self, command, directory):
        commands.append(command)
        if "create" in command:
            _create_conda_prefix(self, command)
        if "--requirement" in command:
            assert Path(command[command.index("--requirement") + 1]).read_text() == (
                "demo==1 --hash=sha256:abc\n"
            )

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", run)
    monkeypatch.setattr(
        micromamba, "ensure_micromamba", Mock(return_value=Path("micromamba"))
    )
    monkeypatch.setattr(uv, "ensure_uv", Mock(side_effect=AssertionError("UV used")))
    monkeypatch.setattr(micromamba, "check_python_environment", Mock())
    created = hf.provision_environments(source, root=root)[0]
    saved = created["resolution"]["installation"]
    assert saved["python_requirements_lock"] == requirements.read_text()
    locked = next(command for command in commands if "--requirement" in command)
    assert locked[1:3] == ["-m", "pip"]
    assert "--require-hashes" in locked
    assert "--no-deps" in locked
    assert locked[locked.index("--only-binary") + 1] == ":all:"
    assert commands.index(locked) < next(
        idx
        for idx, command in enumerate(commands)
        if any(item.endswith(".whl") for item in command)
    )
    requirements.write_text("demo==2 --hash=sha256:def\n", encoding="utf-8", newline="\n")
    second = hf.provision_environments(source, dry_run=True, root=root)[0]
    assert second["fingerprint"] != first["fingerprint"]


@pytest.mark.parametrize(
    "packages, error",
    [
        ((("pip", "26.3.1"), ("packaging", "26.4")), None),
        ((("pip", "26.3.1"), ("packaging", "26.3")), "packaging.*26.3.*26.4"),
        ((), "must include pip"),
    ],
)
def test_micromamba_checks_conda_and_python_lock_overlap(
    micromamba_manifest, tmp_path, monkeypatch, packages, error
):
    source, _ = micromamba_manifest
    (tmp_path / "python.txt").write_text(
        "packaging==26.4 \\\n    --hash=sha256:abc\n"
        "pexpect==4.9.0 ; python_version < '3' --hash=sha256:def\n",
        encoding="utf-8",
    )
    data = read_YAML_file(source)
    implementation = data["environments"]["conda_python"]["implementations"]["micromamba"]
    implementation["requirements"] = "python.txt"
    implementation["verify_application"] = False
    write_YAML_file(data, source)
    monkeypatch.setattr(
        micromamba, "ensure_micromamba", Mock(return_value=Path("micromamba"))
    )
    monkeypatch.setattr(micromamba, "check_python_environment", Mock())
    commands = []

    def run(self, command, root):
        commands.append(command)
        if "create" in command:
            _create_conda_prefix(self, command, packages)

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", run)
    root = tmp_path / "managed"
    if error is None:
        hf.provision_environments(source, root=root)
        assert any("--requirement" in command for command in commands)
    else:
        with pytest.raises(provision.ProvisioningError, match=error):
            hf.provision_environments(source, root=root)
        assert not any("--requirement" in command for command in commands)
        assert not list((root / "envs").iterdir())


@pytest.mark.parametrize("contents", ["-r other.txt\n", "hpcflow==1\n"])
def test_micromamba_rejects_invalid_python_lock(micromamba_manifest, tmp_path, contents):
    source, _ = micromamba_manifest
    (tmp_path / "python.txt").write_text(contents, encoding="utf-8")
    data = read_YAML_file(source)
    data["environments"]["conda_python"]["implementations"]["micromamba"][
        "requirements"
    ] = "python.txt"
    write_YAML_file(data, source)
    with pytest.raises(provision.ProvisioningError):
        hf.provision_environments(source, dry_run=True)


def test_micromamba_can_skip_application_wheels(
    micromamba_manifest, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    data = read_YAML_file(source)
    data["environments"]["conda_python"]["implementations"]["micromamba"][
        "verify_application"
    ] = False
    write_YAML_file(data, source)
    monkeypatch.setattr(
        micromamba, "ensure_micromamba", Mock(return_value=Path("micromamba"))
    )
    monkeypatch.setattr(
        uv, "ensure_uv", Mock(side_effect=AssertionError("UV not needed"))
    )
    monkeypatch.setattr(micromamba, "check_python_environment", Mock())

    def create(self, command, root):
        prefix = Path(command[command.index("-p") + 1])
        prefix.mkdir()
        python = self.python_path(prefix)
        python.parent.mkdir(exist_ok=True)
        python.touch()

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", create)
    result = hf.provision_environments(
        source, root=tmp_path / "managed", method="micromamba"
    )
    assert result[0]["status"] == "created"
    assert result[0]["resolution"]["installation"]["application_packages"] == []


def test_micromamba_checks_native_commands_on_install_and_reuse(
    micromamba_manifest, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    data = read_YAML_file(source)
    implementation = data["environments"]["conda_python"]["implementations"]["micromamba"]
    implementation["verify_application"] = False
    implementation["check_commands"] = [["solver", "--help"]]
    write_YAML_file(data, source)
    monkeypatch.setattr(
        micromamba, "ensure_micromamba", Mock(return_value=Path("micromamba"))
    )
    monkeypatch.setattr(micromamba, "check_python_environment", Mock())
    probe = Mock()
    monkeypatch.setattr(micromamba, "run_command", probe)

    def create(self, command, root):
        prefix = Path(command[command.index("-p") + 1])
        prefix.mkdir()
        python = self.python_path(prefix)
        python.parent.mkdir(exist_ok=True)
        python.touch()

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", create)
    root = tmp_path / "managed"
    hf.provision_environments(source, root=root)
    hf.provision_environments(source, root=root)
    assert probe.call_count == 2
    assert probe.call_args.args[1] == ["solver", "--help"]
    assert any("micromamba activate" in item for item in probe.call_args.args[2])
    monkeypatch.setattr(uv.UVProvisioner, "check", Mock(return_value={}))
    from hpcflow.sdk.environments.checks import check_environment

    report = check_environment(hf, hf.envs.get(name="conda_python"))
    assert report["verification"]["commands"] == [["solver", "--help"]]
    assert probe.call_count == 3


def test_micromamba_refuses_unknown_prefix(micromamba_manifest, tmp_path):
    source, _ = micromamba_manifest
    root = tmp_path / "managed"
    plan = provision.plan_environments(hf, source, root=root)[0]
    assert plan.prefix is not None
    plan.prefix.mkdir(parents=True)
    with pytest.raises(provision.ProvisioningError, match="Unrecognised"):
        hf.provision_environments(source, root=root, method="micromamba")
    assert plan.prefix.is_dir()


def test_micromamba_rejects_missing_python_before_registration(
    micromamba_manifest, installation, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    monkeypatch.setattr(
        micromamba, "ensure_micromamba", Mock(return_value=Path("micromamba"))
    )

    def create_without_python(self, command, root):
        if "create" in command:
            Path(command[command.index("-p") + 1]).mkdir()

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", create_without_python)
    root = tmp_path / "managed"
    with pytest.raises(provision.ProvisioningError, match="must include Python"):
        hf.provision_environments(source, method="micromamba", root=root)
    assert not list((root / "envs").iterdir())
    assert all(env.name != "conda_python" for env in hf.envs)


def test_micromamba_supports_locks_without_python(
    micromamba_manifest, tmp_path, monkeypatch
):
    source, _ = micromamba_manifest
    data = read_YAML_file(source)
    implementation = data["environments"]["conda_python"]["implementations"]["micromamba"]
    implementation["python_environment"] = False
    write_YAML_file(data, source)
    with pytest.raises(provision.ProvisioningError, match="without Python cannot"):
        hf.provision_environments(source, method="micromamba", dry_run=True)

    del implementation["check_imports"]
    implementation["check_commands"] = [["solver", "--help"]]
    write_YAML_file(data, source)
    monkeypatch.setattr(
        micromamba, "ensure_micromamba", Mock(return_value=Path("micromamba"))
    )
    monkeypatch.setattr(
        micromamba,
        "check_python_environment",
        Mock(side_effect=AssertionError("no Python to check")),
    )
    monkeypatch.setattr(
        uv.UVProvisioner, "check", Mock(side_effect=AssertionError("no Python"))
    )
    probe = Mock()
    monkeypatch.setattr(micromamba, "run_command", probe)
    finish = Mock()
    monkeypatch.setattr(micromamba.MicromambaProvisioner, "finish_prefix", finish)

    def create_without_python(self, command, root):
        Path(command[command.index("-p") + 1]).mkdir()

    monkeypatch.setattr(micromamba.MicromambaProvisioner, "run", create_without_python)
    result = hf.provision_environments(
        source, method="micromamba", root=tmp_path / "managed"
    )
    assert result[0]["status"] == "created"
    assert result[0]["resolution"]["installation"]["application_packages"] == []
    assert finish.call_count == 1
    environment = hf.envs.get(name="conda_python")
    assert [executable.label for executable in environment.executables] == ["solver"]
    from hpcflow.sdk.environments.checks import check_environment

    report = check_environment(hf, environment)
    assert report["verification"] == {"commands": [["solver", "--help"]]}
    assert probe.call_count == 2


def test_pinned_micromamba_download_checks_hash_and_reuses(tmp_path, monkeypatch):
    target = micromamba.target_platform()
    asset = f"micromamba-{target}" + (".exe" if os.name == "nt" else "")
    binary = b"example-binary"
    metadata = {
        "version": micromamba.MICROMAMBA_VERSION,
        "sha256": {asset: hashlib.sha256(binary).hexdigest()},
    }
    original_loads = micromamba.json.loads
    monkeypatch.setattr(micromamba.json, "loads", lambda text: metadata)
    download = Mock(return_value=Mock(content=binary))
    monkeypatch.setattr(micromamba.requests, "get", download)
    monkeypatch.setattr(
        micromamba.subprocess,
        "run",
        Mock(return_value=subprocess.CompletedProcess([], 0, "2.10.0\n", "")),
    )
    assert micromamba.ensure_micromamba(tmp_path).read_bytes() == binary
    micromamba.ensure_micromamba(tmp_path)
    assert download.call_count == 1
    monkeypatch.setattr(micromamba.json, "loads", original_loads)


def test_pinned_micromamba_rejects_changed_binary(tmp_path, monkeypatch):
    monkeypatch.setattr(
        micromamba.requests, "get", Mock(return_value=Mock(content=b"corrupt"))
    )
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        micromamba.ensure_micromamba(tmp_path)
    assert not [
        path
        for path in (tmp_path / "tools").rglob("*")
        if path.is_file() and path.name.startswith("micromamba")
    ]


@pytest.fixture
def catalogue_package(tmp_path, monkeypatch):
    from importlib.resources import files
    from hpcflow.sdk.environments import catalogue

    package = "_provisioning_example"
    archive_path = tmp_path / "recipes.zip"
    definitions = {
        "schema_version": 1,
        "installations": {
            "shared-python": {
                "implementations": {
                    "uv": {
                        "python": "3.12",
                        "requirements": "locks/python.txt",
                        "verify_application": False,
                        "check_imports": ["json"],
                    }
                }
            },
            "new-python": {
                "implementations": {
                    "uv": {
                        "python": "3.13",
                        "requirements": "locks/new-python.txt",
                        "verify_application": False,
                    }
                }
            },
        },
        "environments": {
            "provision_test_env": [
                {"specifiers": {"version": "1"}, "installation": "shared-python"},
                {"specifiers": {"version": "2"}, "installation": "new-python"},
            ],
            "parser_env": {
                "specifiers": {"version": "1"},
                "installation": "shared-python",
            },
            "site_solver_env": {"implementations": {"import": {"source": "solver.yaml"}}},
        },
    }
    catalogue_file = tmp_path / "catalogue.yaml"
    write_YAML_file(definitions, catalogue_file)
    with ZipFile(archive_path, "w") as archive:
        archive.writestr(f"{package}/__init__.py", "")
        archive.writestr(
            f"{package}/data/environments/catalogue.yaml", catalogue_file.read_bytes()
        )
        archive.writestr(
            f"{package}/data/environments/locks/python.txt",
            b"demo==1 --hash=sha256:abc\n",
        )
        archive.writestr(
            f"{package}/data/environments/locks/new-python.txt",
            b"demo==2 --hash=sha256:def\n",
        )
        archive.writestr(
            f"{package}/data/environments/solver.yaml",
            b"- name: site_solver_env\n  setup: echo solver\n",
        )
    monkeypatch.syspath_prepend(str(archive_path))
    monkeypatch.setattr(catalogue, "files", lambda anchor: files(package))
    # The archive can be closed before application: plans retain bytes, not extracted paths.
    return definitions


def test_builtin_catalogue_requires_explicit_version(catalogue_package):
    with pytest.raises(provision.ProvisioningError, match="Specify version/specifiers"):
        hf.provision_environments(names=["provision_test_env"], dry_run=True)
    plans = provision.plan_environments(
        hf, requirements={"provision_test_env": {"version": "1"}}
    )
    assert len(plans) == 1
    assert plans[0].specifiers == {"version": "1"}
    assert plans[0].requirements == b"demo==1 --hash=sha256:abc\n"
    assert plans[0].source == "builtin://catalogue.yaml"
    assert plans[0].installation == "shared-python"
    with pytest.raises(provision.ProvisioningError, match="found 0"):
        hf.provision_environments(
            requirements={"provision_test_env": {"version": "missing"}}, dry_run=True
        )


def test_shared_installation_has_separate_bindings_and_resolution_records(
    catalogue_package, installation, tmp_path
):
    installer, probe = installation
    from hpcflow.sdk.environment_checks import PythonEnvironmentCheck

    probe.return_value = PythonEnvironmentCheck(
        environment="candidate",
        source=None,
        shell="powershell",
        python_executable="python",
        python_version="3.12.12",
        application_version=None,
        application_path=None,
        hpcflow_version=None,
        imports=("json",),
    )
    result = hf.provision_environments(
        requirements={
            "provision_test_env": {"version": "1"},
            "parser_env": {"version": "1"},
        },
        root=tmp_path / "managed",
    )
    assert [item["status"] for item in result] == ["created", "reused"]
    assert result[0]["prefix"] == result[1]["prefix"]
    assert installer.call_count == 4
    assert probe.call_count == 2
    assert probe.call_args.kwargs["require_application"] is False
    assert hf.envs.get(name="provision_test_env", version="1")
    assert hf.envs.get(name="parser_env", version="1")
    assert result[0]["resolution_file"] != result[1]["resolution_file"]
    for item in result:
        record = json.loads(Path(item["resolution_file"]).read_text())
        assert record == item["resolution"]
        assert (
            record["installation"]["requirements_sha256"]
            == hashlib.sha256(b"demo==1 --hash=sha256:abc\n").hexdigest()
        )
        assert record["installation"]["definition"]["python"] == "3.12"
        assert record["environment"]["specifiers"] == {"version": "1"}
        assert record["verification"]["python_version"] == "3.12.12"
        assert (
            record["installation"]["requirements_lock"] == "demo==1 --hash=sha256:abc\n"
        )


def test_version_selection_changes_installation(catalogue_package):
    first = provision.plan_environments(
        hf, requirements={"provision_test_env": {"version": "1"}}
    )[0]
    second = provision.plan_environments(
        hf, requirements={"provision_test_env": {"version": "2"}}
    )[0]
    assert first.fingerprint != second.fingerprint
    assert first.prefix != second.prefix


def test_site_selects_builtin_versions_without_copying_dependencies(
    catalogue_package, tmp_path
):
    manifest = tmp_path / "site-selection.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": "builtin://catalogue.yaml",
            "environments": {
                "provision_test_env": {
                    "specifiers": {"version": "<<var:version>>"},
                    "prefer": ["uv"],
                    "setup": ["echo site setup"],
                }
            },
        },
        manifest,
    )
    plan = provision.plan_environments(hf, manifest, variables={"version": "1"})[0]
    assert plan.specifiers == {"version": "1"}
    assert plan.implementation["python"] == "3.12"
    assert plan.implementation["setup"] == ["echo site setup"]
    with pytest.raises(provision.ProvisioningError, match="conflict"):
        provision.plan_environments(
            hf,
            manifest,
            variables={"version": "1"},
            requirements={"provision_test_env": {"version": "2"}},
        )


def test_site_profile_can_reference_builtin_catalogue(catalogue_package, tmp_path):
    profile = tmp_path / "site.yaml"
    write_YAML_file(
        {
            "config": {},
            "provisioning": {
                "source": "builtin://catalogue.yaml",
                "requirements": {"provision_test_env": {"version": "1"}},
            },
        },
        profile,
    )
    result = hf.setup_site("test-site", profile=profile, dry_run=True)
    assert result["environments"][0]["specifiers"] == {"version": "1"}
    assert not (tmp_path / "app-data" / "provisioning").exists()


def test_site_overlay_retains_builtin_and_site_implementation_origins(
    catalogue_package, tmp_path: Path
) -> None:
    from hpcflow.sdk.environments.catalogue import describe_catalogue

    manifest = tmp_path / "selection.yaml"
    (tmp_path / "local.txt").write_bytes(b"local==1 --hash=sha256:abc\n")
    write_YAML_file(
        [
            {
                "name": "provision_test_env",
                "specifiers": {"version": "1"},
                "setup": "echo local",
            }
        ],
        tmp_path / "local.yaml",
    )
    local_uv = {"python": "3.12", "requirements": "local.txt"}
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": "builtin://catalogue.yaml",
            "environments": {
                "provision_test_env": {
                    "specifiers": {"version": "1"},
                    "prefer": ["uv"],
                    "setup": ["echo site setup"],
                    "implementations": {
                        "import": {"source": "<<var:recipe>>"},
                    },
                },
                "parser_env": {
                    "specifiers": {"version": "1", "site": "test"},
                    "prefer": ["uv"],
                    "implementations": {"uv": local_uv},
                },
                "site_tool": {"prefer": ["uv"], "implementations": {"uv": local_uv}},
            },
        },
        manifest,
    )
    inherited, site_variant, new_role = provision.plan_environments(
        hf, manifest, names=["provision_test_env", "parser_env", "site_tool"]
    )
    assert inherited.source == "builtin://catalogue.yaml"
    assert inherited.installation == "shared-python"
    assert inherited.requirements == b"demo==1 --hash=sha256:abc\n"
    assert inherited.implementation["setup"] == ["echo site setup"]
    (overlay,) = provision.plan_environments(
        hf,
        manifest,
        names=["provision_test_env"],
        method="import",
        variables={"recipe": "local.yaml"},
    )
    assert overlay.source == str(manifest)
    assert overlay.installation is None
    assert overlay.implementation["recipe"]["setup"] == "echo local"
    for plan in (site_variant, new_role):
        assert plan.source == str(manifest)
        assert plan.installation is None
        assert plan.requirements == b"local==1 --hash=sha256:abc\n"
    assert site_variant.specifiers == {"version": "1", "site": "test"}
    assert {
        row["name"]: set(row["methods"]) for row in describe_catalogue(hf, str(manifest))
    } == {
        inherited.name: {"uv", "import"},
        site_variant.name: {"uv"},
        new_role.name: {"uv"},
    }


def test_site_overlay_replaces_an_inherited_method(
    catalogue_package, tmp_path: Path
) -> None:
    manifest = tmp_path / "selection.yaml"
    lock = b"site-parser==1 --hash=sha256:abc\n"
    (tmp_path / "local.txt").write_bytes(lock)
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": "builtin://catalogue.yaml",
            "environments": {
                "parser_env": {
                    "implementations": {
                        "uv": {"python": "3.12", "requirements": "local.txt"}
                    }
                },
            },
        },
        manifest,
    )
    (plan,) = provision.plan_environments(hf, manifest)
    assert plan.specifiers == {"version": "1"}
    assert plan.requirements == lock
    assert plan.installation is None


def test_builtin_import_reads_packaged_recipe(catalogue_package, tmp_path):
    result = hf.provision_environments(
        names=["site_solver_env"], root=tmp_path / "managed"
    )
    assert result[0]["status"] == "imported"
    assert hf.envs.get(name="site_solver_env").setup == ("echo solver",)
    assert (
        result[0]["resolution"]["installation"]["definition"]["recipe"]["setup"]
        == "echo solver"
    )


def test_environment_name_aliases_and_ambiguity(monkeypatch):
    legacy = hf.Environment(name="solver_env", specifiers={"version": "1"})
    modern = hf.Environment(name="solver", specifiers={"version": "2"})
    environments = hf.EnvironmentsList([legacy, modern])
    assert environments.get("solver_env") is legacy
    with pytest.raises(ValueError):
        environments.get("solver", version="1")

    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    assert environments.get("solver", version="1") is legacy
    assert environments.get(name="solver_env", version="2") is modern
    assert hf.Environment(name="solver", specifiers={"version": "1"}) in environments
    duplicate = hf.Environment(name="solver", specifiers={"version": "1"})
    ambiguous = hf.EnvironmentsList([legacy, duplicate])
    with pytest.raises(ObjectListMultipleMatchError, match="equivalent"):
        ambiguous.get("solver_env", version="1")
    with pytest.raises(ObjectListMultipleMatchError, match="equivalent"):
        ambiguous.solver


def test_alias_catalogue_and_site_selection(catalogue_package, tmp_path, monkeypatch):
    from hpcflow.sdk.environments.catalogue import describe_catalogue

    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    plans = provision.plan_environments(
        hf,
        names=["provision_test", "provision_test_env"],
        requirements={"provision_test_env": {"version": "1"}},
    )
    assert [plan.name for plan in plans] == ["provision_test"]
    assert {row["name"] for row in describe_catalogue(hf, names=["parser_env"])} == {
        "parser"
    }
    site = tmp_path / "site.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": "builtin://catalogue.yaml",
            "environments": {"parser": {"specifiers": {"version": "1"}}},
        },
        site,
    )
    assert provision.plan_environments(hf, site, names=["parser_env"])[0].name == "parser"
    with pytest.raises(provision.ProvisioningError, match="Multiple equivalent"):
        provision.plan_environments(hf, requirements={"parser": {}, "parser_env": {}})


def test_provision_alias_replaces_legacy_definition(manifest, tmp_path, monkeypatch):
    hf.provision_environments(manifest, prefer=["import"], root=tmp_path / "managed")
    assert hf.envs.get(name="provision_test_env").name == "provision_test_env"

    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    result = hf.provision_environments(
        manifest,
        names=["provision_test_env"],
        prefer=["import"],
        root=tmp_path / "managed",
    )
    assert result[0]["name"] == "provision_test"
    matches = hf.envs.get_all(name="provision_test_env")
    assert len(matches) == 1
    assert matches[0].name == "provision_test"
    assert hf.envs.get(name="provision_test", site="test") is matches[0]


def test_alias_provision_requires_replace_for_different_definition(
    manifest, tmp_path, monkeypatch
):
    hf.save_env(
        hf.Environment(
            name="provision_test_env", specifiers={"site": "test"}, setup="echo old"
        )
    )
    hf._load_template_components("environments")
    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    with pytest.raises(provision.ProvisioningError, match="use --replace"):
        hf.provision_environments(manifest, prefer=["import"], root=tmp_path / "managed")
    hf.provision_environments(
        manifest, prefer=["import"], root=tmp_path / "managed", replace=True
    )
    result = hf.envs.get(name="provision_test_env", site="test")
    assert result.name == "provision_test"
    assert result.setup == ("echo site",)


def test_alias_duplicate_definitions_require_resolution(manifest, tmp_path, monkeypatch):
    for name in ("provision_test", "provision_test_env"):
        hf.save_env(hf.Environment(name=name, specifiers={"site": "test"}, setup=name))
        hf._load_template_components("environments")
    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    with pytest.raises(ObjectListMultipleMatchError, match="equivalent"):
        hf.show_env(name="provision_test", specifiers={"site": "test"})
    with pytest.raises(provision.ProvisioningError, match="Multiple equivalent"):
        hf.provision_environments(
            manifest, prefer=["import"], root=tmp_path / "managed", replace=True
        )
    assert len(hf.envs.get_all(name="provision_test")) == 2


def test_builtin_cli_version_selection(catalogue_package):
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(
        cli,
        [
            "provision",
            "--name",
            "provision_test_env",
            "--specifier",
            "version",
            "2",
            "--dry-run",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)[0]["specifiers"] == {"version": "2"}
    result = CliRunner().invoke(
        cli, ["provision", "--specifier", "version", "2", "--dry-run"]
    )
    assert result.exit_code == 2
    assert "exactly one environment name" in result.output


@pytest.mark.parametrize(
    "reference", ["builtin://../secret", "builtin:///secret", "builtin://C:/secret"]
)
def test_builtin_assets_cannot_escape_package(reference):
    with pytest.raises(provision.ProvisioningError, match="relative paths"):
        provision.plan_environments(hf, reference)


def test_platform_selectors_distinguish_system_and_architecture(monkeypatch):
    from hpcflow.sdk.environments.catalogue import platform_matches

    monkeypatch.setattr("platform.system", lambda: "Linux")
    monkeypatch.setattr("platform.machine", lambda: "aarch64")
    assert platform_matches(["linux-aarch64"])
    assert not platform_matches(["linux-x86_64", "darwin"])


def test_platform_ineligible_backend_is_not_selected(manifest, tmp_path):
    from hpcflow.sdk.core.utils import read_YAML_file

    data = read_YAML_file(manifest)
    data["environments"]["provision_test_env"]["implementations"]["uv"]["platforms"] = [
        "unsupported"
    ]
    write_YAML_file(data, manifest)
    assert provision.plan_environments(hf, manifest)[0].method == "import"


def test_site_setup_applies_to_imported_recipe(manifest, tmp_path):
    from hpcflow.sdk.core.utils import read_YAML_file

    data = read_YAML_file(manifest)
    data["environments"]["provision_test_env"]["setup"] = ["echo modules"]
    write_YAML_file(data, manifest)
    result = hf.provision_environments(manifest, method="import")
    assert hf.envs.get(name="provision_test_env", site="test").setup == (
        "echo modules",
        "echo site",
    )
    assert result[0]["verified"] is False
    assert hf.provision_environments(manifest, method="import")[0]["status"] == "reused"


def test_changing_lock_retains_previous_resolution(manifest, tmp_path, installation):
    first = hf.provision_environments(manifest, root=tmp_path / "managed")[0]
    original = Path(first["resolution_file"]).read_bytes()
    (tmp_path / "python.txt").write_text(
        "changed==2 --hash=sha256:def\n", encoding="utf-8"
    )
    second = hf.provision_environments(manifest, root=tmp_path / "managed", replace=True)[
        0
    ]
    assert first["resolution_file"] != second["resolution_file"]
    assert Path(first["resolution_file"]).read_bytes() == original
    assert Path(second["resolution_file"]).is_file()


def test_installation_identity_uses_lock_content_not_asset_location(
    catalogue_package, tmp_path
):
    first = provision.plan_environments(
        hf, requirements={"provision_test_env": {"version": "1"}}
    )[0]
    definitions = catalogue_package
    definitions["installations"]["shared-python"]["implementations"]["uv"][
        "requirements"
    ] = "relocated.txt"
    (tmp_path / "relocated.txt").write_bytes(first.requirements)
    source = tmp_path / "local-catalogue.yaml"
    write_YAML_file(definitions, source)
    second = provision.plan_environments(
        hf, source, requirements={"provision_test_env": {"version": "1"}}
    )[0]
    assert first.source != second.source
    assert first.fingerprint == second.fingerprint
    assert first.prefix == second.prefix


def test_helper_environment_identity_is_independent_of_application_version(
    catalogue_package, monkeypatch
):
    first = provision.plan_environments(
        hf, requirements={"provision_test_env": {"version": "1"}}
    )[0]
    monkeypatch.setattr(hf, "version", "new-app-version")
    second = provision.plan_environments(
        hf, requirements={"provision_test_env": {"version": "1"}}
    )[0]
    assert first.fingerprint == second.fingerprint


def test_application_environment_identity_tracks_application_version(
    manifest, monkeypatch
):
    first = provision.plan_environments(hf, manifest)[0]
    monkeypatch.setattr(hf, "version", "new-app-version")
    second = provision.plan_environments(hf, manifest)[0]
    assert first.fingerprint != second.fingerprint


def test_cli_reports_record_path_without_dumping_lock_contents(
    manifest, tmp_path, installation
):
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(
        cli,
        [
            "provision",
            "--source",
            str(manifest),
            "--all",
            "--json",
            "--root",
            str(tmp_path / "managed"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert Path(json.loads(result.stdout)[0]["resolution_file"]).is_file()
    assert '"requirements_lock"' not in result.stdout


@pytest.fixture
def editable_project(tmp_path):
    path = tmp_path / "editable project"
    path.mkdir()
    (path / "pyproject.toml").write_text(
        '[project]\nname = "hpcflow"\nversion = "0.5.0"\n', encoding="utf-8"
    )
    return path


def test_editable_dry_run_is_separate_and_has_no_installation_writes(
    manifest, editable_project, tmp_path
):
    root = tmp_path / "managed"
    regular = hf.provision_environments(manifest, root=root, dry_run=True)[0]
    editable = hf.provision_environments(
        manifest, root=root, editable=[editable_project], dry_run=True
    )[0]
    assert regular["prefix"] != editable["prefix"]
    assert editable["development"] is True
    assert editable["editable_sources"][0]["path"] == str(editable_project.resolve())
    assert editable["editable_sources"][0]["mutable"] is True
    assert not root.exists()
    assert hf.provision_environments(manifest, root=root, dry_run=True)[0] == regular


def test_editable_install_checks_dependencies_and_refreshes_on_reuse(
    manifest, editable_project, tmp_path, installation
):
    installer, probe = installation
    options = dict(root=tmp_path / "managed", editable=[editable_project])
    first = hf.provision_environments(manifest, **options)[0]
    commands = [call.args[0] for call in installer.call_args_list]
    assert len(commands) == 4
    assert "sync" in commands[1] and "--require-hashes" in commands[1]
    assert "--no-deps" in commands[2] and commands[2][-2:] == [
        "--editable",
        str(editable_project.resolve()),
    ]
    assert "check" in commands[3]
    assert probe.call_args.kwargs["expected_editable_sources"] == {
        "hpcflow": str(editable_project.resolve())
    }
    assert first["resolution"]["installation"]["development"] is True
    assert first["resolution"]["installation"]["editable_sources"][0]["mutable"] is True
    second = hf.provision_environments(manifest, **options)[0]
    assert second["status"] == "reused"
    assert installer.call_count == 6
    commands = [call.args[0] for call in installer.call_args_list]
    assert sum("venv" in command for command in commands) == 1
    assert sum("sync" in command for command in commands) == 1
    assert "--editable" in commands[-2] and "check" in commands[-1]


def test_editable_dependency_failure_preserves_registered_locked_installation(
    manifest, editable_project, tmp_path, installation
):
    installer, _ = installation
    root = tmp_path / "managed"
    regular = hf.provision_environments(manifest, root=root)[0]
    original_command = (
        hf.envs.get(name="provision_test_env", site="test")
        .executables[0]
        .instances[0]
        .command
    )
    editable_plan = provision.plan_environments(
        hf, manifest, root=root, editable=[editable_project]
    )[0]

    def fail_dependency_check(command):
        if "check" in command:
            raise RuntimeError("incompatible editable dependencies")

    installer.side_effect = fail_dependency_check
    with pytest.raises(RuntimeError, match="incompatible editable"):
        hf.provision_environments(
            manifest, root=root, editable=[editable_project], replace=True
        )
    assert editable_plan.prefix is not None and not editable_plan.prefix.exists()
    assert Path(regular["prefix"]).exists()
    assert (
        hf.envs.get(name="provision_test_env", site="test")
        .executables[0]
        .instances[0]
        .command
        == original_command
    )


def test_editable_project_validation_occurs_before_writes(manifest, tmp_path):
    with pytest.raises(provision.ProvisioningError, match="Python project"):
        hf.provision_environments(manifest, editable=[tmp_path], dry_run=True)
    with pytest.raises(FileNotFoundError):
        hf.provision_environments(manifest, editable=[tmp_path / "missing"], dry_run=True)


def test_editables_reject_non_python_only_plans(manifest, editable_project):
    with pytest.raises(provision.ProvisioningError, match="at least one Python"):
        hf.provision_environments(
            manifest, method="import", editable=[editable_project], dry_run=True
        )


def test_duplicate_distribution_overrides_must_agree(
    manifest, editable_project, tmp_path
):
    other = tmp_path / "other project"
    other.mkdir()
    (other / "pyproject.toml").write_text(
        '[project]\nname = "HPCFlow"\n', encoding="utf-8"
    )
    with pytest.raises(provision.ProvisioningError, match="Two different editable"):
        hf.provision_environments(
            manifest, editable=[editable_project, other], dry_run=True
        )


def test_editable_cli_accepts_repeated_paths(editable_project, monkeypatch):
    provisioner = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provisioner)
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(
        cli,
        [
            "provision",
            "--all",
            "--dry-run",
            "--editable",
            str(editable_project),
            "--editable",
            str(editable_project),
        ],
    )
    assert result.exit_code == 0, result.output
    assert provisioner.call_args.kwargs["editable"] == (
        editable_project,
        editable_project,
    )
    setup = Mock(
        return_value={
            "profile": "test-site.yaml",
            "environments": [],
            "configuration_only": True,
        }
    )
    monkeypatch.setattr(hf, "setup_site", setup)
    result = CliRunner().invoke(
        _make_site_setup_CLI(hf),
        ["test-site", "--editable", str(editable_project), "--dry-run"],
    )
    assert result.exit_code == 0, result.output
    assert setup.call_args.kwargs["editable"] == (editable_project,)


def test_editable_site_without_provisioning_fails_before_config_import(
    editable_project, tmp_path
):
    profile = tmp_path / "site.yaml"
    write_YAML_file({"config": {"machine": "should-not-import"}}, profile)
    before = hf.config.config_file_contents
    with pytest.raises(provision.ProvisioningError, match="site provisioning plan"):
        hf.setup_site("test", profile=profile, editable=[editable_project])
    assert hf.config.config_file_contents == before


def test_editable_provenance_handles_missing_git(editable_project, monkeypatch):
    from hpcflow.sdk.environments.editable import EditableSource

    monkeypatch.setattr(
        "hpcflow.sdk.environments.editable.shutil.which", lambda name: None
    )
    data = EditableSource("hpcflow", editable_project).provenance()
    assert data["mutable"] is True
    assert data["revision"] is None and data["dirty"] is None


def test_editable_site_passes_sources_to_uv_plans(manifest, editable_project, tmp_path):
    profile = tmp_path / "site.yaml"
    write_YAML_file({"config": {}, "provisioning": {"source": manifest.name}}, profile)
    result = hf.setup_site(
        "test-site",
        profile=profile,
        editable=[editable_project],
        root=tmp_path / "managed",
        dry_run=True,
    )
    assert result["environments"][0]["development"] is True
    assert result["environments"][0]["editable_sources"][0]["path"] == str(
        editable_project.resolve()
    )
    assert not (tmp_path / "managed").exists()


def test_editable_sources_only_apply_to_uv_in_mixed_plans(manifest, editable_project):
    from hpcflow.sdk.core.utils import read_YAML_file

    data = read_YAML_file(manifest)
    data["environments"]["docker_solver_env"] = {
        "implementations": {
            "docker": {
                "image": "example/solver@sha256:" + "a" * 64,
                "platform": "linux/amd64",
                "executable": "solver",
                "verify_args": ["--help"],
            }
        }
    }
    write_YAML_file(data, manifest)
    plans = provision.plan_environments(hf, manifest, editable=[editable_project])
    assert any(plan.method == "uv" and plan.editable_sources for plan in plans)
    docker_plan = next(plan for plan in plans if plan.method == "docker")
    assert not docker_plan.editable_sources
    assert "development" not in docker_plan.summary()


@pytest.mark.parametrize(
    "metadata",
    [
        ("pyproject.toml", '[project]\nname = "Example.Package"\n'),
        ("pyproject.toml", '[tool.poetry]\nname = "example_package"\n'),
        ("setup.cfg", "[metadata]\nname = example-package\n"),
        (
            "setup.py",
            'raise RuntimeError("must not run")\nsetup(name="Example_Package")\n',
        ),
    ],
)
def test_generic_editable_distribution_names(metadata, tmp_path):
    from hpcflow.sdk.environments.editable import resolve_sources

    filename, text = metadata
    (tmp_path / filename).write_text(text, encoding="utf-8")
    assert resolve_sources([tmp_path])[0].package == "example-package"
    assert len(resolve_sources([tmp_path, tmp_path])) == 1


def test_editable_order_does_not_change_installation(
    manifest, editable_project, tmp_path
):
    other = tmp_path / "formable"
    other.mkdir()
    (other / "pyproject.toml").write_text(
        '[project]\nname = "formable"\n', encoding="utf-8"
    )
    first = hf.provision_environments(
        manifest, editable=[editable_project, other], dry_run=True
    )[0]
    second = hf.provision_environments(
        manifest, editable=[other, editable_project], dry_run=True
    )[0]
    assert first["fingerprint"] == second["fingerprint"]
    assert {item["package"] for item in first["editable_sources"]} == {
        "formable",
        "hpcflow",
    }


def test_downstream_installation_identity_tracks_sdk_version(manifest, monkeypatch):
    monkeypatch.setattr(hf, "package_name", "matflow")
    first = provision.plan_environments(hf, manifest)[0]
    monkeypatch.setattr(provision.applications, "engine_version", "new-sdk-version")
    second = provision.plan_environments(hf, manifest)[0]
    assert first.fingerprint != second.fingerprint


def test_application_pins_are_rejected_in_dependency_locks(manifest, tmp_path):
    (tmp_path / "python.txt").write_text(
        "hpcflow==0.5.0 --hash=sha256:abc\n", encoding="utf-8"
    )
    with pytest.raises(provision.ProvisioningError, match="out of dependency locks"):
        hf.provision_environments(manifest, dry_run=True)


def test_candidate_wheel_is_recorded_and_reused(manifest, tmp_path, installation):
    wheel = tmp_path / f"hpcflow-{hf.version}-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        archive.writestr(
            f"hpcflow-{hf.version}.dist-info/METADATA",
            f"Name: hpcflow\nVersion: {hf.version}\n",
        )
    first = hf.provision_environments(
        manifest, root=tmp_path / "managed", wheels=[wheel]
    )[0]
    expected = hashlib.sha256(wheel.read_bytes()).hexdigest()
    assert (
        first["resolution"]["installation"]["application_packages"][0]["sha256"]
        == expected
    )
    repeated = hf.provision_environments(
        manifest, root=tmp_path / "managed", wheels=[wheel]
    )[0]
    assert repeated["status"] == "reused"
    assert (
        repeated["resolution"]["installation"]["application_packages"][0]["sha256"]
        == expected
    )


def test_cli_forwards_candidate_wheels(tmp_path, monkeypatch):
    wheel = tmp_path / "candidate.whl"
    wheel.touch()
    provisioner = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provisioner)
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(
        cli, ["provision", "--all", "--wheel", str(wheel), "--dry-run"]
    )
    assert result.exit_code == 0, result.output
    assert provisioner.call_args.kwargs["wheels"] == (wheel,)


def test_site_uv_reuses_builtin_stack_and_adds_native_executables(
    catalogue_package, tmp_path
):
    path = tmp_path / "site-catalogue.yaml"
    definition = {
        "base_installation": "shared-python",
        "setup": ["module load solver"],
        "executables": [
            {
                "label": "solver",
                "instances": [
                    {
                        "command": "solver --input data",
                        "num_cores": 1,
                        "parallel_mode": None,
                    }
                ],
            }
        ],
    }
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {"module_env": {"implementations": {"uv": definition}}},
        },
        path,
    )
    plan = provision.plan_environments(hf, path)[0]
    assert plan.requirements == b"demo==1 --hash=sha256:abc\n"
    assert plan.implementation["requirements"] == "builtin://locks/python.txt"
    environment = plan.provider.get_environment(plan.prefix)
    assert {item.label for item in environment.executables} == {
        "python_script",
        "repl",
        "solver",
    }
    assert environment.setup is not None
    assert environment.setup[0] == "module load solver"
    assert "PATH" in environment.setup[1]
    assert (
        environment.executables.get(label="solver").instances[0].command
        == "solver --input data"
    )
    definition["executables"][0]["instances"][0]["command"] = "other-solver"
    write_YAML_file(
        {
            "schema_version": 1,
            "environments": {"module_env": {"implementations": {"uv": definition}}},
        },
        path,
    )
    assert provision.plan_environments(hf, path)[0].fingerprint != plan.fingerprint


def test_uv_extra_executable_cannot_replace_managed_python(catalogue_package):
    provider = uv.UVProvisioner(
        hf,
        "test",
        {},
        {
            "base_installation": "shared-python",
            "executables": [
                {"label": "python_script", "instances": [{"command": "other-python"}]}
            ],
        },
    )
    with pytest.raises(ValueError, match="cannot replace python_script"):
        provider.prepare("site.yaml", {})


def test_uv_preserves_an_explicit_repl(catalogue_package, tmp_path: Path) -> None:
    provider = uv.UVProvisioner(
        hf,
        "custom",
        {},
        {
            "base_installation": "shared-python",
            "executables": [
                {
                    "label": "repl",
                    "instances": [
                        {"command": "ipython", "num_cores": 1, "parallel_mode": None}
                    ],
                }
            ],
        },
    )
    provider.prepare("site.yaml", {})
    environment = provider.get_environment(tmp_path)
    assert environment.executables.get("repl").instances[0].command == "ipython"


def test_unknown_uv_base_installation_is_rejected(catalogue_package):
    provider = uv.UVProvisioner(hf, "test", {}, {"base_installation": "missing"})
    with pytest.raises(ValueError, match="No built-in UV installation"):
        provider.prepare("site.yaml", {})


@pytest.fixture
def python_suite(tmp_path):
    current = f"{sys.version_info.major}.{sys.version_info.minor}"
    locks = {
        "base.txt": "numpy==1.0 \\\n    --hash=sha256:aa\npandas==2.0 --hash=sha256:p2\n",
        "plot.txt": "numpy==1.0 \\\n    --hash=sha256:bb\nplot==1.0 --hash=sha256:pl\n",
        "new.txt": "numpy==1.0 --hash=sha256:aa\npandas==3.0 --hash=sha256:p3\n",
        "old.txt": "pandas==1.0 --hash=sha256:p1\n",
    }
    for name, content in locks.items():
        (tmp_path / name).write_text(content, encoding="utf-8")

    def uv_env(lock, python="3.12", versions=(current, "3.12")):
        return {
            "implementations": {
                "uv": {
                    "python": python,
                    "python_versions": sorted(set(versions)),
                    "requirements": lock,
                }
            }
        }

    data = {
        "schema_version": 1,
        "environments": {
            "base_env": uv_env("base.txt"),
            "plot_env": uv_env("plot.txt"),
            "new_env": uv_env("new.txt"),
            "old_env": uv_env("old.txt", "3.11", ["3.11"]),
            "native_env": {"implementations": {"import": {"source": "recipes.yaml"}}},
        },
    }
    path = tmp_path / "suite.yaml"
    write_YAML_file(data, path)
    return path


def test_lock_resolution_follows_python_markers():
    lock = (
        b"pandas==3.0 ; python_full_version < '3.13' \\\n    --hash=sha256:p3\n"
        b"pandas==2.0 ; python_full_version >= '3.13' \\\n    --hash=sha256:p2\n"
        b"    # via demo\n"
        b"pytz==1.0 ; python_full_version >= '3.13' --hash=sha256:tz\n"
    )
    assert provision._resolve_lock(lock, provision._marker_environment("3.12.1")) == {
        "pandas": ("pandas==3.0", frozenset({"--hash=sha256:p3"}))
    }
    resolved = provision._resolve_lock(lock, provision._marker_environment("3.13.0"))
    assert {name: item[0] for name, item in resolved.items()} == {
        "pandas": "pandas==2.0",
        "pytz": "pytz==1.0",
    }


def test_minimal_partition_finds_fewest_groups():
    # Greedy first-fit would need three groups for this order.
    conflicts = {(0, 1), (2, 3), (0, 3)}
    groups = provision._minimal_partition(
        4, lambda a, b: (min(a, b), max(a, b)) not in conflicts
    )
    assert len(groups) == 2


def test_uv_subclasses_must_opt_in_to_python_only():
    class Native(uv.UVProvisioner):
        pass

    class Python(uv.UVProvisioner):
        python_only = True

    assert uv.UVProvisioner.python_only and Python.python_only
    assert not Native.python_only


def test_all_python_uses_fewest_managed_installations(python_suite, tmp_path):
    plans = {
        plan.name: plan
        for plan in provision.plan_environments(
            hf, python_suite, python_only=True, root=tmp_path / "managed"
        )
    }
    assert set(plans) == {"base_env", "plot_env", "new_env", "old_env"}
    base, plot = plans["base_env"], plans["plot_env"]
    assert base.fingerprint == plot.fingerprint and base.prefix == plot.prefix
    assert base.shared_by == ("base_env", "plot_env")
    assert base.requirements == (
        b"numpy==1.0 \\\n    --hash=sha256:aa \\\n    --hash=sha256:bb\n"
        b"pandas==2.0 \\\n    --hash=sha256:p2\n"
        b"plot==1.0 \\\n    --hash=sha256:pl\n"
    )
    assert plans["new_env"].fingerprint != base.fingerprint
    assert plans["old_env"].fingerprint not in {
        base.fingerprint,
        plans["new_env"].fingerprint,
    }
    assert not any(plan.current_environment for plan in plans.values())


def test_setup_includes_catalogue_python_environments(python_suite: Path, tmp_path: Path):
    profile = tmp_path / "site.yaml"
    write_YAML_file({"config": {}, "provisioning": {"source": "selection.yaml"}}, profile)
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": python_suite.name,
            "environments": {
                "new_env": {
                    "prefer": ["import"],
                    "implementations": {"import": {"source": "site-recipes.yaml"}},
                }
            },
        },
        tmp_path / "selection.yaml",
    )
    write_YAML_file(
        [{"name": "new_env", "setup": "echo site"}], tmp_path / "site-recipes.yaml"
    )
    root = tmp_path / "managed"
    result = hf.setup_site("test-site", profile=profile, root=root, dry_run=True)
    plans = {plan["name"]: plan for plan in result["environments"]}
    assert len(plans) == len(result["environments"])
    assert set(plans) == {"base_env", "plot_env", "new_env", "old_env"}
    assert plans["new_env"]["method"] == "import"
    assert plans["new_env"]["prefix"] is None
    assert plans["base_env"]["prefix"] == plans["plot_env"]["prefix"]
    assert set(plans["base_env"]["shared_by"]) == {"base_env", "plot_env"}
    assert plans["old_env"]["prefix"] != plans["base_env"]["prefix"]
    assert not root.exists()


def test_conflicting_named_environments_suggest_all_python(python_suite):
    with pytest.raises(provision.ProvisioningError, match="--all-python"):
        provision.plan_environments(
            hf, python_suite, names=["base_env", "new_env"], use_current=True
        )


def test_use_current_installs_largest_compatible_group(
    python_suite, tmp_path, monkeypatch
):
    monkeypatch.setattr(sys, "base_prefix", "base-interpreter")
    plans = {
        plan.name: plan
        for plan in provision.plan_environments(
            hf,
            python_suite,
            python_only=True,
            use_current=True,
            root=tmp_path / "managed",
        )
    }
    current = [name for name, plan in plans.items() if plan.current_environment]
    assert current == ["base_env", "plot_env"]
    for name in current:
        assert plans[name].prefix == Path(sys.prefix)
        assert plans[name].application_packages == ()
        assert plans[name].provider.interpreter == Path(sys.executable)
    assert plans["new_env"].prefix.is_relative_to(tmp_path / "managed")
    assert plans["old_env"].prefix.is_relative_to(tmp_path / "managed")
    with pytest.raises(provision.ProvisioningError, match="not supported"):
        provision.plan_environments(
            hf, python_suite, names=["base_env", "old_env"], use_current=True
        )


def test_use_current_refuses_base_interpreter(python_suite, monkeypatch):
    monkeypatch.setattr(sys, "base_prefix", sys.prefix)
    monkeypatch.delenv("CONDA_PREFIX", raising=False)
    with pytest.raises(provision.ProvisioningError, match="base interpreter"):
        provision.plan_environments(
            hf, python_suite, names=["base_env"], use_current=True
        )


def test_use_current_installs_lock_without_new_environment(
    python_suite, tmp_path, installation, monkeypatch
):
    monkeypatch.setattr(sys, "base_prefix", "base-interpreter")
    installer, _ = installation
    hf.provision_environments(
        python_suite, names=["base_env"], use_current=True, root=tmp_path / "managed"
    )
    commands = [call.args[0] for call in installer.call_args_list]
    assert not any("venv" in command for command in commands)
    install = next(command for command in commands if "install" in command)
    assert install[install.index("--python") + 1] == sys.executable
    assert "--require-hashes" in install
    assert not any(str(item).endswith(".whl") for item in install)


@pytest.mark.parametrize(
    "arguments,message",
    [
        (["--all-python", "--name", "base_env"], "not more than one"),
        (["--all", "--all-python"], "only one of"),
        (["--use-current"], "use the current"),
    ],
)
def test_cli_all_python_and_use_current_validation(arguments, message):
    result = CliRunner().invoke(_make_env_CLI(hf)[0], ["provision", *arguments])
    assert result.exit_code == 2 and message in result.output, result.output
