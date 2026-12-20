"""Catalogue defaults and read-only provisioning discovery through the CLI."""

import json
from pathlib import Path
from unittest.mock import Mock

from click.testing import CliRunner
import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.cli import _make_env_CLI
from hpcflow.sdk.core.utils import write_YAML_file
from hpcflow.sdk.environments import plan_environments, ProvisioningError
from hpcflow.sdk.environments.catalogue import describe_catalogue, select_definitions


@pytest.mark.parametrize("selection", [("python",), ("python_env",), ("--all-python",)])
def test_builtin_python_provisioning(
    selection: tuple[str, ...], tmp_path: Path, modifiable_config: None
) -> None:
    root = tmp_path / "not-created"
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(
        command, ["provision", *selection, "--dry-run", "--json", "--root", str(root)]
    )
    assert result.exit_code == 0, result.output
    (item,) = json.loads(result.output)
    assert item["name"] == "python"
    assert item["method"] == "uv"
    assert not root.exists()


@pytest.fixture
def catalogue(tmp_path, modifiable_config, monkeypatch):
    monkeypatch.setattr(hf, "_user_data_dir", tmp_path / "app-data")
    (tmp_path / "python.txt").write_text("demo==1 --hash=sha256:abc\n")
    variants = [
        {
            "specifiers": {"version": version, "build": "serial"},
            "implementations": {"uv": {"python": "3.12", "requirements": "python.txt"}},
        }
        for version in ("2.0", "3.0")
    ]
    variants[1]["default"] = True
    data = {"schema_version": 1, "environments": {"versioned_env": variants}}
    path = tmp_path / "catalogue.yaml"
    write_YAML_file(data, path)
    return path, data


def test_explicit_default_is_selected_without_constraints(catalogue):
    path, data = catalogue
    plan = plan_environments(hf, path)[0]
    assert plan.specifiers["version"] == "3.0"
    explicit = plan_environments(
        hf, path, requirements={"versioned_env": {"version": "3.0"}}
    )[0]
    assert plan.fingerprint == explicit.fingerprint
    assert "default" not in plan.implementation
    data["environments"]["versioned_env"][0]["default"] = True
    data["environments"]["versioned_env"][1]["default"] = False
    write_YAML_file(data, path)
    assert plan_environments(hf, path)[0].specifiers["version"] == "2.0"


def test_explicit_and_partial_specifiers_do_not_fall_back_to_default(catalogue):
    path, _ = catalogue
    selected = plan_environments(
        hf, path, requirements={"versioned_env": {"version": "2.0"}}
    )
    assert selected[0].specifiers["version"] == "2.0"
    with pytest.raises(ProvisioningError, match="found 2"):
        plan_environments(hf, path, requirements={"versioned_env": {"build": "serial"}})
    with pytest.raises(ProvisioningError, match="found 0"):
        plan_environments(
            hf, path, requirements={"versioned_env": {"version": "missing"}}
        )


@pytest.mark.parametrize(
    "invalid,message", [(True, "multiple defaults"), ("yes", "boolean")]
)
def test_invalid_default_tags_are_rejected(catalogue, invalid, message):
    path, data = catalogue
    data["environments"]["versioned_env"][0]["default"] = invalid
    write_YAML_file(data, path)
    with pytest.raises(ProvisioningError, match=message):
        plan_environments(hf, path)


def test_no_default_stays_ambiguous_and_manifest_selection_wins(catalogue, tmp_path):
    path, data = catalogue
    data["environments"]["versioned_env"][1].pop("default")
    write_YAML_file(data, path)
    with pytest.raises(ProvisioningError, match="found 2"):
        plan_environments(hf, path)
    selection = tmp_path / "selected.yaml"
    write_YAML_file(
        {
            "schema_version": 1,
            "catalogue": path.name,
            "environments": {
                "versioned_env": {"specifiers": {"version": "2.0"}},
            },
        },
        selection,
    )
    assert plan_environments(hf, selection)[0].specifiers["version"] == "2.0"
    assert len(describe_catalogue(hf, str(selection))) == 1


def _add_open_variant(path, data, implementations=None):
    data["environments"]["versioned_env"].append(
        {
            "accept_specifiers": ["version"],
            "specifiers": {"build": "serial"},
            "implementations": implementations
            or {"uv": {"python": "3.13", "requirements": "python.txt"}},
        }
    )
    write_YAML_file(data, path)


def test_accepted_specifier_is_supplied_by_request(catalogue):
    path, data = catalogue
    _add_open_variant(path, data)
    plan = plan_environments(
        hf, path, requirements={"versioned_env": {"version": "9.9"}}
    )[0]
    assert plan.specifiers == {"version": "9.9", "build": "serial"}
    assert plan.implementation["python"] == "3.13"
    # Variants defining the requested value, and the default, take precedence.
    exact = plan_environments(
        hf, path, requirements={"versioned_env": {"version": "2.0"}}
    )[0]
    assert exact.implementation["python"] == "3.12"
    assert plan_environments(hf, path)[0].specifiers["version"] == "3.0"
    with pytest.raises(ProvisioningError, match="found 0"):
        plan_environments(hf, path, requirements={"versioned_env": {"other": "x"}})


def test_method_selects_between_matching_variants(catalogue):
    path, data = catalogue
    _add_open_variant(path, data, {"docker": {"image": "solver"}})
    definitions = select_definitions(hf, str(path), (), {}, {}, method="docker")
    assert definitions[0][1]["specifiers"] == {"build": "serial"}
    definitions = select_definitions(
        hf, str(path), (), {"versioned_env": {"version": "3.0"}}, {}, method="docker"
    )
    assert definitions[0][1]["specifiers"] == {"version": "3.0", "build": "serial"}
    assert "docker" in definitions[0][1]["implementations"]
    # A method no variant offers leaves the usual selection unchanged.
    definitions = select_definitions(hf, str(path), (), {}, {}, method="micromamba")
    assert definitions[0][1]["specifiers"]["version"] == "3.0"


@pytest.mark.parametrize("accepted", [["build"], ["method"], "version"])
def test_invalid_accept_specifiers_are_rejected(catalogue, accepted):
    path, data = catalogue
    data["environments"]["versioned_env"][0]["accept_specifiers"] = accepted
    write_YAML_file(data, path)
    with pytest.raises(ProvisioningError, match="accept_specifiers"):
        plan_environments(hf, path)


def test_show_lists_accepted_specifiers(catalogue, monkeypatch):
    path, data = catalogue
    _add_open_variant(path, data)
    monkeypatch.setenv("COLUMNS", "200")
    result = CliRunner().invoke(
        _make_env_CLI(hf)[0], ["provision", "--source", str(path), "--show"]
    )
    assert result.exit_code == 0, result.output
    assert "build=serial, version=<any>" in result.output



def test_show_marks_external_methods(catalogue, monkeypatch):
    path, data = catalogue
    data["environments"]["versioned_env"][1]["implementations"]["import"] = {
        "environment": {"name": "versioned_env"}
    }
    write_YAML_file(data, path)
    monkeypatch.setenv("COLUMNS", "200")
    result = CliRunner().invoke(
        _make_env_CLI(hf)[0], ["provision", "--source", str(path), "--show"]
    )
    assert result.exit_code == 0, result.output
    assert "import (external), uv" in result.output
    assert "uv (external)" not in result.output
    assert "(external) Uses existing software in place" in result.output


def test_cli_in_place_is_passed_and_incompatible_with_show(monkeypatch):
    provision = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provision)
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(command, ["provision", "solver_env", "--in-place"])
    assert result.exit_code == 0, result.output
    assert provision.call_args.kwargs["in_place"] is True
    assert (
        CliRunner().invoke(command, ["provision", "--show", "--in-place"]).exit_code == 2
    )



def test_from_file_imports_selected_definition_as_external(tmp_path, modifiable_config):
    from hpcflow.sdk.environments import _reprovision_command, apply_plan
    from hpcflow.sdk.environments.catalogue import from_file_source

    definitions = [
        {
            "name": "file_solver_env",
            "specifiers": {"version": version},
            "executables": [
                {
                    "label": "solver",
                    "instances": [
                        {
                            "command": f"<<var:solver_dir>>/solver-{version}",
                            "num_cores": 1,
                            "parallel_mode": None,
                        }
                    ],
                }
            ],
        }
        for version in ("1", "2")
    ]
    path = tmp_path / "envs.yaml"
    write_YAML_file(definitions, path)
    source = from_file_source(path)
    with pytest.raises(ProvisioningError, match="found 2"):
        plan_environments(hf, source, names=["file_solver_env"])
    (plan,) = plan_environments(
        hf,
        source,
        requirements={"file_solver_env": {"version": "2"}},
        variables={"solver_dir": "/opt"},
    )
    assert plan.summary()["managed"] is False
    try:
        apply_plan(hf, plan)
        environment = hf.envs.get(name="file_solver_env")
        command = environment.executables[0].instances[0].command
        assert command == "/opt/solver-2"
        assert not environment.provisioning_managed
        record = environment.provisioning
        assert "--from-file" in _reprovision_command(hf, environment, record)
    finally:
        hf._environments = None


def test_cli_from_file_resolves_path_and_rejects_source(tmp_path, monkeypatch):
    provision = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provision)
    monkeypatch.chdir(tmp_path)
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(
        command, ["provision", "solver_env", "--from-file", "envs.yaml"]
    )
    assert result.exit_code == 0, result.output
    assert provision.call_args.args == ("from-file:" + str(tmp_path / "envs.yaml"),)
    result = CliRunner().invoke(
        command,
        ["provision", "solver_env", "--from-file", "envs.yaml", "--source", "x.yaml"],
    )
    assert result.exit_code == 2 and "not both" in result.output


def test_cli_positional_names_use_builtin_source_and_alias_still_works(monkeypatch):
    provision = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provision)
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(
        command, ["provision", "first_env", "--name", "second_env", "--dry-run"]
    )
    assert result.exit_code == 0, result.output
    assert provision.call_args.args == ("builtin://catalogue.yaml",)
    assert provision.call_args.kwargs["names"] == ("first_env", "second_env")
    result = CliRunner().invoke(
        command, ["provision", "first_env", "--specifier", "version", "3"]
    )
    assert result.exit_code == 0, result.output
    assert provision.call_args.kwargs["requirements"] == {"first_env": {"version": "3"}}


def test_cli_all_and_no_arguments_are_explicit(monkeypatch):
    provision = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provision)
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(command, ["provision"])
    assert result.exit_code == 0 and "--show" in result.output
    provision.assert_not_called()
    result = CliRunner().invoke(
        command, ["provision", "--source", "selected.yaml", "--all", "--dry-run"]
    )
    assert result.exit_code == 0, result.output
    assert provision.call_args.args == ("selected.yaml",)
    assert provision.call_args.kwargs["names"] == ()
    assert CliRunner().invoke(command, ["provision", "some_env", "--all"]).exit_code == 2


def test_show_and_info_never_plan_install_read_locks_or_bootstrap(
    catalogue, tmp_path, monkeypatch
):
    path, _ = catalogue
    path.with_name("python.txt").unlink()
    provision = Mock(
        side_effect=AssertionError("read-only operation planned an installation")
    )
    monkeypatch.setattr(hf, "provision_environments", provision)
    monkeypatch.setattr(
        "subprocess.run", Mock(side_effect=AssertionError("runtime called"))
    )
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(command, ["provision", "--source", str(path), "--show"])
    assert result.exit_code == 0, result.output
    assert "versioned" in result.output and "3.0" in result.output
    root = tmp_path / "not-created"
    result = CliRunner().invoke(command, ["provision", "--info", "--root", str(root)])
    assert result.exit_code == 0, result.output
    info = json.loads(result.output)
    assert info["provisioning_root"] == str(root)
    assert info["uv_executable"].startswith(str(root / "tools" / "uv"))
    assert info["python_environments"].endswith("uv-<fingerprint>")
    assert not root.exists()
    provision.assert_not_called()


def test_show_missing_builtin_catalogue_has_actionable_error(monkeypatch):
    monkeypatch.setattr(hf, "env_implementations_dir", "data.missing")
    command = _make_env_CLI(hf)[0]
    result = CliRunner().invoke(command, ["provision", "--show"])
    assert result.exit_code == 1
    assert (
        "No built-in provisioning catalogue was found for application 'hpcflow'."
        in result.output
    )
    assert "Use --source to provide one." in result.output
    assert "Traceback" not in result.output


def test_all_preflights_missing_variables_before_installing(catalogue, monkeypatch):
    path, data = catalogue
    data["environments"]["needs_input"] = {
        "implementations": {
            "uv": {
                "python": "3.12",
                "requirements": "python.txt",
                "setup": ["<<var:missing>>"],
            }
        }
    }
    write_YAML_file(data, path)
    apply = Mock(side_effect=AssertionError("partial installation"))
    monkeypatch.setattr("hpcflow.sdk.environments.apply_plan", apply)
    result = CliRunner().invoke(
        _make_env_CLI(hf)[0], ["provision", "--source", str(path), "--all"]
    )
    assert result.exit_code == 1 and "missing" in result.output
    apply.assert_not_called()
