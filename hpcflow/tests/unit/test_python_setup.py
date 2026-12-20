from pathlib import Path
import sys
from unittest.mock import Mock

from click.testing import CliRunner
import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.cli import _make_env_CLI
from hpcflow.sdk.core.errors import EnvironmentAlreadyExists
from hpcflow.sdk.utils.envs import python_path_setup


@pytest.fixture
def python_setup(monkeypatch, modifiable_config):
    hf.reload_template_components(warn=False)
    monkeypatch.setattr(hf, "get_env_setup", lambda shell: ["activate current-python"])


def test_repeated_setup_preserves_files(python_setup, monkeypatch, capsys):
    hf.env_configure_python(save=True)
    path = hf.envs.get(name="python_env").source_file
    original = path.read_bytes()
    configuration = hf.config.config_file_contents
    save = Mock(wraps=hf.save_env)
    monkeypatch.setattr(hf, "save_env", save)
    hf.env_configure_python(save=True)
    assert "already configured; no changes made" in capsys.readouterr().out
    save.assert_not_called()
    assert path.read_bytes() == original
    assert hf.config.config_file_contents == configuration


def test_python_setup_puts_selected_interpreter_on_path(python_setup) -> None:
    python = hf.env_configure_python(save=True)[0]
    command = python.executables.get("repl").instances[0].command
    path_entry = python_path_setup(hf.config.default_shell, Path(sys.executable))
    assert str(sys.executable) in command
    assert path_entry in (python.setup or ())


def test_python_setup_resolves_legacy_names_without_duplicate_definitions(
    python_setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    (environment,) = hf.env_configure_python(names=["python_env"])
    assert environment.name == "python"
    with monkeypatch.context() as patches:
        patches.setattr(hf, "environment_name_suffix", None)
        hf.env_configure_python(save=True)
    path = hf.envs.get(name="python_env").source_file
    assert isinstance(path, Path)
    original = path.read_bytes()
    hf.env_configure_python(save=True)
    assert path.read_bytes() == original
    assert hf.envs.get(name="python").name == "python_env"

    hf.env_configure_python(save=True, replace=True)
    assert hf.envs.get(name="python_env").name == "python"


@pytest.mark.parametrize("change", ["setup", "executable", "secrets"])
def test_changed_setup_requires_explicit_replace(python_setup, monkeypatch, change):
    hf.env_configure_python(save=True)
    path = hf.envs.get(name="python_env").source_file
    original = path.read_bytes()
    kwargs = {}
    if change == "setup":
        monkeypatch.setattr(hf, "get_env_setup", lambda shell: ["activate other-python"])
    elif change == "executable":
        monkeypatch.setattr(
            "hpcflow.sdk.app.get_env_py_exe", lambda shell: "other-python"
        )
    else:
        kwargs["secrets"] = ["ACCESS_TOKEN"]
    with pytest.raises(EnvironmentAlreadyExists):
        hf.env_configure_python(save=True, **kwargs)
    assert path.read_bytes() == original
    hf.env_configure_python(save=True, replace=True, **kwargs)
    assert path.read_bytes() != original
    # The replaced definition is also repeatable.
    hf.env_configure_python(save=True, **kwargs)


def test_multi_environment_conflict_does_not_partly_save(python_setup, monkeypatch):
    hf.env_configure_python(save=True, python_env=False, names=["z"])
    path = hf.envs.get(name="z_env").source_file
    original = path.read_bytes()
    monkeypatch.setattr(hf, "get_env_setup", lambda shell: ["activate other-python"])
    with pytest.raises(EnvironmentAlreadyExists):
        hf.env_configure_python(save=True, python_env=False, names=["a", "z"])
    assert not hf.envs.get_all(name="a")
    assert path.read_bytes() == original


def test_python_setup_cli_can_be_repeated(python_setup):
    cli, _ = _make_env_CLI(hf)
    first = CliRunner().invoke(cli, ["setup", "python"])
    assert first.exit_code == 0, first.output
    second = CliRunner().invoke(cli, ["setup", "python"])
    assert second.exit_code == 0, second.output
    assert "already configured" in second.output


def test_save_env_itself_still_rejects_duplicates(python_setup):
    environment = hf.env_configure_python(save=True)[0]
    with pytest.raises(EnvironmentAlreadyExists):
        hf.save_env(environment)


@pytest.mark.parametrize("use_file_name", [False, True])
def test_changing_destination_still_requires_replace(
    python_setup, tmp_path, use_file_name
):
    hf.env_configure_python(save=True)
    destination = tmp_path / "different.yaml"
    kwargs = (
        {"file_name": destination.name}
        if use_file_name
        else {"env_source_file": destination}
    )
    with pytest.raises(EnvironmentAlreadyExists):
        hf.env_configure_python(save=True, **kwargs)
    assert not destination.exists()
