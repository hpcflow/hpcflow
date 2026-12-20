from pathlib import Path
from unittest.mock import Mock

from click.testing import CliRunner
import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.cli import _make_env_CLI
from hpcflow.sdk.core.warnings import DeprecationWarning_


@pytest.mark.parametrize("remote", [False, True])
def test_import_env_from_file_selects_before_substitution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, remote: bool, modifiable_config
) -> None:
    source = tmp_path / "envs.yaml"
    source.write_text(
        """\
- name: damask_env
  specifiers:
    version: "3.1.0"
    build: ib
  setup: |
    IMG_PATH="<<var:sif_path>>"
  executables:
    - label: damask_grid
      instances:
        - parallel_mode:
          command: singularity exec "<<var:sif_path>>" DAMASK_grid
          num_cores: 1
- name: damask_env
  specifiers:
    version: "3.2.0"
  setup: "<<var:another_recipe_variable>>"
""",
        encoding="utf-8",
        newline="\n",
    )
    saved_path = tmp_path / "configured_envs.yaml"
    save_env = Mock(return_value=saved_path)
    monkeypatch.setattr(hf, "save_env", save_env)
    monkeypatch.setattr(hf, "remote_import_dir", tmp_path.as_uri())
    if remote:
        hf.config.set("remote_import_dir", str(tmp_path))
        monkeypatch.setattr(hf, "remote_import_dir", "memory://unused-app-default")

    with pytest.warns(DeprecationWarning_, match="import_env_from_file"):
        result = hf.import_env_from_file(
            source.name if remote else source,
            "damask_env",
            specifiers={"version": "3.1.0", "build": "ib"},
            variables={"sif_path": "/containers/damask.sif"},
            remote=remote,
        )

    assert result == saved_path
    imported_env = save_env.call_args.args[0]
    assert imported_env.setup == ('IMG_PATH="/containers/damask.sif"',)
    assert (
        imported_env.executables[0].instances[0].command
        == 'singularity exec "/containers/damask.sif" DAMASK_grid'
    )


@pytest.mark.parametrize(
    ("definitions", "specifiers", "message"),
    [
        (
            '- name: damask_env\n  specifiers: {version: "3.1.0"}\n',
            {"version": "3.2.0"},
            "No environment named",
        ),
        (
            '- name: damask_env\n  specifiers: {version: "3.1.0", build: ib}\n'
            '- name: damask_env\n  specifiers: {version: "3.1.0", build: cpu}\n',
            {"version": "3.1.0"},
            "Multiple environments named",
        ),
    ],
)
def test_import_env_from_file_requires_unique_match(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    definitions: str,
    specifiers: dict[str, str],
    message: str,
) -> None:
    source = tmp_path / "envs.yaml"
    source.write_text(definitions, encoding="utf-8", newline="\n")
    save_env = Mock()
    monkeypatch.setattr(hf, "save_env", save_env)

    with pytest.raises(ValueError, match=message), pytest.warns(DeprecationWarning_):
        hf.import_env_from_file(source, "damask_env", specifiers=specifiers)
    save_env.assert_not_called()


@pytest.mark.parametrize("remote", [False, True])
def test_deprecated_env_import_cli_forwards_to_provision_from_file(
    remote: bool, monkeypatch: pytest.MonkeyPatch, modifiable_config
) -> None:
    provision = Mock(return_value=[])
    monkeypatch.setattr(hf, "provision_environments", provision)
    import_dir = "github://hpcflow:matflow-configs@main"
    hf.config.set("remote_import_dir", import_dir)
    file_path = "environments/cambridge-CSD3-damask.yaml"
    result = CliRunner().invoke(
        _make_env_CLI(hf)[0],
        [
            "import",
            *(["--remote"] if remote else []),
            file_path if remote else f"{import_dir}/{file_path}",
            "--name",
            "damask_env",
            "--specifier",
            "version",
            "3.1.0",
            "--var",
            "sif_path",
            "/containers/damask.sif",
        ],
    )

    assert result.exit_code == 0, result.output
    assert "--from-file" in result.output
    assert provision.call_args.args == (f"from-file:{import_dir}/{file_path}",)
    options = provision.call_args.kwargs
    assert options["names"] == ("damask_env",)
    assert options["requirements"] == {"damask_env": {"version": "3.1.0"}}
    assert options["variables"] == {"sif_path": "/containers/damask.sif"}
    assert options["replace"] is False


@pytest.mark.parametrize(
    "file_path",
    ["environments/cambridge-CSD3.yaml", r"environments\cambridge-CSD3.yaml"],
)
def test_remote_import_path(file_path: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hf, "remote_import_dir", "github://hpcflow:matflow-configs@main/")
    assert hf.resolve_import_path(file_path, remote=True) == (
        "github://hpcflow:matflow-configs@main/environments/cambridge-CSD3.yaml"
    )


def test_remote_import_requires_configured_directory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(hf, "remote_import_dir", None)
    with pytest.raises(ValueError, match="no remote import directory"):
        hf.resolve_import_path("site.yaml", remote=True)
    assert hf.resolve_import_path("site.yaml") == "site.yaml"


@pytest.mark.parametrize(
    "file_path",
    ["https://example.com/site.yaml", "/site.yaml", r"C:\site.yaml", "../site.yaml"],
)
def test_remote_import_requires_relative_path(
    file_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hf, "remote_import_dir", "github://hpcflow:matflow-configs@main")
    with pytest.raises(ValueError, match="path relative to the import directory"):
        hf.resolve_import_path(file_path, remote=True)
