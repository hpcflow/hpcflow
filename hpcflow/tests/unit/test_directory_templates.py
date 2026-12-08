"""Directory templates work through shared loaders, the API and the CLI."""

import json
from pathlib import Path

import pytest
from ruamel.yaml import YAML

from hpcflow.app import app as hf
from hpcflow.sdk.core.utils import resolve_workflow_template_path


@pytest.fixture
def template_directory(tmp_path):
    directory = tmp_path / "example with spaces"
    directory.mkdir()
    (directory / "local.py").write_text(
        'def local():\n    print("LOCAL_BUNDLE_SCRIPT")\n'
    )
    data = {
        "template_components": {
            "task_schemas": [
                {
                    "objective": "local",
                    "actions": [
                        {
                            "script": "<<script:local.py>>",
                            "script_exe": "python_script",
                            "environments": [{"environment": "python_env"}],
                        }
                    ],
                }
            ]
        },
        "tasks": [{"schema": "local"}],
    }
    return directory, data


@pytest.mark.parametrize("suffix", ["yaml", "yml", "json", "jsonc"])
def test_directory_loaders_preserve_source_for_scripts(
    template_directory, suffix, tmp_path, monkeypatch
):
    directory, data = template_directory
    source = directory / f"{directory.name}.{suffix}"
    source.write_text(json.dumps(data))  # JSON is valid YAML too.
    monkeypatch.chdir(directory)
    template = hf.WorkflowTemplate.from_file(".")
    assert template.name == directory.name
    assert template.source_file == str(source)
    assert template.script_base_dir == directory
    loader = (
        hf.WorkflowTemplate.from_JSON_file
        if suffix.startswith("json")
        else hf.WorkflowTemplate.from_YAML_file
    )
    assert loader(directory).source_file == str(source)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    wf = hf.make_workflow(
        directory, path=tmp_path, name="made", store="json", status=False
    )
    wf.add_submission()
    scripts = list((wf.artifacts_path / "submissions/0/scripts").glob("*.py"))
    assert any("LOCAL_BUNDLE_SCRIPT" in file.read_text() for file in scripts)


def test_directory_requires_matching_unambiguous_filename(tmp_path):
    directory = tmp_path / "demo"
    directory.mkdir()
    (directory / "different.yaml").write_text("tasks: []")
    with pytest.raises(ValueError, match="found none"):
        hf.WorkflowTemplate.from_file(directory)
    for suffix in ("yaml", "yml"):
        (directory / f"demo.{suffix}").write_text("tasks: []")
    with pytest.raises(ValueError, match="found demo.yaml, demo.yml"):
        hf.WorkflowTemplate.from_file(directory)


def test_explicit_format_narrows_candidates(tmp_path):
    directory = tmp_path / "demo"
    directory.mkdir()
    for suffix in ("yaml", "json"):
        (directory / f"demo.{suffix}").write_text('{"tasks": []}')
    with pytest.raises(ValueError, match="exactly one"):
        hf.WorkflowTemplate.from_file(directory)
    assert hf.WorkflowTemplate.from_file(directory, "json").source_file.endswith(
        "demo.json"
    )
    assert hf.WorkflowTemplate.from_file(directory / "demo.yaml").source_file.endswith(
        "demo.yaml"
    )
    url = "https://example.test/demo.yaml"
    assert resolve_workflow_template_path(url) == url


def test_cli_make_accepts_directory(template_directory, cli_runner, tmp_path):
    directory, data = template_directory
    with (directory / f"{directory.name}.yaml").open("w") as file:
        YAML().dump(data, file)
    result = cli_runner(
        [
            "make",
            str(directory),
            "--path",
            str(tmp_path),
            "--name",
            "cli-made",
            "--name-no-timestamp",
            "--store",
            "json",
        ]
    )
    assert result.exit_code == 0, result.output or str(result.exception)
    assert hf.Workflow(tmp_path / "cli-made").template.script_base_dir == directory
