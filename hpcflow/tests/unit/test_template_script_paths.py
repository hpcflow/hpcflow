import json
from pathlib import Path

import pytest
from ruamel.yaml import YAML

from hpcflow.app import app as hf


@pytest.mark.parametrize("format", ["yaml", "json"])
@pytest.mark.parametrize("combine", [False, True])
def test_template_snippets_follow_template_after_chdir_and_reopen(
    tmp_path, monkeypatch, reload_template_components, format, combine
):
    directory = tmp_path / "template with spaces"
    directory.mkdir()
    (directory / "local_script.py").write_text(
        'def local_script():\n    print("FROM_TEMPLATE_DIRECTORY")\n', encoding="utf-8"
    )
    data = {
        "name": "portable_snippet",
        "resources": {"any": {"combine_scripts": combine}},
        "template_components": {
            "task_schemas": [
                {
                    "objective": "portable_snippet",
                    "actions": [
                        {
                            "script": "<<script:local_script.py>>",
                            "script_exe": "python_script",
                            "environments": [{"environment": "python_env"}],
                        }
                    ],
                }
            ]
        },
        "tasks": [{"schema": "portable_snippet"}],
    }
    source = directory / f"workflow.{format}"
    if format == "json":
        source.write_text(json.dumps(data), encoding="utf-8")
        loader = hf.WorkflowTemplate.from_JSON_file
    else:
        with source.open("w", encoding="utf-8") as stream:
            YAML().dump(data, stream)
        loader = hf.WorkflowTemplate.from_YAML_file
    monkeypatch.chdir(tmp_path)
    template = loader(source.relative_to(tmp_path))
    assert template.source_file == str(source)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "local_script.py").write_text("WRONG_SOURCE", encoding="utf-8")
    monkeypatch.chdir(elsewhere)
    workflow = hf.Workflow.from_template(template, path=tmp_path, store="json")
    workflow = hf.Workflow(workflow.path)
    workflow.add_submission()
    scripts = list((workflow.artifacts_path / "submissions/0/scripts").glob("*.py"))
    assert scripts
    contents = "\n".join(path.read_text(encoding="utf-8") for path in scripts)
    assert "FROM_TEMPLATE_DIRECTORY" in contents
    assert "WRONG_SOURCE" not in contents


def test_builtin_snippets_keep_precedence(tmp_path, monkeypatch):
    builtin = tmp_path / "builtin.py"
    monkeypatch.setitem(hf.scripts, "builtin.py", builtin)
    assert (
        hf.Action.get_snippet_script_path(
            "<<script:builtin.py>>", base_dir=tmp_path / "local"
        )
        == builtin
    )
    assert (
        hf.Action.get_snippet_script_path(
            "<<script:./builtin.py>>", base_dir=tmp_path / "local"
        )
        == tmp_path / "local/builtin.py"
    )


def test_absolute_and_source_less_snippets_keep_their_paths(tmp_path):
    absolute = tmp_path / "script.py"
    assert (
        hf.Action.get_snippet_script_path(
            f"<<script:{absolute}>>", base_dir=tmp_path / "other"
        )
        == absolute
    )
    assert hf.Action.get_snippet_script_path("<<script:local.py>>") == Path("local.py")
    assert hf.WorkflowTemplate(name="in_memory").script_base_dir is None
    assert (
        hf.WorkflowTemplate(
            name="remote", source_file="https://example.test/workflow.yaml"
        ).script_base_dir
        is None
    )


def test_environment_specifiers_are_resolved_before_relative_path(tmp_path):
    path, specs = hf.Action.get_snippet_script_path(
        "<<script:scripts/<<env:version>>/run.py>>",
        {"version": "v2"},
        ret_specifiers=True,
        base_dir=tmp_path,
    )
    assert path == tmp_path / "scripts/v2/run.py"
    assert specs == {"version": "v2"}
