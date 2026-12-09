"""Bundled demos retain scripts and protect edited destination files."""

from pathlib import Path

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.demo.cli import get_demo_workflow_CLI
from click.testing import CliRunner


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    directory = tmp_path / "runtime"
    monkeypatch.setattr(hf, "_user_runtime_dir", directory)
    return directory


def test_bundle_is_listed_and_copy_is_complete(tmp_path, runtime):
    assert "numbers" in hf.list_demo_workflows()
    destination = Path(hf.copy_demo_workflow("numbers", tmp_path))
    assert destination == tmp_path / "numbers"
    assert {p.name for p in destination.iterdir()} == {
        "numbers.yaml",
        "generate_numbers.py",
        "square_numbers.py",
        "summarise_numbers.py",
    }
    (destination / "generate_numbers.py").write_text("LOCAL EDIT")
    with pytest.raises(FileExistsError):
        hf.copy_demo_workflow("numbers", tmp_path)
    assert (destination / "generate_numbers.py").read_text() == "LOCAL EDIT"
    assert list(runtime.iterdir()) == []


@pytest.mark.parametrize("doc", [True, False])
def test_bundle_context_keeps_supporting_files(runtime, doc):
    with hf.get_demo_workflow_template_file("numbers", doc=doc) as path:
        assert path.name == "numbers.yaml"
        assert (path.parent / "generate_numbers.py").is_file()
        with hf.get_demo_workflow_template_file("numbers") as second:
            assert second.parent != path.parent
        assert path.is_file()
    assert not path.exists()


def test_loaded_demo_keeps_scripts_available_after_context(runtime, tmp_path):
    template = hf.load_demo_workflow("numbers")
    assert (template.script_base_dir / "generate_numbers.py").is_file()
    workflow = hf.Workflow.from_template(template, path=tmp_path, store="json")
    workflow.add_submission()
    scripts = (workflow.artifacts_path / "submissions/0/scripts").glob("*.py")
    assert any("def generate_numbers" in script.read_text() for script in scripts)


def test_make_demo_supports_later_submission(runtime, tmp_path):
    workflow = hf.make_demo_workflow("numbers", path=tmp_path, store="json", status=False)
    workflow = hf.Workflow(workflow.path)
    workflow.add_submission()
    scripts = (workflow.artifacts_path / "submissions/0/scripts").glob("*.py")
    assert any("def generate_numbers" in script.read_text() for script in scripts)


def test_cli_reports_existing_bundle_without_overwriting(runtime, tmp_path):
    hf.copy_demo_workflow("numbers", tmp_path)
    result = CliRunner().invoke(
        get_demo_workflow_CLI(hf), ["copy", "numbers", str(tmp_path)]
    )
    assert result.exit_code == 1
    assert "Demo destination already exists" in result.output
