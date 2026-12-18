"""Saved output tables distinguish unset data, retain coordinates and bound values."""

from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pytest
from click.testing import CliRunner
from rich.console import Console

from hpcflow.app import app as hf
from hpcflow.sdk.cli import _make_workflow_CLI
from hpcflow.sdk.core.workflow import Workflow
from hpcflow.sdk.monitoring.outputs import format_output, output_table


def render(table):
    console = Console(width=160, record=True)
    console.print(table)
    return console.export_text()


def test_real_workflow_outputs_are_unset_until_written(tmp_path, monkeypatch):
    monkeypatch.setattr(hf, "_user_runtime_dir", tmp_path / "runtime")
    workflow = hf.make_demo_workflow("numbers", path=tmp_path, store="json", status=False)
    text = render(output_table(workflow))
    assert "demo_mean_square" in text
    assert "<unset>" in text
    assert "None" not in text


def output_workflow(value, *, is_set=True, archives=(), iteration=2):
    saved = SimpleNamespace(
        index=iteration,
        get_data_idx=lambda: {"outputs.result": 42},
        get_parameter_names=lambda _: ["result"],
        get=Mock(return_value=value),
    )
    element = SimpleNamespace(index=3, latest_iteration_non_skipped=saved)
    wf = Mock(
        spec=Workflow,
        tasks=[SimpleNamespace(name="final", elements=[element])],
        get_parameter_set_statuses=lambda _: [is_set],
        list_array_outputs=lambda: archives,
    )
    wf.name = "Example"
    return wf, saved


def test_none_is_a_value_and_unset_is_not_loaded():
    wf, saved = output_workflow(None)
    assert "None" in render(output_table(wf))
    saved.get.assert_called_once_with("outputs.result", raise_on_unset=True)
    wf, saved = output_workflow(None, is_set=False)
    assert "<unset>" in render(output_table(wf))
    saved.get.assert_not_called()


def test_archive_is_identified_without_loading_data():
    wf, saved = output_workflow(None, archives=["result"])
    assert "array archive" in render(output_table(wf))
    saved.get.assert_not_called()


def test_rows_keep_coordinates_and_limit_is_explicit():
    wf, _ = output_workflow(70.0)
    wf.tasks[0].elements *= 2
    table = output_table(wf, limit=1)
    assert table.row_count == 1
    assert table.caption.startswith("Limited to 1 rows")
    assert [column._cells[0].plain for column in table.columns] == [
        "final",
        "3",
        "2",
        "result",
        "70",
    ]


def test_formatter_summarises_arrays_and_bounds_containers():
    assert "shape=(1000,)" in format_output(np.zeros(1000))
    assert format_output(np.array([1, 2])) == "[1, 2]"
    assert format_output(np.float64(70)) == "70"
    assert format_output(70.00000000000001) == "70"
    assert len(format_output([["long" * 1000] * 1000] * 1000)) <= 160
    assert format_output("[bold]text[/bold]") == "'[bold]text[/bold]'"


def test_output_cli_reuses_reference_and_never_calls_status(tmp_path):
    wf, _ = output_workflow(70.0)
    app = SimpleNamespace(
        name=hf.name,
        show=Mock(),
        _resolve_workflow_reference=Mock(return_value=tmp_path),
        Workflow=Mock(return_value=wf),
    )
    result = CliRunner().invoke(
        _make_workflow_CLI(app), ["--", "-1", "show-outputs"]
    )
    assert result.exit_code == 0, result.output or str(result.exception)
    assert "70" in result.output
    app._resolve_workflow_reference.assert_called_once_with("-1", "assume-id")
    app.show.assert_not_called()


def test_output_cli_expands_only_the_selected_value():
    wf, saved = output_workflow(
        {"increments": [*range(7), 54321], "version": "3.1.0"}
    )
    saved.get_parameter_names = lambda _: ["other", "result"]
    command = _make_workflow_CLI(hf).commands["show-outputs"]
    result = CliRunner().invoke(
        command, ["--output", "result", "--full", "--limit", "1"], obj=wf
    )
    assert result.exit_code == 0, result.output or str(result.exception)
    assert "54321" in result.output
    assert "3.1.0" in result.output
    assert "other" not in result.output
    saved.get.assert_called_once_with("outputs.result", raise_on_unset=True)


@pytest.mark.parametrize("args", [["--full"], ["--limit", "0"]])
def test_output_cli_rejects_invalid_options(args):
    command = _make_workflow_CLI(hf).commands["show-outputs"]
    result = CliRunner().invoke(command, args, obj=Mock(spec=Workflow))
    assert result.exit_code == 2, result.output


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("result.version_info", "'version': '3.1.0'"),
        ("result.increments.0.time", "12.5"),
        ("result.version_info.optional", "None"),
        ("result.version_info.unknown", "<missing path>"),
        ("result.increments.9.time", "<missing path>"),
    ],
)
def test_output_cli_selects_nested_value(path: str, expected: str) -> None:
    wf, saved = output_workflow(
        {
            "version_info": {"version": "3.1.0", "optional": None},
            "increments": [{"time": 12.5, "other": "not selected"}],
        }
    )
    command = _make_workflow_CLI(hf).commands["show-outputs"]
    result = CliRunner().invoke(
        command, ["--output", path], obj=wf, env={"COLUMNS": "160"}
    )
    assert result.exit_code == 0, result.output or str(result.exception)
    assert expected in result.output
    assert "not selected" not in result.output
    saved.get.assert_called_once_with("outputs.result", raise_on_unset=True)


def test_output_cli_rejects_empty_path_component() -> None:
    command = _make_workflow_CLI(hf).commands["show-outputs"]
    result = CliRunner().invoke(
        command, ["--output", "result..version"], obj=Mock(spec=Workflow)
    )
    assert result.exit_code == 1
    assert "Output paths cannot contain empty components." in result.output
