from __future__ import annotations
import base64
import hashlib
from io import BytesIO
import json
from pathlib import Path
import sys
from tempfile import SpooledTemporaryFile
from types import SimpleNamespace
from unittest.mock import Mock
import zipfile

from typing import Any, cast, TYPE_CHECKING
import numpy as np
import zstandard as zstd
import zarr  # type: ignore
import pytest
from hpcflow.sdk.core.test_utils import (
    make_schemas,
    make_test_data_YAML_workflow,
    make_workflow,
)
from hpcflow.sdk.persistence.json import (
    JSONPersistentStore,
    JsonStoreElement,
    JsonStoreElementIter,
    JsonStoreEAR,
)
from hpcflow.sdk.persistence.zarr import ZarrPersistentStore, ZarrStoreParameter
from hpcflow.sdk.persistence import member_array_outputs
from hpcflow.sdk.persistence.member_array_outputs import (
    read_member_array_output_index,
    write_member_array_output_archive,
)
from hpcflow.sdk.core.parameters import NullDefault

from hpcflow.app import app as hf

if TYPE_CHECKING:
    from hpcflow.sdk.core.workflow import Workflow
    from hpcflow.sdk.persistence.zarr import ZarrPersistentStore


@pytest.fixture
def zarr_array_workflow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple:
    workflow = hf.Workflow.from_template_data(
        template_name="array_test",
        tasks=[
            hf.Task(
                schema=hf.TaskSchema(
                    "array_test",
                    inputs=[hf.Parameter("p2")],
                    outputs=[hf.Parameter("p1")],
                    actions=[hf.Action(script="test.py")],
                ),
                inputs=[hf.InputValue("p2", np.arange(3))],
            )
        ],
        path=tmp_path,
        store="zarr",
    )
    task = workflow.tasks[0]
    assert workflow.list_array_outputs() == []
    runs = list(workflow.get_EARs_of_tasks([task.insert_ID]))
    assert len(runs) == 1
    run = runs[0]
    monkeypatch.setattr(run, "_run_file_ID", 6)
    monkeypatch.setattr(run, "_submission_idx", 0)
    original_get_runs = workflow.get_EARs_from_IDs
    monkeypatch.setattr(
        workflow,
        "get_EARs_from_IDs",
        lambda IDs: run if isinstance(IDs, int) else original_get_runs(IDs),
    )
    monkeypatch.setattr(
        workflow._store,
        "_get_run_file_lookup",
        lambda IDs, file_offset=0: {0: {6 + file_offset: {run.id_: 0}}},
    )
    return workflow, run


@pytest.mark.parametrize("disabled", [[], ["p1"]])
@pytest.mark.parametrize("numpy_array", [False, True])
def test_json_output_arrays_do_not_use_npz(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    disabled: list[str],
    numpy_array: bool,
) -> None:
    workflow = hf.Workflow.from_template_data(
        template_name="json_array_test",
        tasks=[
            hf.Task(
                schema=hf.TaskSchema(
                    "json_array_test",
                    outputs=[hf.Parameter("p1")],
                    actions=[hf.Action(script="test.py")],
                ),
                disable_array_outputs=disabled,
            )
        ],
        path=tmp_path,
        store="json",
    )
    run = next(iter(workflow.get_EARs_of_tasks([workflow.tasks[0].insert_ID])))
    write_archive = Mock(side_effect=AssertionError("JSON must not write NPZ files"))
    read_archive = Mock(side_effect=AssertionError("JSON must not read NPZ files"))
    monkeypatch.setattr(workflow, "_save_array_output", write_archive)
    monkeypatch.setattr(workflow, "_read_array_output_archive", read_archive)
    array = np.arange(6).reshape(2, 3)
    values = {"nested": {"data": array if numpy_array else array.tolist()}}

    if numpy_array:
        with pytest.raises(ValueError, match="cannot be serialised"):
            workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    else:
        workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
        reloaded = hf.Workflow(workflow.path)
        param_ID = run.data_idx["outputs.p1"]
        assert isinstance(param_ID, int)
        stored = reloaded.get_parameter_data(param_ID)
        assert stored == values
    assert workflow.list_array_outputs() == []
    assert not list(Path(workflow.path).rglob("*.npz*"))
    write_archive.assert_not_called()
    read_archive.assert_not_called()


def test_zarr_output_arrays_written_only_to_npz(zarr_array_workflow: tuple) -> None:
    workflow, run = zarr_array_workflow
    task = run.task
    nested_data = np.arange(6).reshape(2, 3)
    sequence_array = np.array(7, dtype="int32")
    unconfigured_array = np.array([1.5, 2.5], dtype="float32")
    values = {
        "nested": {"data": nested_data},
        "unconfigured": unconfigured_array,
        "sequence": [sequence_array],
        "plain_list": [1, 2],
    }

    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)

    expected_arrays = {
        "p1.nested.data": nested_data,
        "p1.unconfigured": unconfigured_array,
        "p1.sequence.0": sequence_array,
    }
    archive_path = workflow._get_member_array_output_archive_path("p1", 0, 6)
    record = workflow._read_member_array_output_record("p1", run.id_, (0, 6), -1)
    assert record is not None
    assert set(record) == set(expected_arrays)
    for name, expected in expected_arrays.items():
        np.testing.assert_array_equal(record[name], expected)
    assert workflow.list_array_outputs() == [
        "p1.nested.data",
        "p1.sequence.0",
        "p1.unconfigured",
    ]
    param_ID = run.data_idx["outputs.p1"]
    inner_group = workflow._store._get_or_create_parameter_data_array_inner_group(
        param_ID, mode="r+"
    )
    parameter_name = workflow._store._param_data_arr_grp_names(param_ID)[-1]
    assert parameter_name not in inner_group
    input_ID = run.data_idx["inputs.p2"]
    input_arrays = workflow._store.get_parameter_data_array_group(input_ID)
    np.testing.assert_array_equal(input_arrays["arr_0"][...], np.arange(3))
    root_array = np.arange(4, dtype="float64")
    workflow.set_parameter_value(param_ID, root_array)
    record = workflow._read_member_array_output_record("p1", run.id_, (0, 6), -1)
    assert record is not None
    np.testing.assert_array_equal(record["p1"], root_array)
    assert workflow.list_array_outputs() == ["p1"]
    assert parameter_name not in inner_group
    original_bytes = archive_path.read_bytes()
    with pytest.raises(TypeError, match="dtype int32.*dtype float64"):
        workflow._store._set_parameter_values(
            {param_ID: (np.arange(4, dtype="int32"), False)}
        )
    assert archive_path.read_bytes() == original_bytes
    assert parameter_name not in inner_group


@pytest.mark.parametrize("storage", ["shards", "consolidated", "zip"])
@pytest.mark.parametrize("disabled", [False, True])
def test_zarr_output_members_share_array_archives(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, storage: str, disabled: bool
) -> None:
    producer = hf.TaskSchema(
        "array_member_producer",
        inputs=[hf.SchemaInput("p2")],
        outputs=[hf.SchemaOutput("p1", multiplicity="<<input:p2>>")],
        actions=[
            hf.Action(
                commands=[hf.Command("echo <<parameter:p2>>", stdout="<<parameter:p1>>")]
            )
        ],
    )
    consumer = hf.TaskSchema(
        "array_member_consumer",
        inputs=[hf.SchemaInput("p1")],
        actions=[hf.Action(commands=[hf.Command("echo <<parameter:p1>>")])],
    )
    workflow = hf.Workflow.from_template_data(
        template_name="shared_member_arrays",
        tasks=[
            hf.Task(
                producer,
                sequences=[hf.ValueSequence("inputs.p2", [1, 7])],
                disable_array_outputs=["p1.steps.1.stress"] if disabled else [],
            ),
            hf.Task(consumer),
        ],
        path=tmp_path,
        store="zarr",
    )
    workflow.add_submission()
    write = Mock(wraps=workflow._save_member_array_output)
    monkeypatch.setattr(workflow, "_save_member_array_output", write)
    expected: list[dict[str, Any]] = []
    runs = list(workflow.get_EARs_of_tasks([workflow.tasks[0].insert_ID]))
    for run, count in zip(runs, [1, 7]):
        members: list[dict[str, Any]] = [
            {
                "orientations": {"data": np.full((idx % 3 + 1, 4), idx, dtype=float)},
                "steps": [
                    {
                        "stress": np.ma.array(
                            np.full((3, 3), idx + step, dtype=float),
                            mask=np.eye(3, dtype=bool),
                            fill_value=-1.0,
                        )
                    }
                    for step in range(idx % 3 + 1)
                ],
            }
            for idx in range(count)
        ]
        workflow.save_parameter("outputs.p1", members, EAR_ID=run.id_)
        expected.extend(members)

    names = ["p1.orientations.data", "p1.steps.0.stress", "p1.steps.2.stress"]
    if not disabled:
        names.append("p1.steps.1.stress")
    assert workflow.list_array_outputs() == sorted(names)
    assert write.call_count == 2
    root = Path(workflow.path) / "parameters" / "array_outputs"
    expected_shards = {run.run_file_ID for run in runs}
    assert None not in expected_shards
    assert len(list(root.rglob("*.zip"))) == len(expected_shards)
    assert not list(root.rglob("*.npz.zst"))
    data = workflow.get_array_output("p1.orientations.data", runs[1].id_)
    assert data.member_idx is not None
    np.testing.assert_array_equal(data.member_idx, np.arange(7))
    assert isinstance(data.data, list)
    for idx, array in enumerate(data.data):
        np.testing.assert_array_equal(array, expected[idx + 1]["orientations"]["data"])
    sparse = workflow.get_array_output("p1.steps.2.stress", runs[1].id_)
    np.testing.assert_array_equal(sparse.member_idx, np.arange(2, 7, 3))
    np.testing.assert_array_equal(
        workflow.tasks[0].get_array_output("p1.orientations.data").member_idx,
        [0, *range(7)],
    )
    all_data = workflow.get_array_output("p1.orientations.data")
    assert len(all_data.run_ID) == 8
    repeated = workflow.get_array_output(
        "p1.orientations.data", [runs[1].id_, runs[0].id_, runs[1].id_], sort=False
    )
    assert len(repeated.run_ID) == 15
    np.testing.assert_array_equal(repeated.member_idx, [*range(7), 0, *range(7)])

    if storage == "consolidated":
        workflow.consolidate_array_outputs(status=False)
    if storage == "zip":
        saved_path = workflow.zip(path=str(tmp_path), status=False)
    else:
        saved_path = workflow.path
    restored = hf.Workflow(saved_path)
    restored_data = restored.get_array_output("p1.orientations.data")
    np.testing.assert_array_equal(restored_data.member_idx, all_data.member_idx)
    assert len(restored_data.data) == 8
    assert restored.tasks[0].list_array_outputs() == sorted(names)
    for element, member in zip(restored.tasks[1].elements, expected, strict=True):
        actual = element.get("inputs.p1")
        np.testing.assert_array_equal(
            actual["orientations"]["data"], member["orientations"]["data"]
        )
        assert len(actual["steps"]) == len(member["steps"])
        for actual_step, expected_step in zip(
            actual["steps"], member["steps"], strict=True
        ):
            stress = actual_step["stress"]
            assert isinstance(stress, np.ma.MaskedArray)
            np.testing.assert_array_equal(stress.data, expected_step["stress"].data)
            np.testing.assert_array_equal(stress.mask, expected_step["stress"].mask)
            assert stress.fill_value == -1.0


def test_zarr_output_member_arrays_written_once(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, run = zarr_array_workflow
    run.task.template.all_schema_outputs[0].multiplicity = 1000
    values = [{"data": np.array([idx], dtype=np.int64)} for idx in range(1000)]
    write = Mock(wraps=workflow._save_member_array_output)
    monkeypatch.setattr(workflow, "_save_member_array_output", write)
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    write.assert_called_once()
    root = Path(workflow.path) / "parameters" / "array_outputs"
    assert [path.name for path in root.iterdir()] == ["p1"]
    archives = list(root.rglob("*.zip"))
    assert len(archives) == 1
    assert archives[0] == root / "p1" / ".members" / "0" / "0" / "6.zip"
    assert not list(root.rglob("*.npz.zst"))
    index = read_member_array_output_index(
        workflow._array_output_fs, archives[0].as_posix()
    )
    assert len(index["records"]) == 1000
    assert len(index["paths"]) == 1
    saved = workflow.get_array_output("p1.data", run.id_)
    np.testing.assert_array_equal(saved.member_idx, np.arange(1000))
    np.testing.assert_array_equal(saved.data, np.arange(1000).reshape(-1, 1))
    destination = root.parent / "members.npy"
    workflow.export_array_output("p1.data", run.id_, destination)
    np.testing.assert_array_equal(np.load(destination), saved.data)

    assert run.run_file_ID is not None
    write_member_array_output_archive(
        archives[0],
        "p1",
        run.id_ + 1,
        run.run_file_ID,
        index["records"][0]["metadata"],
        {0: {"data": np.array([1000], dtype=np.int64)}},
    )
    index = read_member_array_output_index(
        workflow._array_output_fs, archives[0].as_posix()
    )
    assert len(index["records"]) == 1001
    assert {record["run_ID"] for record in index["records"]} == {
        run.id_,
        run.id_ + 1,
    }


def test_zarr_whole_output_record_reads_only_selected_path(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, run = zarr_array_workflow
    small = np.arange(4, dtype=np.int16)
    large_a = np.arange(20000, dtype=np.float64)
    large_b = np.arange(20000, dtype=np.float32)
    workflow._save_member_array_output(
        run,
        "p1",
        {
            "p1.small": [(None, small)],
            "p1.large_a": [(None, large_a)],
            "p1.large_b": [(None, large_b)],
        },
    )
    path = workflow._get_member_array_output_archive_path("p1", 0, 6)
    index = read_member_array_output_index(workflow._array_output_fs, path.as_posix())
    assert index["paths"] == ["p1.large_a", "p1.large_b", "p1.small"]
    assert len(index["records"]) == 1
    assert index["records"][0]["member_idx"] == -1

    read_large = Mock(wraps=member_array_outputs._read_npy_zstd)
    monkeypatch.setattr(member_array_outputs, "_read_npy_zstd", read_large)
    stored = member_array_outputs.read_member_array_output_record(
        workflow._array_output_fs,
        path.as_posix(),
        run.id_,
        -1,
        index=index,
        name="p1.large_b",
    )
    np.testing.assert_array_equal(stored["p1.large_b"], large_b)
    read_large.assert_called_once()
    assert read_large.call_args.args[1].endswith(
        f"{hashlib.sha256(b'p1.large_b').hexdigest()}.npy.zst"
    )


def test_zarr_legacy_member_archive_migrates_to_path_entries(
    zarr_array_workflow: tuple,
) -> None:
    workflow, run = zarr_array_workflow
    path = workflow._get_member_array_output_archive_path("p1", 0, 6)
    path.parent.mkdir(parents=True)
    array_paths = ["p1.a", "p1.b"]
    schema_id = hashlib.sha256(
        json.dumps(array_paths, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    metadata = {
        "task_insert_ID": run.task.insert_ID,
        "task_idx": run.task.index,
        "element_idx": run.element.index,
        "element_ID": run.element.id_,
        "iteration_idx": run.element_iteration.index,
        "iteration_ID": run.element_iteration.id_,
        "action_idx": run.element_action.action_idx,
        "run_idx": run.index,
    }
    buffer = BytesIO()
    np.savez(
        buffer,
        arr_0=np.arange(3, dtype=np.int16),
        arr_1=np.arange(2, dtype=np.float32),
    )
    entry = "records/0_0.npz.zst"
    legacy_index = {
        "version": 1,
        "output_name": "p1",
        "schemas": {schema_id: array_paths},
        "records": [
            {
                "run_ID": run.id_,
                "member_idx": 0,
                "metadata": metadata,
                "schema_id": schema_id,
                "array_mask": base64.b64encode(b"\x03").decode("ascii"),
                "entry": entry,
            }
        ],
    }
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr(entry, zstd.ZstdCompressor(level=1).compress(buffer.getvalue()))
        archive.writestr("index.json", json.dumps(legacy_index))

    legacy = read_member_array_output_index(workflow._array_output_fs, path.as_posix())
    assert legacy["version"] == 1
    old_arrays = member_array_outputs.read_member_array_output_record(
        workflow._array_output_fs, path.as_posix(), run.id_, 0, index=legacy
    )
    np.testing.assert_array_equal(old_arrays["p1.a"], np.arange(3, dtype=np.int16))

    write_member_array_output_archive(
        path,
        "p1",
        run.id_ + 1,
        6,
        metadata,
        {-1: {"p1.c": np.arange(4, dtype=np.uint8)}},
    )
    migrated = read_member_array_output_index(workflow._array_output_fs, path.as_posix())
    assert migrated["version"] == 2
    assert migrated["paths"] == ["p1.a", "p1.b", "p1.c"]
    assert [
        (record["run_ID"], record["member_idx"]) for record in migrated["records"]
    ] == [(run.id_, 0), (run.id_ + 1, -1)]
    converted = member_array_outputs.read_member_array_output_record(
        workflow._array_output_fs, path.as_posix(), run.id_, 0, index=migrated
    )
    np.testing.assert_array_equal(converted["p1.b"], np.arange(2, dtype=np.float32))
    consolidated = workflow._consolidate_member_array_output("p1")
    assert consolidated is not None
    consolidated_index = read_member_array_output_index(
        workflow._array_output_fs, consolidated.as_posix()
    )
    assert consolidated_index["version"] == 2
    np.testing.assert_array_equal(
        member_array_outputs.read_member_array_output_record(
            workflow._array_output_fs,
            consolidated.as_posix(),
            run.id_,
            0,
            index=consolidated_index,
        )["p1.a"],
        np.arange(3, dtype=np.int16),
    )


def test_zarr_member_record_and_consolidated_records_coexist(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, run = zarr_array_workflow
    path = workflow._get_member_array_output_archive_path("p1", 0, 6)
    metadata = {
        "task_insert_ID": 0,
        "task_idx": 0,
        "element_idx": 0,
        "element_ID": 0,
        "iteration_idx": 0,
        "iteration_ID": 0,
        "action_idx": 0,
        "run_idx": 0,
    }
    write_member_array_output_archive(
        path, "p1", run.id_, 6, metadata, {-1: {"p1.data": np.array([1, 2])}}
    )
    workflow._consolidate_member_array_output("p1")
    write_member_array_output_archive(
        path,
        "p1",
        run.id_ + 1,
        6,
        metadata,
        {-1: {"p1.data": np.array([3, 4])}},
    )
    other_run = SimpleNamespace(
        id_=run.id_ + 1,
        submission_idx=0,
        run_file_ID=6,
        data_idx={"outputs.p1": 100},
    )
    runs = {run.id_: run, run.id_ + 1: other_run}
    monkeypatch.setattr(
        workflow,
        "get_EARs_from_IDs",
        lambda IDs: runs[IDs] if isinstance(IDs, int) else [runs[idx] for idx in IDs],
    )

    output = workflow.get_array_output("p1.data", [run.id_ + 1, run.id_], sort=False)
    np.testing.assert_array_equal(output.run_ID, [run.id_ + 1, run.id_])
    np.testing.assert_array_equal(output.data, [[3, 4], [1, 2]])


@pytest.mark.parametrize("spool_limit", [64, 1024**2])
def test_zarr_member_records_python310_buffers(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    spool_limit: int,
) -> None:
    monkeypatch.setattr(
        SpooledTemporaryFile,
        "seekable",
        Mock(side_effect=AttributeError("SpooledTemporaryFile has no seekable method")),
        raising=False,
    )
    monkeypatch.setattr(member_array_outputs, "_SPOOL_LIMIT", spool_limit)
    workflow, run = zarr_array_workflow
    run.task.template.all_schema_outputs[0].multiplicity = 2
    values = [{"data": np.arange(128) + idx} for idx in range(2)]
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)

    for consolidated in (False, True):
        if consolidated:
            workflow.consolidate_array_outputs(status=False)
        output = workflow.get_array_output("p1.data", run.id_)
        np.testing.assert_array_equal(output.member_idx, [0, 1])
        np.testing.assert_array_equal(
            output.data, np.stack([member["data"] for member in values])
        )


def test_bulk_decoders_called_once_per_parameter(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, run = zarr_array_workflow
    value: dict[str, Any] = {
        "arrays": [np.arange(3) + idx for idx in range(4)],
        "masked": [
            np.ma.array([idx, idx + 1], mask=[False, True], fill_value=-1)
            for idx in range(4)
        ],
        "tuple": (1, (2, 3)),
        "set": {4, 5},
    }
    workflow.save_parameter("outputs.p1", value, EAR_ID=run.id_)
    workflow._store._ensure_all_decoders()
    decoders = {}
    for name in ("arrays", "masked_arrays"):
        decoder = Mock(wraps=ZarrStoreParameter._all_decoders[name])
        monkeypatch.setitem(ZarrStoreParameter._all_decoders, name, decoder)
        decoders[name] = decoder
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()
    decoded = workflow.get_parameter_data(run.data_idx["outputs.p1"])
    for decoder in decoders.values():
        decoder.assert_called_once()
    for actual, expected in zip(decoded["arrays"], value["arrays"], strict=True):
        np.testing.assert_array_equal(actual, expected)
    for actual, expected in zip(decoded["masked"], value["masked"], strict=True):
        np.testing.assert_array_equal(actual.data, expected.data)
        np.testing.assert_array_equal(actual.mask, expected.mask)
        assert actual.fill_value == -1
    assert decoded["tuple"] == (1, (2, 3))
    assert isinstance(decoded["tuple"], tuple)
    assert isinstance(decoded["tuple"][1], tuple)
    assert decoded["set"] == {4, 5}
    assert isinstance(decoded["set"], set)


@pytest.mark.parametrize("storage", ["shards", "consolidated", "zip", "legacy"])
@pytest.mark.parametrize("as_tuple", [False, True])
def test_output_member_read_decodes_only_selected_member(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, storage: str, as_tuple: bool
) -> None:
    producer = hf.TaskSchema(
        "selected_member_producer",
        outputs=[hf.SchemaOutput("p1", multiplicity=3)],
        actions=[
            hf.Action(commands=[hf.Command("echo values", stdout="<<parameter:p1>>")])
        ],
    )
    consumer = hf.TaskSchema(
        "selected_member_consumer",
        inputs=[hf.SchemaInput("p1")],
        actions=[hf.Action(commands=[hf.Command("echo <<parameter:p1>>")])],
    )
    workflow = hf.Workflow.from_template_data(
        template_name="selected_members",
        tasks=[
            hf.Task(
                producer, disable_array_outputs=["p1"] if storage == "legacy" else []
            ),
            hf.Task(consumer),
        ],
        path=tmp_path,
        store="zarr",
    )
    workflow.add_submission()
    values: list[dict[str, Any]] = [
        {
            "data": np.arange(idx + 1),
            "steps": [
                {"stress": np.ma.array([idx, step], mask=[False, True], fill_value=-1)}
                for step in range(idx + 1)
            ],
        }
        for idx in range(3)
    ]
    parent_id = workflow.tasks[0].elements[0].get_data_idx()["outputs.p1"]
    assert isinstance(parent_id, int)
    workflow.set_parameter_value(
        parent_id, tuple(values) if as_tuple else values, commit=True
    )
    if storage == "consolidated":
        workflow.consolidate_array_outputs(status=False)
    saved_path = (
        workflow.zip(path=str(tmp_path), status=False)
        if storage == "zip"
        else workflow.path
    )
    restored = hf.Workflow(saved_path)
    member_ids = []
    for element in restored.tasks[1].elements:
        member_id = element.get_data_idx()["inputs.p1"]
        assert isinstance(member_id, int)
        member_ids.append(member_id)
    restored._store._ensure_all_decoders()
    decoder = Mock(wraps=ZarrStoreParameter._all_decoders["masked_arrays"])
    monkeypatch.setitem(ZarrStoreParameter._all_decoders, "masked_arrays", decoder)
    get_run = Mock(wraps=restored.get_EARs_from_IDs)
    monkeypatch.setattr(restored, "get_EARs_from_IDs", get_run)
    read = Mock(wraps=restored._read_member_array_output_record)
    monkeypatch.setattr(restored, "_read_member_array_output_record", read)
    param = restored.get_parameter(member_ids[1])
    assert isinstance(param.data, dict)
    decoder.assert_called_once()
    assert decoder.call_args.kwargs["path"] == [1]
    get_run.assert_called_once()
    assert read.call_count == (0 if storage == "legacy" else 1)
    assert parent_id not in restored._store.parameter_cache
    np.testing.assert_array_equal(param.data["data"], values[1]["data"])
    assert len(param.data["steps"]) == 2
    assert param.source["type"] == "EAR_output"
    assert restored.get_parameter_sources([member_ids[1]]) == [param.source]
    assert restored.is_parameter_set(member_ids[1])

    decoder.reset_mock()
    batch = restored.get_parameters([member_ids[2], member_ids[0], member_ids[2]])
    assert decoder.call_count == 2
    for item, count in zip(batch, [3, 1, 3], strict=True):
        assert isinstance(item.data, dict)
        assert len(item.data["steps"]) == count
    assert [item.id_ for item in batch] == [member_ids[2], member_ids[0], member_ids[2]]
    for selected, expected in zip(batch, [values[2], values[0], values[2]], strict=True):
        assert isinstance(selected.data, dict)
        np.testing.assert_array_equal(selected.data["data"], expected["data"])
        for actual_step, expected_step in zip(
            selected.data["steps"], expected["steps"], strict=True
        ):
            np.testing.assert_array_equal(
                actual_step["stress"].data, expected_step["stress"].data
            )
            np.testing.assert_array_equal(
                actual_step["stress"].mask, expected_step["stress"].mask
            )
            assert actual_step["stress"].fill_value == -1

    whole = restored.get_parameter(parent_id)
    assert isinstance(whole.data, (list, tuple))
    assert isinstance(whole.data, tuple if as_tuple else list)
    assert len(whole.data) == 3
    for actual, expected in zip(whole.data, values, strict=True):
        np.testing.assert_array_equal(actual["data"], expected["data"])
    with restored._store.cache_ctx():
        restored._store.parameter_cache[parent_id] = whole
        decoder.reset_mock()
        cached_member = restored.get_parameter(member_ids[0])
        decoder.assert_not_called()
        assert isinstance(cached_member.data, dict)
        np.testing.assert_array_equal(cached_member.data["data"], values[0]["data"])
        cached_whole = restored.get_parameter(parent_id).data
        assert isinstance(cached_whole, (list, tuple))
        assert len(cached_whole) == 3


def test_zarr_member_record_bundles_load_case_steps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    producer = hf.TaskSchema(
        "load_case_producer",
        outputs=[hf.SchemaOutput("load_case", multiplicity=1)],
        actions=[
            hf.Action(
                commands=[hf.Command("echo values", stdout="<<parameter:load_case>>")]
            )
        ],
    )
    consumer = hf.TaskSchema(
        "load_case_consumer",
        inputs=[hf.SchemaInput("load_case")],
        actions=[hf.Action(commands=[hf.Command("echo <<parameter:load_case>>")])],
    )
    workflow = hf.Workflow.from_template_data(
        template_name="bundled_load_case",
        tasks=[hf.Task(producer), hf.Task(consumer)],
        path=tmp_path,
        store="zarr",
    )
    workflow.add_submission()
    steps = [
        {
            "stress": np.ma.array(
                np.full((3, 3), step, dtype=np.float64),
                mask=np.eye(3, dtype=bool),
                fill_value=-1.0,
            )
        }
        for step in range(500)
    ]
    parent_id = workflow.tasks[0].elements[0].get_data_idx()["outputs.load_case"]
    assert isinstance(parent_id, int)
    workflow.set_parameter_value(parent_id, [{"steps": steps}], commit=True)
    restored = hf.Workflow(workflow.path)
    root = Path(restored.path) / "parameters" / "array_outputs"
    archives = list(root.rglob("*.zip"))
    assert len(archives) == 1
    index = read_member_array_output_index(
        restored._array_output_fs, archives[0].as_posix()
    )
    assert len(index["records"]) == 1
    assert len(index["paths"]) == 1000
    member_id = restored.tasks[1].elements[0].get_data_idx()["inputs.load_case"]
    assert isinstance(member_id, int)
    read = Mock(wraps=restored._read_member_array_output_record)
    monkeypatch.setattr(restored, "_read_member_array_output_record", read)
    load_case = restored.get_parameter(member_id).data
    read.assert_called_once()
    assert isinstance(load_case, dict)
    assert len(load_case["steps"]) == 500
    np.testing.assert_array_equal(load_case["steps"][0]["stress"].data, np.zeros((3, 3)))
    np.testing.assert_array_equal(
        load_case["steps"][-1]["stress"].data, np.full((3, 3), 499)
    )
    np.testing.assert_array_equal(
        load_case["steps"][-1]["stress"].mask, np.eye(3, dtype=bool)
    )


@pytest.mark.parametrize("multiplicity", [None, 1, 3])
@pytest.mark.parametrize("as_tuple", [False, True])
def test_zarr_member_array_grouping_respects_multiplicity(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    multiplicity: int | None,
    as_tuple: bool,
) -> None:
    workflow, run = zarr_array_workflow
    run.task.template.all_schema_outputs[0].multiplicity = multiplicity
    members = [{"data": np.arange(3) + idx} for idx in range(multiplicity or 3)]
    values = tuple(members) if as_tuple else members
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    expected_names = (
        ["p1.data"]
        if multiplicity is not None
        else [f"p1.{idx}.data" for idx in range(3)]
    )
    assert workflow.list_array_outputs() == expected_names
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()
    decoded = workflow.get_parameter_data(run.data_idx["outputs.p1"])
    assert isinstance(decoded, tuple if as_tuple else list)
    for actual, expected in zip(decoded, members, strict=True):
        np.testing.assert_array_equal(actual["data"], expected["data"])


def test_zarr_old_member_array_archives_still_decode(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, run = zarr_array_workflow
    values = [{"data": np.arange(3)}, {"data": np.arange(4)}]
    run.task.template.disable_array_outputs = ["p1"]
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    run.task.template.disable_array_outputs = []
    workflow._save_array_output(run, "p1.0.data", values[0]["data"])
    workflow._save_array_output(run, "p1.1.data", values[1]["data"])
    assert workflow.list_array_outputs() == ["p1.0.data", "p1.1.data"]
    run.task.template.all_schema_outputs[0].multiplicity = 2
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()
    decoded = workflow.get_parameter_data(run.data_idx["outputs.p1"])
    for actual, expected in zip(decoded, values, strict=True):
        np.testing.assert_array_equal(actual["data"], expected["data"])


@pytest.mark.parametrize("run_file_ID", [499, 500, 1000])
def test_zarr_array_output_zstandard_compression(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    run_file_ID: int,
) -> None:
    workflow, run = zarr_array_workflow
    monkeypatch.setattr(run, "_run_file_ID", run_file_ID)
    value = np.zeros((100, 100), dtype="float64")
    workflow.save_parameter("outputs.p1", value, EAR_ID=run.id_)
    path = workflow._get_member_array_output_archive_path("p1", 0, run_file_ID)
    record = workflow._read_member_array_output_record(
        "p1", run.id_, (0, run_file_ID), -1
    )
    assert record is not None
    np.testing.assert_array_equal(record["p1"], value)
    with zipfile.ZipFile(path) as archive:
        entry = archive.read(
            f"records/{run.id_}_-1/{hashlib.sha256(b'p1').hexdigest()}.npy.zst"
        )
    with zstd.ZstdDecompressor().stream_reader(BytesIO(entry)) as reader:
        assert reader.read().startswith(b"\x93NUMPY")
    assert workflow.list_array_outputs() == ["p1"]


@pytest.mark.parametrize("dataset_copy", [False, True])
@pytest.mark.parametrize("storage", ["npz", "legacy", "dual"])
def test_zarr_output_array_decode_prefers_npz(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    dataset_copy: bool,
    storage: str,
) -> None:
    workflow, run = zarr_array_workflow
    nested_data = np.arange(6).reshape(2, 3)
    list_array = np.array([1.5, 2.5], dtype="float32")
    scalar_array = np.array(7, dtype="int32")
    values = {
        "nested": {"data": nested_data},
        "scalar": scalar_array,
        "list": [list_array],
    }
    if storage != "npz":
        run.task.template.disable_array_outputs = ["p1"]
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    run.task.template.disable_array_outputs = []
    param_ID = run.data_idx["outputs.p1"]
    inner_group = workflow._store._get_or_create_parameter_data_array_inner_group(
        param_ID, mode="r+"
    )
    parameter_name = workflow._store._param_data_arr_grp_names(param_ID)[-1]
    if storage == "npz":
        assert parameter_name not in inner_group
    elif storage == "dual":
        arrays = inner_group[parameter_name]
        for idx, (name, value) in enumerate(
            (
                ("p1.nested.data", nested_data),
                ("p1.scalar", scalar_array),
                ("p1.list.0", list_array),
            )
        ):
            workflow._save_array_output(run, name, value)
            arrays[f"arr_{idx}"][...] = -99
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    read_archive = Mock(wraps=workflow._read_array_output_archive)
    monkeypatch.setattr(workflow, "_read_array_output_archive", read_archive)
    workflow._store.parameter_cache.clear()

    stored = workflow.get_parameter_data(param_ID, dataset_copy=dataset_copy)

    for actual, expected in [
        (stored["nested"]["data"], nested_data),
        (stored["scalar"], scalar_array),
        (stored["list"][0], list_array),
    ]:
        np.testing.assert_array_equal(actual, expected)
        assert actual.dtype == expected.dtype
    assert read_archive.call_count == (3 if storage == "dual" else 0)


@pytest.mark.parametrize(
    ("task_disabled", "schema_disabled", "expected"),
    [
        ([], [], ["p1.a", "p1.b"]),
        (["p1.a"], [], ["p1.b"]),
        ([], ["outputs.p1.b"], ["p1.a"]),
        (["p1.a"], ["p1.b"], []),
        (["outputs.p1"], [], []),
        ([], ["p1"], []),
        (["p1.missing"], [], ["p1.a", "p1.b"]),
    ],
)
def test_zarr_disable_array_outputs(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    task_disabled: list[str],
    schema_disabled: list[str],
    expected: list[str],
) -> None:
    workflow, run = zarr_array_workflow
    run.task.template.disable_array_outputs = task_disabled
    run.task.template.schemas[0].disable_array_outputs = schema_disabled
    values = {"a": np.arange(3), "b": np.arange(4)}

    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)

    assert workflow.list_array_outputs() == expected
    param_ID = run.data_idx["outputs.p1"]
    inner_group = workflow._store._get_or_create_parameter_data_array_inner_group(
        param_ID, mode="r+"
    )
    parameter_name = workflow._store._param_data_arr_grp_names(param_ID)[-1]
    legacy_names = [name for name in values if f"p1.{name}" not in expected]
    if legacy_names:
        arrays = inner_group[parameter_name]
        assert sorted(arrays.keys()) == [f"arr_{idx}" for idx in range(len(legacy_names))]
        for idx, name in enumerate(legacy_names):
            np.testing.assert_array_equal(arrays[f"arr_{idx}"][...], values[name])
    else:
        assert parameter_name not in inner_group
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()
    stored = workflow.get_parameter_data(param_ID, dataset_copy=True)
    for name, value in values.items():
        np.testing.assert_array_equal(stored[name], value)


def test_zarr_legacy_output_decode_without_array_archives(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow, run = zarr_array_workflow
    run.task.template.disable_array_outputs = ["p1"]
    values = {"data": np.arange(6).reshape(2, 3), "text": "legacy"}
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    assert not (Path(workflow._store.path) / "parameters" / "array_outputs").exists()
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    monkeypatch.setattr(
        workflow,
        "get_EARs_from_IDs",
        Mock(side_effect=AssertionError("Legacy decoding must not load array context")),
    )
    workflow._store.parameter_cache.clear()

    stored = workflow.get_parameter_data(run.data_idx["outputs.p1"], dataset_copy=True)

    np.testing.assert_array_equal(stored["data"], values["data"])
    assert stored["text"] == "legacy"


@pytest.mark.parametrize("consolidate", [False, True])
def test_zarr_zip_reads_array_outputs(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    consolidate: bool,
) -> None:
    workflow, run = zarr_array_workflow
    value = np.arange(6).reshape(2, 3)
    workflow.save_parameter("outputs.p1", {"data": value}, EAR_ID=run.id_)
    if consolidate:
        assert sorted(workflow.consolidate_array_outputs(status=False)) == ["p1.data"]
    zip_workflow = hf.Workflow(workflow.zip(path=tmp_path, status=False))
    zip_run = cast(Any, zip_workflow.get_EARs_from_IDs(run.id_))
    monkeypatch.setattr(zip_run, "_run_file_ID", 6)
    monkeypatch.setattr(zip_run, "_submission_idx", 0)
    original_get_runs = zip_workflow.get_EARs_from_IDs
    monkeypatch.setattr(
        zip_workflow,
        "get_EARs_from_IDs",
        lambda IDs: zip_run if isinstance(IDs, int) else original_get_runs(IDs),
    )
    monkeypatch.setattr(
        zip_workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )

    assert zip_workflow.list_array_outputs() == ["p1.data"]
    np.testing.assert_array_equal(zip_workflow.get_array_output("p1.data").data, [value])
    np.testing.assert_array_equal(
        zip_workflow.get_parameter_data(run.data_idx["outputs.p1"])["data"], value
    )
    with pytest.raises(TypeError, match="editable workflow store"):
        zip_workflow.consolidate_array_outputs(status=False)


def test_zarr_consolidated_array_outputs_decode(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Parameter decoding reads data and masks from consolidated archives."""
    workflow, run = zarr_array_workflow
    masked = np.ma.array([1.0, 2.0, 3.0], mask=[False, True, False], fill_value=-1.0)
    values = {"a": np.arange(4), "m": masked}
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    results = workflow.consolidate_array_outputs(status=False)
    assert sorted(results) == ["p1.a", "p1.m", "p1.m.__mask__"]
    archive_root = Path(workflow._store.path) / "parameters" / "array_outputs"
    assert sorted(
        str(path.relative_to(archive_root)).replace("\\", "/")
        for path in archive_root.rglob("*.zip")
    ) == ["p1/.members/consolidated.zip"]
    assert workflow.list_array_outputs() == ["p1.a", "p1.m"]
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()

    stored = workflow.get_parameter_data(run.data_idx["outputs.p1"], dataset_copy=True)

    np.testing.assert_array_equal(stored["a"], values["a"])
    assert isinstance(stored["m"], np.ma.MaskedArray)
    np.testing.assert_array_equal(stored["m"].data, masked.data)
    np.testing.assert_array_equal(stored["m"].mask, masked.mask)
    assert stored["m"].fill_value == -1.0


@pytest.mark.parametrize("disabled", [False, True])
def test_zarr_masked_output_array_decode(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch, disabled: bool
) -> None:
    workflow, run = zarr_array_workflow
    if disabled:
        run.task.template.disable_array_outputs = ["p1"]
    value = np.ma.array([1.0, 2.0], mask=[False, True], fill_value=-10.0)
    values = {"plain": np.arange(3), "masked": value, "other_masked": value + 1}
    workflow.save_parameter("outputs.p1", values, EAR_ID=run.id_)
    param_ID = run.data_idx["outputs.p1"]
    arrays = workflow._store.get_parameter_data_array_group(param_ID)
    archive_root = Path(workflow._store.path) / "parameters" / "array_outputs"
    if disabled:
        # data and masks of both masked arrays, plus the plain array:
        assert len(list(arrays.keys())) == 5
        assert not archive_root.exists()
    else:
        # enabled outputs never touch legacy Zarr groups; masks use sibling archives:
        assert arrays is None
        assert sorted(p.name for p in archive_root.iterdir()) == ["p1"]
        assert workflow.list_array_outputs() == [
            "p1.masked",
            "p1.other_masked",
            "p1.plain",
        ]
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()

    stored = workflow.get_parameter_data(param_ID, dataset_copy=True)
    np.testing.assert_array_equal(stored["plain"], values["plain"])
    for name in ("masked", "other_masked"):
        expected = values[name]
        assert isinstance(expected, np.ma.MaskedArray)
        assert isinstance(stored[name], np.ma.MaskedArray)
        np.testing.assert_array_equal(stored[name].data, expected.data)
        np.testing.assert_array_equal(stored[name].mask, expected.mask)
        assert stored[name].fill_value == expected.fill_value


def test_zarr_masked_output_nomask_round_trips(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A masked array with ``nomask`` gets a full boolean mask archive."""
    workflow, run = zarr_array_workflow
    value = np.ma.array([4.0, 5.0, 6.0])
    assert value.mask is np.ma.nomask
    workflow.save_parameter("outputs.p1", {"m": value}, EAR_ID=run.id_)
    mask_archive = workflow.get_array_output("p1.m.__mask__", run.id_)
    np.testing.assert_array_equal(mask_archive.data, [False, False, False])
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()

    stored = workflow.get_parameter_data(run.data_idx["outputs.p1"], dataset_copy=True)
    assert isinstance(stored["m"], np.ma.MaskedArray)
    np.testing.assert_array_equal(stored["m"].data, value.data)
    np.testing.assert_array_equal(stored["m"].mask, [False, False, False])


def _legacy_shard_groups(workflow: Workflow) -> list[str]:
    root = Path(workflow._store.path) / "parameters" / "arrays"
    return sorted(
        str(path.relative_to(root)).replace("\\", "/")
        for path in root.rglob(".zgroup")
        if path.parent != root
    )


@pytest.mark.parametrize("disabled", [[], ["p1"]])
def test_zarr_legacy_shard_groups_created_only_when_needed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, disabled: list[str]
) -> None:
    """Shard groups are not created for NPZ-only workflows, even with masked arrays."""
    workflow = hf.Workflow.from_template_data(
        template_name="shard_test",
        tasks=[
            hf.Task(
                schema=hf.TaskSchema(
                    "shard_test",
                    inputs=[hf.Parameter("p2")],
                    outputs=[hf.Parameter("p1")],
                    actions=[hf.Action(script="test.py")],
                ),
                inputs=[hf.InputValue("p2", 5)],
                disable_array_outputs=disabled,
            )
        ],
        path=tmp_path,
        store="zarr",
    )
    # workflow creation (inputs without arrays) must not create any shard group:
    assert _legacy_shard_groups(workflow) == []

    run = list(workflow.get_EARs_of_tasks([workflow.tasks[0].insert_ID]))[0]
    monkeypatch.setattr(run, "_run_file_ID", 6)
    monkeypatch.setattr(run, "_submission_idx", 0)
    original_get_runs = workflow.get_EARs_from_IDs
    monkeypatch.setattr(
        workflow,
        "get_EARs_from_IDs",
        lambda IDs: run if isinstance(IDs, int) else original_get_runs(IDs),
    )
    monkeypatch.setattr(
        workflow._store,
        "_get_run_file_lookup",
        lambda IDs, file_offset=0: {0: {6 + file_offset: {run.id_: 0}}},
    )

    masked = np.ma.array([1.0, 2.0], mask=[False, True], fill_value=-1.0)
    workflow.save_parameter(
        "outputs.p1", {"a": np.arange(3), "m": masked}, EAR_ID=run.id_
    )
    param_ID = cast(int, run.data_idx["outputs.p1"])

    if disabled:
        assert _legacy_shard_groups(workflow) == [
            "params_0-124999999/.zgroup",
            "params_0-124999999/params_0-249999/.zgroup",
            "params_0-124999999/params_0-249999/params_0-499/.zgroup",
            f"params_0-124999999/params_0-249999/params_0-499/param_{param_ID}/.zgroup",
        ]
    else:
        assert _legacy_shard_groups(workflow) == []

    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()
    stored = workflow.get_parameter_data(param_ID, dataset_copy=True)
    np.testing.assert_array_equal(stored["a"], np.arange(3))
    np.testing.assert_array_equal(stored["m"].mask, masked.mask)


def test_zarr_array_input_creates_legacy_shard_group(tmp_path: Path) -> None:
    """Inputs holding arrays still use legacy storage, created lazily on append."""
    workflow = hf.Workflow.from_template_data(
        template_name="array_input_test",
        tasks=[
            hf.Task(
                schema=hf.TaskSchema(
                    "array_input_test",
                    inputs=[hf.Parameter("p2")],
                    actions=[hf.Action(script="test.py")],
                ),
                inputs=[hf.InputValue("p2", np.arange(4))],
            )
        ],
        path=tmp_path,
        store="zarr",
    )
    groups = _legacy_shard_groups(workflow)
    assert groups[:3] == [
        "params_0-124999999/.zgroup",
        "params_0-124999999/params_0-249999/.zgroup",
        "params_0-124999999/params_0-249999/params_0-499/.zgroup",
    ]
    assert any(
        group.startswith("params_0-124999999/params_0-249999/params_0-499/param_")
        for group in groups[3:]
    )
    assert not (Path(workflow._store.path) / "parameters" / "array_outputs").exists()


def test_zarr_legacy_shard_group_concurrent_creation_is_tolerated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Simulate another run creating the same shard inside ``require_group``'s window.

    ``Group.require_group`` checks ``contains_group`` and then calls ``init_group``,
    which re-checks and raises ``ContainsGroupError`` if the group appeared in between.
    Reproduce this deterministically by making the first check report "absent" once
    while the group really exists.
    """
    import zarr.hierarchy  # type: ignore
    from zarr.errors import ContainsGroupError  # type: ignore
    from zarr.storage import contains_group as real_contains_group  # type: ignore
    from zarr.storage import init_group  # type: ignore

    workflow = hf.Workflow.from_template_data(
        template_name="shard_race_test",
        tasks=[
            hf.Task(
                schema=hf.TaskSchema(
                    "shard_race_test",
                    inputs=[hf.Parameter("p2")],
                    outputs=[hf.Parameter("p1")],
                    actions=[hf.Action(script="test.py")],
                ),
                inputs=[hf.InputValue("p2", 5)],
                disable_array_outputs=["p1"],
            )
        ],
        path=tmp_path,
        store="zarr",
    )
    assert _legacy_shard_groups(workflow) == []
    run = list(workflow.get_EARs_of_tasks([workflow.tasks[0].insert_ID]))[0]
    param_ID = cast(int, run.data_idx["outputs.p1"])
    store = cast("ZarrPersistentStore", workflow._store)
    outer, mid, inner, _ = store._param_data_arr_grp_names(param_ID)
    arrays_group = store._get_parameter_user_array_group(mode="r+")
    inner_path = f"{arrays_group.path}/{outer}/{mid}/{inner}"

    # "another run" creates the shard out-of-band:
    init_group(arrays_group.store, path=inner_path)

    lied = False

    def lying_contains_group(store_, path=None):
        nonlocal lied
        if not lied and path == inner_path:
            lied = True
            return False
        return real_contains_group(store_, path)

    monkeypatch.setattr(zarr.hierarchy, "contains_group", lying_contains_group)

    # the unguarded primitive reproduces the race:
    with pytest.raises(ContainsGroupError):
        store._get_or_create_parameter_data_array_inner_group(param_ID, mode="r+")
    assert lied
    lied = False

    # the guarded accessor retries and returns the (existing) group:
    group = store._require_legacy_array_inner_group(param_ID)
    assert lied
    assert group.path == inner_path


@pytest.mark.parametrize("persistent", [False, True])
def test_zarr_legacy_shard_incomplete_metadata(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch, persistent: bool
) -> None:
    """A concurrent FSStore writer can expose .zgroup before it has written JSON."""
    workflow, _ = zarr_array_workflow
    store = cast("ZarrPersistentStore", workflow._store)
    group = store._get_or_create_parameter_data_array_inner_group(0)
    key = f"{group.path}/.zgroup"
    store_type = type(group.store)
    getitem = store_type.__getitem__
    reads = 0

    def read_metadata(storage: Any, name: str) -> bytes:
        nonlocal reads
        if name == key:
            reads += 1
            if persistent or reads == 1:
                return b""
        return getitem(storage, name)

    monkeypatch.setattr(store_type, "__getitem__", read_metadata)
    if persistent:
        with pytest.raises(json.JSONDecodeError):
            store._require_legacy_array_inner_group(0)
        assert reads == store._LEGACY_GROUP_CREATE_ATTEMPTS
    else:
        assert store._require_legacy_array_inner_group(0).path == group.path
        assert reads == 2


@pytest.mark.parametrize("remove_directory", [False, True])
def test_zarr_npz_only_output_missing_archive_raises(
    zarr_array_workflow: tuple,
    monkeypatch: pytest.MonkeyPatch,
    remove_directory: bool,
) -> None:
    workflow, run = zarr_array_workflow
    workflow.save_parameter("outputs.p1", np.arange(3), EAR_ID=run.id_)
    path = workflow._get_member_array_output_archive_path("p1", 0, 6)
    path.unlink()
    if remove_directory:
        path.parent.rmdir()
        path.parent.parent.rmdir()
        path.parent.parent.parent.rmdir()
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()
    with pytest.raises(FileNotFoundError, match="Missing NPZ archive"):
        workflow.get_parameter_data(run.data_idx["outputs.p1"])


@pytest.mark.parametrize("valid_zstd", [False, True])
def test_zarr_array_output_decode_rejects_corrupt_archive(
    zarr_array_workflow: tuple, monkeypatch: pytest.MonkeyPatch, valid_zstd: bool
) -> None:
    workflow, run = zarr_array_workflow
    workflow.save_parameter("outputs.p1", np.arange(3), EAR_ID=run.id_)
    path = workflow._get_member_array_output_archive_path("p1", 0, 6)
    entry_name = f"records/{run.id_}_-1/small.npz.zst"
    with zipfile.ZipFile(path) as source:
        contents = {name: source.read(name) for name in source.namelist()}
    corrupt_data = b"not an npz archive"
    contents[entry_name] = (
        zstd.ZstdCompressor(level=1).compress(corrupt_data)
        if valid_zstd
        else corrupt_data
    )
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_STORED) as target:
        for name, value in contents.items():
            target.writestr(name, value)
    monkeypatch.setattr(
        workflow._store,
        "_get_run_submission_metadata",
        lambda IDs: {ID: (0, 0, 6, 0) for ID in IDs},
    )
    workflow._store.parameter_cache.clear()

    with pytest.raises(ValueError if valid_zstd else zstd.ZstdError):
        workflow.get_parameter_data(run.data_idx["outputs.p1"])


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_store_pending_add_task(tmp_path: Path):
    """Check expected pending state after adding a task."""

    # make store: 0 tasks:
    store = JSONPersistentStore.make_test_store_from_spec(hf, [], dir=tmp_path)
    task_ID = store.add_task()
    assert store._pending.add_tasks == {task_ID: []}


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_store_pending_add_element(tmp_path: Path):
    """Check expected pending state after adding an element."""

    # make store: 1 task with 0 elements:
    store = JSONPersistentStore.make_test_store_from_spec(app=hf, spec=[{}], dir=tmp_path)
    elem_ID = store.add_element(task_ID=0)
    assert store._pending.add_elements == {
        elem_ID: JsonStoreElement(
            id_=elem_ID,
            is_pending=True,
            es_idx=0,
            task_ID=0,
            iteration_IDs=[],
            index=0,
            seq_idx={},
            src_idx={},
        )
    } and store._pending.add_task_element_IDs == {0: [0]}


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
@pytest.mark.parametrize("elem_ID", [0, 1])
def test_store_pending_add_element_iter(tmp_path: Path, elem_ID: int):
    """Check expected pending state after adding an element iteration."""

    # make store: 1 task with 2 elements and 0 iterations:
    store = JSONPersistentStore.make_test_store_from_spec(
        hf,
        [{"elements": [{}, {}]}],
        dir=tmp_path,
    )
    iter_ID = store.add_element_iteration(
        element_ID=elem_ID,
        data_idx={},
        schema_parameters=[],
    )
    assert store._pending.add_elem_iters == {
        iter_ID: JsonStoreElementIter(
            id_=iter_ID,
            is_pending=True,
            element_ID=elem_ID,
            EAR_IDs={},
            data_idx={},
            schema_parameters=[],
            EARs_initialised=False,
        )
    } and store._pending.add_elem_iter_IDs == {elem_ID: [iter_ID]}


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_store_pending_add_EAR(tmp_path: Path):
    """Check expected pending state after adding an EAR."""

    # make store: 1 task with 1 element and 1 iteration:
    store = JSONPersistentStore.make_test_store_from_spec(
        hf,
        [{"elements": [{"iterations": [{}]}]}],
        dir=tmp_path,
    )
    EAR_ID = store.add_EAR(
        elem_iter_ID=0,
        action_idx=0,
        commands_idx=[],
        data_idx={},
        metadata={},
    )
    assert store._pending.add_EARs == {
        EAR_ID: JsonStoreEAR(
            id_=EAR_ID,
            is_pending=True,
            elem_iter_ID=0,
            action_idx=0,
            commands_idx=[],
            data_idx={},
            metadata={},
        )
    }


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_get_task_elements_task_is_pending(tmp_path: Path):
    """Check we get an empty list when getting all task elements of a pending task to
    which no elements have been added."""
    # make store: 0 tasks:
    store = JSONPersistentStore.make_test_store_from_spec(hf, [], dir=tmp_path)
    task_ID = store.add_task()
    assert store.get_task_elements(task_ID, slice(0, None)) == []


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_get_task_elements_single_element_is_pending(tmp_path: Path):
    """Check expected return when getting all task elements of a persistent task that has
    a single pending element."""
    # make store: 1 task
    store = JSONPersistentStore.make_test_store_from_spec(hf, [{}], dir=tmp_path)
    store.add_element(task_ID=0)
    assert store.get_task_elements(0, slice(0, None)) == [
        {
            "id": 0,
            "is_pending": True,
            "element_idx": 0,
            "iteration_IDs": [],
            "task_ID": 0,
            "iterations": [],
        }
    ]


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_get_task_elements_multi_element_one_pending(tmp_path: Path):
    """Check expected return when getting all task elements of a persistent task that has
    a persistent element and a pending element."""
    # make store: 1 task with 1 element:
    store = JSONPersistentStore.make_test_store_from_spec(
        hf, [{"elements": [{}]}], dir=tmp_path
    )
    store.add_element(task_ID=0)
    assert store.get_task_elements(0, slice(0, None)) == [
        {
            "id": 0,
            "is_pending": False,
            "element_idx": 0,
            "iteration_IDs": [],
            "task_ID": 0,
            "iterations": [],
        },
        {
            "id": 1,
            "is_pending": True,
            "element_idx": 1,
            "iteration_IDs": [],
            "task_ID": 0,
            "iterations": [],
        },
    ]


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_get_task_elements_single_element_iter_pending(tmp_path: Path):
    """Check expected return when getting all task elements of a persistent task that has
    a persistent element with a pending iteration."""
    # make store: 1 task with 1 element:
    store = JSONPersistentStore.make_test_store_from_spec(
        hf, [{"elements": [{}]}], dir=tmp_path
    )
    store.add_element_iteration(element_ID=0, data_idx={}, schema_parameters=[])
    assert store.get_task_elements(0, slice(0, None)) == [
        {
            "id": 0,
            "is_pending": False,
            "element_idx": 0,
            "iteration_IDs": [0],
            "task_ID": 0,
            "iterations": [
                {
                    "id": 0,
                    "is_pending": True,
                    "element_ID": 0,
                    "EAR_IDs": {},
                    "data_idx": {},
                    "schema_parameters": [],
                    "EARs": {},
                }
            ],
        },
    ]


@pytest.mark.skip("need to refactor `make_test_store_from_spec`")
def test_get_task_elements_single_element_iter_EAR_pending(tmp_path: Path):
    """Check expected return when getting all task elements of a persistent task that has
    a persistent element with a persistent iteration and a pending EAR"""
    # make store: 1 task with 1 element with 1 iteration:
    store = JSONPersistentStore.make_test_store_from_spec(
        hf, [{"elements": [{"iterations": [{}]}]}], dir=tmp_path
    )
    store.add_EAR(elem_iter_ID=0, action_idx=0, commands_idx=[], data_idx={}, metadata={})
    assert store.get_task_elements(0, slice(0, None)) == [
        {
            "id": 0,
            "is_pending": False,
            "element_idx": 0,
            "iteration_IDs": [0],
            "task_ID": 0,
            "iterations": [
                {
                    "id": 0,
                    "is_pending": False,
                    "element_ID": 0,
                    "EAR_IDs": {0: [0]},
                    "data_idx": {},
                    "schema_parameters": [],
                    "EARs": {
                        0: [
                            {
                                "id_": 0,
                                "is_pending": True,
                                "elem_iter_ID": 0,
                                "action_idx": 0,
                                "commands_idx": [],
                                "data_idx": {},
                                "metadata": {},
                            }
                        ]
                    },
                },
            ],
        },
    ]


def test_make_zarr_store_zstd_compressor(tmp_path: Path):
    wk = make_test_data_YAML_workflow(
        workflow_name="workflow_1.yaml",
        path=tmp_path,
        store="zarr",
        store_kwargs={"compressor": "zstd"},
    )


def test_make_zarr_store_no_compressor(tmp_path: Path):
    wk = make_test_data_YAML_workflow(
        workflow_name="workflow_1.yaml",
        path=tmp_path,
        store="zarr",
        store_kwargs={"compressor": None},
    )


@pytest.mark.integration
@pytest.mark.skip(reason="Rechunking needs to be re-implemented.")
def test_zarr_rechunk_data_equivalent(tmp_path: Path):
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 101},
        repeats=3,
    )
    wk = hf.Workflow.from_template_data(
        tasks=[t1],
        template_name="test_run_rechunk",
        workflow_name="test_run_rechunk",
        path=tmp_path,
    )
    wk.submit(wait=True, status=False, add_to_known=False)
    wk.rechunk_runs(backup=True, status=False, chunk_size=None)  # None -> one chunk

    arr = cast("ZarrPersistentStore", wk._store)._get_EARs_task_array(0)  # type: ignore[attr-defined]
    assert arr.chunks == arr.shape

    bak_path = (Path(arr.store.path) / arr.path).with_suffix(".bak")
    arr_bak = zarr.open(bak_path)

    assert arr_bak.chunks == (1, 1, 10, 2)  # (elem, elem, iter, act)

    # check backup and new runs data are equal:
    assert np.all(arr[:] == arr_bak[:])

    # check attributes are equal:
    assert arr.attrs.asdict() == arr_bak.attrs.asdict()


@pytest.mark.integration
@pytest.mark.skip(reason="Rechunking needs to be re-implemented.")
def test_zarr_rechunk_data_equivalent_custom_chunk_size(tmp_path: Path):
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 101},
        repeats=3,
    )
    wk = hf.Workflow.from_template_data(
        tasks=[t1],
        template_name="test_run_rechunk",
        workflow_name="test_run_rechunk",
        path=tmp_path,
    )
    wk.submit(wait=True, status=False, add_to_known=False)
    wk.rechunk_runs(backup=True, status=False, chunk_size=(2, 2, 1, 2))

    arr = cast("ZarrPersistentStore", wk._store)._get_EARs_task_array(0)  # type: ignore[attr-defined]
    assert arr.chunks == (2, 2, 1, 2)  # (elem, elem, iter, act)

    bak_path = (Path(arr.store.path) / arr.path).with_suffix(".bak")
    arr_bak = zarr.open(bak_path)

    assert arr_bak.chunks == (1, 1, 10, 2)  # (elem, elem, iter, act)

    # check backup and new runs data are equal:
    assert np.all(arr[:] == arr_bak[:])


@pytest.mark.integration
@pytest.mark.skip(reason="Rechunking needs to be re-implemented.")
def test_zarr_rechunk_data_no_backup_load_runs(tmp_path: Path):
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 101},
        repeats=3,
    )
    wk = hf.Workflow.from_template_data(
        tasks=[t1],
        template_name="test_run_rechunk",
        workflow_name="test_run_rechunk",
        path=tmp_path,
    )
    wk.submit(wait=True, status=False, add_to_known=False)
    wk.rechunk_runs(backup=False, status=False)

    arr = cast("ZarrPersistentStore", wk._store)._get_EARs_task_array(0)  # type: ignore[attr-defined]

    bak_path = (Path(arr.store.path) / arr.path).with_suffix(".bak")
    assert not bak_path.is_file()

    # check we can load runs:
    runs = wk._store._get_persistent_EARs(id_lst=list(range(wk.num_EARs)))
    run_ID = []
    for i in runs.values():
        run_ID.append(i.id_)


@pytest.mark.integration
@pytest.mark.skip(reason="Rechunking needs to be re-implemented.")
def test_zarr_rechunk_data_no_backup_load_parameter_base(tmp_path: Path):
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 101},
        repeats=3,
    )
    wk = hf.Workflow.from_template_data(
        tasks=[t1],
        template_name="test_run_rechunk",
        workflow_name="test_run_rechunk",
        path=tmp_path,
    )
    wk.submit(wait=True, status=False, add_to_known=False)

    params_old = wk.get_all_parameter_data()
    wk.rechunk_parameter_base(backup=False, status=False)

    wk = wk.reload()
    params_new = wk.get_all_parameter_data()
    assert params_new == params_old

    arr = cast("ZarrPersistentStore", wk._store)._get_parameter_base_array()  # type: ignore[attr-defined]

    bak_path = (Path(arr.store.path) / arr.path).with_suffix(".bak")
    assert not bak_path.is_file()

    # check we can load parameters:
    param_IDs = []
    for i in wk.get_all_parameters():
        param_IDs.append(i.id_)


def test_zarr_get_all_parameters_with_unassigned_outputs(tmp_path: Path):
    schema = hf.TaskSchema(
        objective="conditional_output",
        inputs=[hf.SchemaInput("p1")],
        outputs=[hf.SchemaOutput("p2")],
        actions=[
            hf.Action(
                commands=[hf.Command("echo <<parameter:p1>>", stdout="<<parameter:p2>>")],
                rules=[hf.ActionRule(path="inputs.p1", condition={"value.less_than": 2})],
            )
        ],
    )
    workflow = hf.Workflow.from_template_data(
        template_name="unassigned_outputs",
        tasks=[hf.Task(schema, sequences=[hf.ValueSequence("inputs.p1", [1, 2])])],
        path=tmp_path,
        store="zarr",
    )
    elements = workflow.tasks[0].elements
    output_IDs: list[int] = []
    input_IDs: list[int] = []
    for element in elements:
        output_ID = element.iterations[0].data_idx["outputs.p2"]
        input_ID = element.iterations[0].data_idx["inputs.p1"]
        assert isinstance(output_ID, int)
        assert isinstance(input_ID, int)
        output_IDs.append(output_ID)
        input_IDs.append(input_ID)
    run = elements[0].iterations[0].action_runs[0]
    assert "EAR_ID" in workflow.get_parameter_source(output_IDs[0])
    assert "EAR_ID" not in workflow.get_parameter_source(output_IDs[1])

    reloaded = hf.Workflow(workflow.path)
    data = reloaded.get_all_parameter_data()
    assert [data[ID] for ID in output_IDs] == [None, None]
    assert reloaded.get_parameter_set_statuses(output_IDs) == [False, False]

    workflow.add_submission()
    workflow.save_parameter("outputs.p2", 101, EAR_ID=run.id_)
    reloaded = hf.Workflow(workflow.path)
    data = reloaded.get_all_parameter_data()
    assert [data[ID] for ID in output_IDs] == [101, None]
    assert reloaded.get_parameter_set_statuses(output_IDs) == [True, False]
    assert [data[ID] for ID in input_IDs] == [1, 2]


def test_get_parameter_sources_duplicate_ids(tmp_path):
    wk = make_workflow(
        schemas_spec=[[{"p1": None}, ("p1",), "t1"]],
        local_inputs={0: ("p1",)},
        path=tmp_path,
    )
    id_lst = [0, 1, 1, 2, 0]
    src = wk._store.get_parameter_sources(id_lst)
    assert len(src) == len(id_lst)
    assert src[0] == src[4]
    assert src[1] == src[2]


def _transform_jobscript_dependencies_to_encodable(
    deps: dict[tuple[int, int], dict[tuple[int, int], dict[str, Any]]],
) -> dict[str, list[dict[str, Any]]]:
    """Transform a dict of jobscript dependencies written in a more testing-friendly/
    convenient format into the format expected by the method
    `ZarrPersistentStore._encode_jobscript_block_dependencies`.

    """
    max_js_idx = max(i[0] for i in deps)
    sub_js: dict[str, list[dict[str, Any]]] = {
        "jobscripts": [
            {"blocks": [], "index": js_idx} for js_idx in range(max_js_idx + 1)
        ]
    }
    for (js_idx, blk_idx), deps_i in deps.items():
        sub_js["jobscripts"][js_idx]["blocks"].append(
            {
                "dependencies": [[[k[0], k[1]], v] for k, v in deps_i.items()],
                "index": blk_idx,
            }
        )
    return sub_js


def test_zarr_encode_jobscript_block_dependencies_element_mapping_array_non_array_equivalence():
    deps_1 = {
        (0, 0): {},
        (1, 0): {(0, 0): {"js_element_mapping": {0: [0]}, "is_array": True}},
    }
    deps_2 = {
        (0, 0): {},
        (1, 0): {(0, 0): {"js_element_mapping": {0: np.array([0])}, "is_array": True}},
    }
    deps_1 = _transform_jobscript_dependencies_to_encodable(deps_1)
    deps_2 = _transform_jobscript_dependencies_to_encodable(deps_2)
    arr_1 = ZarrPersistentStore._encode_jobscript_block_dependencies(deps_1)
    arr_2 = ZarrPersistentStore._encode_jobscript_block_dependencies(deps_2)
    assert np.array_equal(arr_1, arr_2)


def test_zarr_encode_decode_jobscript_block_dependencies():

    deps = {
        (0, 0): {},
        (1, 0): {
            (0, 0): {
                "js_element_mapping": {0: [0], 1: [1]},
                "is_array": True,
            }
        },
        (2, 0): {
            (1, 0): {
                "js_element_mapping": {0: [0, 1], 1: [0, 1]},
                "is_array": False,
            }
        },
        (2, 1): {
            (0, 0): {"js_element_mapping": {0: [0, 1]}, "is_array": False},
            (2, 0): {"js_element_mapping": {0: [0, 1]}, "is_array": False},
        },
    }
    deps_t = _transform_jobscript_dependencies_to_encodable(deps)
    arr = ZarrPersistentStore._encode_jobscript_block_dependencies(deps_t)
    assert np.array_equal(
        arr,
        np.array(
            [
                2,
                0,
                0,
                12,
                1,
                0,
                9,
                0,
                0,
                1,
                2,
                0,
                0,
                2,
                1,
                1,
                14,
                2,
                0,
                11,
                1,
                0,
                0,
                3,
                0,
                0,
                1,
                3,
                1,
                0,
                1,
                18,
                2,
                1,
                7,
                0,
                0,
                0,
                3,
                0,
                0,
                1,
                7,
                2,
                0,
                0,
                3,
                0,
                0,
                1,
            ]
        ),
    )
    deps_rt = ZarrPersistentStore._decode_jobscript_block_dependencies(arr)
    assert deps_rt == deps


def test_zarr_encode_decode_jobscript_block_dependencies_large_many_to_one():
    deps = {
        (0, 0): {},
        (1, 0): {
            (0, 0): {"js_element_mapping": {0: list(range(1_000_000))}, "is_array": False}
        },
    }
    deps_t = _transform_jobscript_dependencies_to_encodable(deps)
    arr = ZarrPersistentStore._encode_jobscript_block_dependencies(deps_t)
    deps_rt = ZarrPersistentStore._decode_jobscript_block_dependencies(arr)
    assert deps_rt == deps


def test_zarr_encode_decode_jobscript_block_dependencies_large_one_to_one():
    deps = {
        (0, 0): {},
        (1, 0): {
            (0, 0): {
                "js_element_mapping": {i: [i] for i in range(1_000_000)},
                "is_array": False,
            }
        },
    }
    deps_t = _transform_jobscript_dependencies_to_encodable(deps)
    arr = ZarrPersistentStore._encode_jobscript_block_dependencies(deps_t)
    deps_rt = ZarrPersistentStore._decode_jobscript_block_dependencies(arr)
    assert deps_rt == deps


@pytest.mark.parametrize(
    "array",
    (
        np.array([]),
        np.empty(0),
        np.empty((0, 1, 2)),
        np.array([1, 2, 3]),
        np.array([[1, 2, 3], [4, 5, 6]]),
    ),
)
def test_zarr_save_persistent_array_shape(tmp_path, array):
    s1 = make_schemas(({"p1": None}, ()))
    t1 = hf.Task(schema=s1, inputs={"p1": array})
    wk = hf.Workflow.from_template_data(
        template_name="test_save_empty_array",
        tasks=[t1],
        path=tmp_path,
    )
    assert array.shape == wk.tasks[0].elements[0].get("inputs.p1")[:].shape


def test_zarr_single_chunk_threshold(tmp_path):
    # test very large arrays (> ~1 GB) are saved using multiple chunks
    array = np.zeros(
        268_435_456
    )  # ~ 2.147483647 GB; greater than blosc's max buffer size
    s1 = make_schemas(({"p1": None}, ()))
    t1 = hf.Task(schema=s1, inputs={"p1": array})
    wk = hf.Workflow.from_template_data(
        template_name="test_large_array",
        tasks=[t1],
        path=tmp_path,
    )


@pytest.mark.parametrize("store", ["json", "zarr"])
def test_store_parameter_encode_decode_types(tmp_path, store):

    (s1,) = make_schemas(
        (
            {
                "p1": NullDefault.NULL,
                "p2": NullDefault.NULL,
                "p3": NullDefault.NULL,
                "p4": NullDefault.NULL,
                "p5": NullDefault.NULL,
                "p6": NullDefault.NULL,
                "p7": NullDefault.NULL,
                "p8": NullDefault.NULL,
                "p9": NullDefault.NULL,
            },
            tuple(),
        ),
    )

    p1 = [1, 2, 3]
    p2 = (1, 2, 3)
    p3 = {1, 2, 3}
    p4 = None
    p5 = np.arange(10)
    p6 = np.ma.array(np.arange(10), mask=np.random.randint(0, 2, 10))
    p7 = [[1, 2], (3, 4), {5, 6}]
    p8 = np.ma.array(np.arange(10), mask=np.ones(10))  # fully masked
    p9 = {
        "a2": np.ma.array(np.arange(10), mask=np.ones(10), fill_value=999)
    }  # custom fill value

    t1 = hf.Task(
        schema=s1,
        inputs={
            "p1": p1,
            "p2": p2,
            "p3": p3,
            "p4": p4,
            "p5": p5 if store == "zarr" else None,
            "p6": p6 if store == "zarr" else None,
            "p7": p7,
            "p8": p8 if store == "zarr" else None,
            "p9": p9 if store == "zarr" else None,
        },
    )

    wk = hf.Workflow.from_template_data(
        template_name="test_store_encoders",
        tasks=[t1],
        store=store,
        path=tmp_path,
    )

    assert wk.tasks[0].elements[0].get("inputs.p1") == p1
    assert wk.tasks[0].elements[0].get("inputs.p2") == p2
    assert wk.tasks[0].elements[0].get("inputs.p3") == p3
    assert wk.tasks[0].elements[0].get("inputs.p4") == p4
    assert wk.tasks[0].elements[0].get("inputs.p7") == p7

    if store == "zarr":
        assert np.allclose(wk.tasks[0].elements[0].get("inputs.p5"), p5)
        assert np.ma.allclose(wk.tasks[0].elements[0].get("inputs.p6"), p6)
        assert np.ma.allclose(wk.tasks[0].elements[0].get("inputs.p8"), p8)
        assert np.ma.allclose(wk.tasks[0].elements[0].get("inputs.p9.a2"), p9["a2"])
        assert (
            wk.tasks[0].elements[0].get("inputs.p9")["a2"].fill_value
            == p9["a2"].fill_value
        )
