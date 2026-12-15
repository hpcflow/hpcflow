from __future__ import annotations
from datetime import timedelta
from typing import Any
from typing_extensions import TypedDict
import numpy as np
import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.core.errors import (
    MissingEnvironmentError,
    MissingEnvironmentExecutableError,
    MissingEnvironmentExecutableInstanceError,
    MultipleEnvironmentsError,
)
from hpcflow.sdk.core.utils import timedelta_format, timedelta_parse
from hpcflow.sdk.submission.jobscript import (
    group_resource_map_into_jobscripts,
    merge_jobscripts_across_tasks,
)
from hpcflow.sdk.submission.types import JobScriptCreationArguments


class _Example(TypedDict):
    resources: list[list[int]]
    expected: list[dict[str, Any]]


@pytest.mark.parametrize("min_jobscripts", [False, True])
@pytest.mark.parametrize(
    ("dependencies", "resource_hashes", "expected_min", "expected_parallel"),
    [
        ([[], [0], [], [0, 2]], ["same"] * 4, [[0, 1, 2, 3]], [[0, 1], [2], [3]]),
        ([[], [], [], []], ["same"] * 4, [[0, 1, 2, 3]], [[0], [1], [2], [3]]),
        (
            [[], [0], [], [2]],
            ["same", "same", "other", "other"],
            [[0, 1], [2, 3]],
            [[0, 1], [2, 3]],
        ),
    ],
)
def test_merge_jobscripts_preserves_independent_tasks(
    min_jobscripts: bool,
    dependencies: list[list[int]],
    resource_hashes: list[str],
    expected_min: list[list[int]],
    expected_parallel: list[list[int]],
) -> None:
    jobscripts: dict[int, JobScriptCreationArguments] = {
        idx: {
            "task_insert_IDs": [idx],
            "task_actions": [(idx, 0, 0)],
            "task_elements": {0: [0]},
            "EAR_ID": np.array([[idx]]),
            "task_loop_idx": [{}],
            "dependencies": {
                dep: {"js_element_mapping": {0: [0]}, "is_array": True} for dep in deps
            },
            "resource_hash": resource_hashes[idx],
        }
        for idx, deps in enumerate(dependencies)
    }
    merged = merge_jobscripts_across_tasks(jobscripts, min_jobscripts=min_jobscripts)

    expected = expected_min if min_jobscripts else expected_parallel
    assert [js["task_insert_IDs"] for js in merged.values()] == expected
    assert sorted(
        run_id for js in merged.values() for run_id in js["EAR_ID"].ravel().tolist()
    ) == list(range(4))
    for idx, js in merged.items():
        assert set(js["dependencies"]).issubset(merged)
        assert idx not in js["dependencies"]


def test_group_resource_map_into_jobscripts() -> None:
    # x-axis corresponds to elements; y-axis corresponds to actions:
    examples: tuple[_Example, ...] = (
        {
            "resources": [
                [1, 1, 1, 2, -1, 2, 4, -1, 1],
                [1, 3, 1, 2, 2, 2, 4, 4, 1],
                [1, 1, 3, 2, 2, 2, 4, -1, 1],
            ],
            "expected": [
                {
                    "resources": 1,
                    "elements": {0: [0, 1, 2], 1: [0], 2: [0, 1], 8: [0, 1, 2]},
                },
                {"resources": 2, "elements": {3: [0, 1, 2], 4: [1, 2], 5: [0, 1, 2]}},
                {"resources": 4, "elements": {6: [0, 1, 2], 7: [1]}},
                {"resources": 3, "elements": {1: [1]}},
                {"resources": 1, "elements": {1: [2]}},
                {"resources": 3, "elements": {2: [2]}},
            ],
        },
        {
            "resources": [
                [2, 2, -1],
                [8, 8, 1],
                [4, 4, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0], 1: [0]}},
                {"resources": 1, "elements": {2: [1, 2]}},
                {"resources": 8, "elements": {0: [1], 1: [1]}},
                {"resources": 4, "elements": {0: [2], 1: [2]}},
            ],
        },
        {
            "resources": [
                [2, 2, -1],
                [2, 2, 1],
                [4, 4, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0, 1], 1: [0, 1]}},
                {"resources": 1, "elements": {2: [1, 2]}},
                {"resources": 4, "elements": {0: [2], 1: [2]}},
            ],
        },
        {
            "resources": [
                [2, 1, 2],
                [1, 1, 1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 1, "elements": {1: [0, 1, 2]}},
                {"resources": 2, "elements": {0: [0], 2: [0]}},
                {"resources": 1, "elements": {0: [1, 2], 2: [1, 2]}},
            ],
        },
        {
            "resources": [
                [2, -1, 2],
                [1, 1, 1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0], 2: [0]}},
                {"resources": 1, "elements": {0: [1, 2], 1: [1, 2], 2: [1, 2]}},
            ],
        },
        {
            "resources": [
                [1, 1],
                [1, 1],
                [1, 1],
            ],
            "expected": [{"resources": 1, "elements": {0: [0, 1, 2], 1: [0, 1, 2]}}],
        },
        {
            "resources": [
                [1, 1, 1],
                [1, 1, -1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 1, "elements": {0: [0, 1, 2], 1: [0, 1, 2], 2: [0, 2]}}
            ],
        },
        {
            "resources": [
                [1, 1, -1],
                [1, 1, 1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 1, "elements": {0: [0, 1, 2], 1: [0, 1, 2], 2: [1, 2]}}
            ],
        },
        {
            "resources": [
                [2, 2, -1],
                [4, 4, 1],
                [4, 4, -1],
                [2, 2, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0], 1: [0]}},
                {"resources": 1, "elements": {2: [1, 3]}},
                {"resources": 4, "elements": {0: [1, 2], 1: [1, 2]}},
                {"resources": 2, "elements": {0: [3], 1: [3]}},
            ],
        },
        {
            "resources": [
                [2, 2, -1],
                [4, 4, 1],
                [4, 4, -1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0], 1: [0]}},
                {"resources": 1, "elements": {2: [1, 3]}},
                {"resources": 4, "elements": {0: [1, 2], 1: [1, 2]}},
                {"resources": 1, "elements": {0: [3], 1: [3]}},
            ],
        },
        {
            "resources": [
                [2, 2, -1],
                [4, 4, 1],
                [4, 8, -1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0], 1: [0]}},
                {"resources": 1, "elements": {2: [1, 3]}},
                {"resources": 4, "elements": {0: [1, 2], 1: [1]}},
                {"resources": 8, "elements": {1: [2]}},
                {"resources": 1, "elements": {0: [3], 1: [3]}},
            ],
        },
        {
            "resources": [
                [2, 2, -1],
                [4, 4, 1],
                [4, -1, -1],
                [1, 1, 1],
            ],
            "expected": [
                {"resources": 2, "elements": {0: [0], 1: [0]}},
                {"resources": 1, "elements": {2: [1, 3]}},
                {"resources": 4, "elements": {0: [1, 2], 1: [1]}},
                {"resources": 1, "elements": {0: [3], 1: [3]}},
            ],
        },
    )
    for i in examples:
        jobscripts_i, _ = group_resource_map_into_jobscripts(i["resources"])
        assert jobscripts_i == i["expected"]


def test_timedelta_parse_format_round_trip() -> None:
    td = timedelta(days=2, hours=25, minutes=92, seconds=77)
    td_str = timedelta_format(td)
    assert td_str == timedelta_format(timedelta_parse(td_str))


def test_raise_missing_env_executable(tmp_path) -> None:
    exec_name = (
        "my_executable"  # null_env (the default) has no executable "my_executable"
    )
    ts = hf.TaskSchema(
        objective="test_sub",
        actions=[hf.Action(commands=[hf.Command(command=f"<<executable:{exec_name}>>")])],
    )
    t1 = hf.Task(schema=ts)
    wkt = hf.WorkflowTemplate(
        name="test_sub",
        tasks=[t1],
    )
    wk = hf.Workflow.from_template(wkt, path=tmp_path)
    with pytest.raises(MissingEnvironmentExecutableError):
        wk.add_submission()


def test_raise_missing_matching_env_executable(
    tmp_path, reload_template_components
) -> None:
    """The executable label exists, but no a matching instance."""
    env_name = "my_hpcflow_env"
    exec_label = "my_exec_name"
    env = hf.Environment(
        name=env_name,
        executables=[
            hf.Executable(
                label=exec_label,
                instances=[
                    hf.ExecutableInstance(
                        command="command", num_cores=1, parallel_mode=None
                    )
                ],
            )
        ],
    )
    hf.envs.add_object(env, skip_duplicates=True)

    ts = hf.TaskSchema(
        objective="test_sub",
        actions=[
            hf.Action(
                environments=[hf.ActionEnvironment(environment=env_name)],
                commands=[hf.Command(command=f"<<executable:{exec_label}>>")],
            )
        ],
    )
    t1 = hf.Task(schema=ts)
    wkt = hf.WorkflowTemplate(
        name="test_sub",
        tasks=[t1],
        resources={"any": {"num_cores": 2}},
    )
    wk = hf.Workflow.from_template(wkt, path=tmp_path)
    with pytest.raises(MissingEnvironmentExecutableInstanceError):
        wk.add_submission()


def test_no_raise_matching_env_executable(tmp_path, reload_template_components) -> None:
    env_name = "my_hpcflow_env"
    exec_label = "my_exec_name"
    env = hf.Environment(
        name=env_name,
        executables=[
            hf.Executable(
                label=exec_label,
                instances=[
                    hf.ExecutableInstance(
                        command="command", num_cores=2, parallel_mode=None
                    )
                ],
            )
        ],
    )
    hf.envs.add_object(env, skip_duplicates=True)

    ts = hf.TaskSchema(
        objective="test_sub",
        actions=[
            hf.Action(
                environments=[hf.ActionEnvironment(environment=env_name)],
                commands=[hf.Command(command=f"<<executable:{exec_label}>>")],
            )
        ],
    )
    t1 = hf.Task(schema=ts)
    wkt = hf.WorkflowTemplate(
        name="test_sub",
        tasks=[t1],
        resources={"any": {"num_cores": 2}},
    )
    wk = hf.Workflow.from_template(wkt, path=tmp_path)
    wk.add_submission()


def test_raise_missing_env(tmp_path) -> None:
    env_name = "my_hpcflow_env"
    ts = hf.TaskSchema(
        objective="test_sub",
        actions=[hf.Action(environments=[hf.ActionEnvironment(environment=env_name)])],
    )
    t1 = hf.Task(schema=ts)
    wkt = hf.WorkflowTemplate(
        name="test_sub",
        tasks=[t1],
    )
    wk = hf.Workflow.from_template(wkt, path=tmp_path)
    with pytest.raises(MissingEnvironmentError):
        wk.add_submission()


@pytest.mark.parametrize(
    ("schema_name", "registered_name"),
    [("solver_env", "solver"), ("solver", "solver_env")],
)
def test_submission_resolves_environment_alias(
    tmp_path, reload_template_components, monkeypatch, schema_name, registered_name
) -> None:
    monkeypatch.setattr(hf, "environment_name_suffix", "_env")
    hf.envs.add_object(hf.Environment(name=registered_name, specifiers={"version": "1"}))
    schema = hf.TaskSchema(
        objective="alias_submission",
        actions=[hf.Action(environments=[hf.ActionEnvironment(schema_name)])],
    )
    template = hf.WorkflowTemplate(
        name="alias_submission",
        environments={"solver": {"version": "1"}},
        tasks=[hf.Task(schema=schema)],
    )
    workflow = hf.Workflow.from_template(template, path=tmp_path)
    submission = workflow.add_submission(status=False)
    assert submission is not None
    assert (
        submission.environments.get(name=schema_name, version="1").name == registered_name
    )
    reopened = hf.Workflow(workflow.path)
    assert (
        reopened.submissions[0].environments.get(name=schema_name, version="1").name
        == registered_name
    )


@pytest.mark.parametrize("method", [None, "micromamba"])
def test_submission_requires_method_when_method_variants_coexist(
    tmp_path, reload_template_components, method
) -> None:
    name = "method_variant_env"
    hf.envs.add_object(hf.Environment(name=name))
    for variant in ("uv", "micromamba"):
        hf.envs.add_object(hf.Environment(name=name, specifiers={"method": variant}))
    schema = hf.TaskSchema(
        objective="method_variant_submission",
        actions=[hf.Action(environments=[hf.ActionEnvironment(name)])],
    )
    template = hf.WorkflowTemplate(
        name="method_variant_submission",
        environments={name: {"method": method}} if method else None,
        tasks=[hf.Task(schema=schema)],
    )
    workflow = hf.Workflow.from_template(template, path=tmp_path)
    if method is None:
        with pytest.raises(MultipleEnvironmentsError):
            workflow.add_submission(status=False)
    else:
        submission = workflow.add_submission(status=False)
        assert submission is not None
        assert submission.environments.get(name=name, method=method).specifiers == {
            "method": method
        }


def test_custom_env_and_executable(tmp_path, reload_template_components) -> None:
    env_name = "my_hpcflow_env"
    exec_label = "my_exec_name"
    env = hf.Environment(
        name=env_name,
        executables=[
            hf.Executable(
                label=exec_label,
                instances=[
                    hf.ExecutableInstance(
                        command="command", num_cores=1, parallel_mode=None
                    )
                ],
            )
        ],
    )
    hf.envs.add_object(env, skip_duplicates=True)

    ts = hf.TaskSchema(
        objective="test_sub",
        actions=[
            hf.Action(
                environments=[hf.ActionEnvironment(environment=env_name)],
                commands=[hf.Command(command=f"<<executable:{exec_label}>>")],
            )
        ],
    )
    t1 = hf.Task(schema=ts)
    wkt = hf.WorkflowTemplate(
        name="test_sub",
        tasks=[t1],
    )
    wk = hf.Workflow.from_template(wkt, path=tmp_path)
    wk.add_submission()


def test_unique_schedulers_one_direct(tmp_path) -> None:
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
    )
    t2 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
    )
    wkt = hf.WorkflowTemplate(name="temp", tasks=[t1, t2])
    wk = hf.Workflow.from_template(
        template=wkt,
        path=tmp_path,
    )
    sub = wk.add_submission()
    assert sub is not None
    scheds = sub.get_unique_schedulers()

    assert len(scheds) == 1


def test_unique_schedulers_one_direct_distinct_resources(tmp_path) -> None:
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"num_cores": 1}},
    )
    t2 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"num_cores": 2}},
    )
    wkt = hf.WorkflowTemplate(name="temp", tasks=[t1, t2])
    wk = hf.Workflow.from_template(
        template=wkt,
        path=tmp_path,
    )
    sub = wk.add_submission()
    assert sub is not None
    scheds = sub.get_unique_schedulers()

    assert len(scheds) == 1


@pytest.mark.slurm
def test_unique_schedulers_one_SLURM(modifiable_config, tmp_path) -> None:
    hf.config.add_scheduler("slurm")
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "slurm"}},
    )
    t2 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "slurm"}},
    )
    wkt = hf.WorkflowTemplate(name="temp", tasks=[t1, t2])
    wk = hf.Workflow.from_template(
        template=wkt,
        path=tmp_path,
    )
    sub = wk.add_submission()
    assert sub is not None
    scheds = sub.get_unique_schedulers()

    assert len(scheds) == 1


@pytest.mark.slurm
def test_unique_schedulers_one_SLURM_distinct_resources(
    modifiable_config, tmp_path
) -> None:
    hf.config.add_scheduler("slurm")
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "slurm", "num_cores": 1}},
    )
    t2 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "slurm", "num_cores": 2}},
    )
    wkt = hf.WorkflowTemplate(name="temp", tasks=[t1, t2])
    wk = hf.Workflow.from_template(
        template=wkt,
        path=tmp_path,
    )
    sub = wk.add_submission()
    assert sub is not None
    scheds = sub.get_unique_schedulers()

    assert len(scheds) == 1


@pytest.mark.slurm
def test_unique_schedulers_two_direct_and_SLURM(modifiable_config, tmp_path) -> None:
    hf.config.add_scheduler("slurm")
    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "direct"}},
    )
    t2 = hf.Task(
        schema=hf.task_schemas.test_t1_conditional_OS,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "slurm"}},
    )
    wkt = hf.WorkflowTemplate(name="temp", tasks=[t1, t2])
    wk = hf.Workflow.from_template(
        template=wkt,
        path=tmp_path,
    )
    sub = wk.add_submission()
    assert sub is not None
    scheds = sub.get_unique_schedulers()

    assert len(scheds) == 2


def test_scheduler_config_defaults(modifiable_config, tmp_path) -> None:
    """Check default options defined in the config are merged into jobscript resources."""

    # note we use the `shebang_executable` for this test. On Windows, this will not be
    # included in the jobscript, so it is effectively ignored, but the test is still
    # valid.
    hf.config.set("schedulers.direct.defaults.shebang_executable", ["/bin/bash"])

    t1 = hf.Task(
        schema=hf.task_schemas.test_t1_ps,
        inputs={"p1": 1},
        resources={"any": {"scheduler": "direct"}},
    )
    t2 = hf.Task(
        schema=hf.task_schemas.test_t1_ps,
        inputs={"p1": 1},
        resources={
            "any": {
                "scheduler": "direct",
                "scheduler_args": {"shebang_executable": ["bash"]},
            }
        },
    )
    wkt = hf.WorkflowTemplate(name="temp", tasks=[t1, t2])
    wk = hf.Workflow.from_template(
        template=wkt,
        path=tmp_path,
    )
    sub = wk.add_submission()
    assert sub is not None
    assert sub.jobscripts[0].resources.scheduler_args == {
        "shebang_executable": ["/bin/bash"]
    }
    assert sub.jobscripts[1].resources.scheduler_args == {"shebang_executable": ["bash"]}


def test_submission_snapshots_provisioning_and_refreshes_git(
    tmp_path, reload_template_components, monkeypatch
) -> None:
    from hpcflow.sdk.environments.editable import EditableSource

    state = {"revision": "provisioned-revision", "dirty": False}

    def provenance(source):
        return {**source.identity(), "mutable": True, **state}

    monkeypatch.setattr(EditableSource, "provenance", provenance)
    original = {
        "installation": {
            "editable_sources": [
                {
                    "package": "formable",
                    "path": str(tmp_path),
                    "revision": "provisioned-revision",
                }
            ]
        },
        "recipe": {"lock": "preserved"},
    }
    env = hf.Environment(name="snapshot_env", provisioning=original)
    hf.envs.add_object(env)
    schema = hf.TaskSchema(
        objective="snapshot_test",
        actions=[
            hf.Action(
                environments=[hf.ActionEnvironment(environment=env.name)],
                commands=[hf.Command(command="echo test")],
            )
        ],
    )
    template = hf.WorkflowTemplate(name="snapshot", tasks=[hf.Task(schema=schema)])
    wk = hf.Workflow.from_template(template, path=tmp_path)
    state.update(revision="submission-revision", dirty=True)
    wk.add_submission()
    first = wk.submissions[0].environments.get(name=env.name).provisioning
    assert first is not None and env.provisioning is not None
    assert first["submission"]["editable_sources"][0]["revision"] == "submission-revision"
    assert first["submission"]["editable_sources"][0]["dirty"] is True
    assert "submission" not in env.provisioning
    assert first["installation"] == original["installation"]
    state.update(revision="later-revision", dirty=False)
    wk.add_task(hf.Task(schema=schema))
    wk.add_submission()
    second = wk.submissions[1].environments.get(name=env.name).provisioning
    assert second is not None
    assert second["submission"]["editable_sources"][0]["revision"] == "later-revision"
    # Reopen from disk: the first submission remains a standalone snapshot.
    reopened = hf.Workflow(wk.path)
    saved = reopened.submissions[0].environments.get(name=env.name).provisioning
    assert saved == first
