"""Workflow diagrams plan real input dependencies without executing commands."""

from pathlib import Path
from xml.etree import ElementTree as ET

from hpcflow.app import app as hf
from hpcflow.sdk.diagrams import (
    graph_from_workflow,
    render_template,
    render_workflow,
    write_workflow_diagram,
)


def make_template():
    producer = hf.TaskSchema(
        objective="diagram_producer",
        inputs=[hf.SchemaInput("diagram_seed")],
        outputs=[hf.SchemaOutput("diagram_result")],
        actions=[
            hf.Action(
                commands=[
                    hf.Command(
                        "echo SHOULD_NOT_RUN <<parameter:diagram_seed>>",
                        stdout="<<parameter:diagram_result>>",
                    )
                ]
            )
        ],
    )
    consumer = hf.TaskSchema(
        objective="diagram_consumer",
        inputs=[hf.SchemaInput("diagram_result")],
        actions=[
            hf.Action(
                commands=[hf.Command("echo SHOULD_NOT_RUN <<parameter:diagram_result>>")]
            )
        ],
    )
    return hf.WorkflowTemplate(
        name="ordinary_workflow",
        tasks=[
            hf.Task(producer, inputs={"diagram_seed": 17}),
            hf.Task(consumer),
            hf.Task(consumer),
        ],
    )


def test_template_preview_is_repeatable_and_preserves_the_callers_template(
    tmp_path: Path,
) -> None:
    template = make_template()
    before, _ = template.to_json_like()
    first = render_template(template)
    assert first == render_template(template)
    assert template.workflow is None
    assert template.to_json_like()[0] == before
    # A real workflow can still be created from the original template afterwards.
    workflow = hf.Workflow.from_template(
        template,
        path=tmp_path,
        name="ordinary",
        name_add_timestamp=False,
        name_use_dir=False,
        store="json",
    )
    assert not workflow.submissions
    assert "diagram_seed" in first
    assert (
        len(
            ET.fromstring(first).findall(
                './/{http://www.w3.org/2000/svg}rect[@class="node"]'
            )
        )
        == 3
    )


def test_existing_workflow_exports_unique_task_ids_schema_links_and_local_inputs(
    tmp_path: Path,
) -> None:
    workflow = hf.Workflow.from_template(
        make_template(),
        path=tmp_path,
        name="ordinary",
        name_add_timestamp=False,
        name_use_dir=False,
        store="json",
    )
    graph = graph_from_workflow(workflow)
    assert len({task["name"] for task in graph["tasks"]}) == 3
    assert graph["tasks"][1]["schema"] == graph["tasks"][2]["schema"]
    assert graph["task_inputs"][0] == [("diagram_seed", 17)]
    assert graph["task_inputs"][1] == []
    assert graph["edges"] == [[0, 0, 1, 0], [0, 0, 2, 0]]
    svg = render_workflow(workflow, task_links={"diagram_consumer": "consumer.html"})
    assert svg.count('href="consumer.html"') == 2
    assert not workflow.submissions
    output = write_workflow_diagram(workflow, tmp_path / "ordinary.svg")
    assert output.read_text(encoding="utf-8") == render_workflow(workflow)


def test_symbolic_loops_are_extracted_from_the_planned_workflow(tmp_path: Path) -> None:
    template = make_template()
    template.loops.append(hf.Loop(tasks=[0, 1], num_iterations=3, name="repeat"))
    assert 'class="loop"' in render_template(template)
    workflow = hf.Workflow.from_template(
        template,
        path=tmp_path,
        name="loop",
        name_add_timestamp=False,
        name_use_dir=False,
        store="json",
    )
    graph = graph_from_workflow(workflow)
    assert graph["loops"][0]["tasks"] == [0, 1]
    assert graph["loops"][0]["iterations"] == 3
    assert graph["loops"][0]["termination_task"] == 1
    assert 'class="loop"' in render_workflow(workflow)


def test_sequence_inputs_show_values_instead_of_store_references(tmp_path: Path) -> None:
    template = make_template()
    element_set = template.tasks[0].element_sets[0]
    element_set.inputs = []
    element_set.sequences = [
        hf.ValueSequence(path="inputs.diagram_seed", values=[17, 23])
    ]
    workflow = hf.Workflow.from_template(
        template,
        path=tmp_path,
        name="sequence",
        name_add_timestamp=False,
        name_use_dir=False,
        store="json",
    )
    graph = graph_from_workflow(workflow)
    assert [task["elements"] for task in graph["tasks"]] == [2, 2, 2]
    name, definition = graph["task_inputs"][0][0]
    assert name == "diagram_seed (sequence)"
    assert definition["values"] == [17, 23]


def test_template_preview_allows_an_expired_demo_source_file(tmp_path: Path) -> None:
    template = make_template()
    source = tmp_path / "removed-demo-directory" / "workflow.yaml"
    template.source_file = str(source)
    assert not source.exists()
    svg = render_template(template)
    assert 'class="workflow-graph"' in svg
    assert render_template(template) == svg
    assert template.source_file == str(source)
    assert template.script_base_dir == source.parent
    assert template.workflow is None


def test_normal_workflow_creation_still_archives_the_source_file(tmp_path: Path) -> None:
    template = make_template()
    source = tmp_path / "source.yaml"
    source.write_text("name: original_source\n", encoding="utf-8")
    template.source_file = str(source)
    workflow = hf.Workflow.from_template(
        template,
        path=tmp_path,
        name="archived",
        name_add_timestamp=False,
        name_use_dir=False,
        store="json",
    )
    archived = workflow.artifacts_path / source.name
    assert archived.read_text(encoding="utf-8") == source.read_text(encoding="utf-8")
