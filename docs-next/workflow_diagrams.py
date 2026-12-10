"""Sphinx adapter for pinned graphs and the shared, lightweight SDK renderer."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any

ROOT = Path(__file__).resolve().parent
# Use the shared, standard-library renderer from this checkout, without loading an app.
sys.path.insert(0, str(ROOT.parent))
from hpcflow.sdk.diagrams import reduce_dependencies, render_svg


def local_task_inputs(
    graph: dict[str, Any], root: Path = ROOT
) -> list[list[tuple[str, Any]]]:
    """Read only explicit template inputs, preserving expressions and sequence definitions."""
    from ruamel.yaml import YAML

    definitions: list[dict[str, Any]] = []
    for source in graph.get("sources", {}):
        if "/examples/" not in source or not source.endswith((".yaml", ".yml")):
            continue
        data = YAML(typ="safe").load((root / source).read_text(encoding="utf-8"))
        if isinstance(data, dict) and "tasks" in data:
            definitions = data["tasks"]
        elif isinstance(data, list) and definitions:
            # The numbers examples replace their first task with this YAML fragment.
            definitions = data + definitions[len(data) :]
    result = []
    for definition in definitions:
        values = list(definition.get("inputs", {}).items())
        for sequence in definition.get("sequences", []):
            path = sequence.get("path", "")
            if path.startswith("inputs."):
                values.append(
                    (
                        path[7:] + " (sequence)",
                        {k: v for k, v in sequence.items() if k != "path"},
                    )
                )
        result.append(values)
    return result


def content_hash(path: Path) -> str:
    return hashlib.sha256(path.read_text(encoding="utf-8").encode("utf-8")).hexdigest()


def prepare_diagrams(root: Path = ROOT) -> None:
    for app in ("hpcflow", "matflow"):
        for path in sorted((root / app / "workflows/_diagrams").glob("*.json")):
            graph = json.loads(path.read_text(encoding="utf-8"))
            if graph.get("format") != 1:
                raise ValueError(f"Unknown graph format: {path}")
            for source, expected in graph["sources"].items():
                if content_hash(root / source) != expected:
                    raise ValueError(
                        f"Diagram source changed: {source}; run snapshot_workflow_diagrams.py"
                    )
            annotation_path = path.parent / "presentation" / path.name
            presentation = (
                json.loads(annotation_path.read_text(encoding="utf-8"))
                if annotation_path.is_file()
                else None
            )
            path.with_suffix(".svg").write_text(
                render_svg(
                    graph,
                    presentation,
                    task_inputs=graph.get("task_inputs", local_task_inputs(graph, root)),
                    task_links={
                        task.get(
                            "schema", task["name"]
                        ): f'../../tasks/{task.get("schema", task["name"])}.html'
                        for task in graph["tasks"]
                        if (
                            root
                            / app
                            / "tasks"
                            / f'{task.get("schema", task["name"])}.rst'
                        ).is_file()
                    },
                ),
                encoding="utf-8",
                newline="\n",
            )


def setup(app: Any) -> dict[str, Any]:
    # Import Sphinx only when used as an extension. Snapshot rendering/export
    # remains usable without the documentation dependencies installed.
    from docutils import nodes
    from docutils.parsers.rst import directives
    from sphinx.util.docutils import SphinxDirective

    class WorkflowDiagram(SphinxDirective):
        required_arguments = 1
        has_content = True
        option_spec = {"alt": directives.unchanged, "class": directives.class_option}

        def run(self) -> list[nodes.Node]:
            name = self.arguments[0]
            if not re.fullmatch(r"[A-Za-z0-9_-]+", name):
                raise self.error("Expected a workflow diagram name")
            source_root = Path(self.env.srcdir)
            path = source_root / "workflows/_diagrams" / f"{name}.json"
            self.env.note_dependency(str(path))
            graph = json.loads(path.read_text(encoding="utf-8"))
            for source, expected in graph["sources"].items():
                self.env.note_dependency(str(ROOT / source))
                if content_hash(ROOT / source) != expected:
                    raise self.error(
                        f"Diagram source changed: {source}; refresh its snapshot"
                    )
            annotation_path = path.parent / "presentation" / path.name
            self.env.note_dependency(str(annotation_path))
            presentation = (
                json.loads(annotation_path.read_text(encoding="utf-8"))
                if annotation_path.is_file()
                else None
            )
            links = {}
            for task in graph["tasks"]:
                schema = task.get("schema", task["name"])
                target = f"tasks/{schema}"
                self.env.note_dependency(str(source_root / f"{target}.rst"))
                if target in self.env.found_docs:
                    links[schema] = self.env.app.builder.get_relative_uri(
                        self.env.docname, target
                    )
            identity = f"{self.env.docname}:{name}:{self.lineno}"
            prefix = "wf-" + hashlib.sha256(identity.encode("utf-8")).hexdigest()[:12]
            for source in graph.get("sources", {}):
                self.env.note_dependency(str(ROOT / source))
            for dependency in (
                "diagrams.py",
                "diagram_layout.py",
                "data/workflow_diagrams.js",
            ):
                self.env.note_dependency(str(ROOT.parent / "hpcflow/sdk" / dependency))
            svg = render_svg(
                graph,
                presentation,
                task_links=links,
                id_prefix=prefix,
                task_inputs=graph.get("task_inputs", local_task_inputs(graph)),
            )
            figure = nodes.figure(classes=["workflow-diagram"])
            figure += nodes.raw("", svg, format="html")
            messages: list[nodes.system_message] = []
            if self.content:
                caption, messages = self.state.inline_text(
                    " ".join(self.content), self.lineno
                )
                figure += nodes.caption("", "", *caption)
            help_text = (
                "Click a task block to show defined inputs. Linked task titles open their schema documentation."
                if links
                else "Click a task block to show defined inputs. Dedicated schema pages for these tasks have not yet been added."
            )
            return [
                figure,
                nodes.paragraph(text=help_text, classes=["workflow-diagram-help"]),
                *messages,
            ]

    app.add_directive("workflow-diagram", WorkflowDiagram)
    return {"version": "1", "parallel_read_safe": True, "parallel_write_safe": True}
