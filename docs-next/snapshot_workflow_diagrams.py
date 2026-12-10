"""Resolve example element graphs in temporary stores; never submit or run tasks.

The explicit maintainer export needs hpcflow installed. Normal documentation
builds only read its pinned JSON output and render SVG using the standard library.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack
import copy
from io import StringIO
import json
from pathlib import Path
import subprocess
import tempfile
from unittest.mock import patch
from typing import Any

from ruamel.yaml import YAML

from workflow_diagrams import content_hash
from hpcflow.sdk.diagrams import graph_from_workflow

ROOT = Path(__file__).resolve().parent


def extract_graph(workflow: Any) -> tuple[list[dict[str, Any]], list[list[int]]]:
    """Use initial-iteration dependencies, not adjacency or parameter-name guesses."""
    tasks = []
    edges: set[tuple[int, int, int, int]] = set()
    for ti, task in enumerate(workflow.tasks):
        tasks.append({"name": task.name, "elements": len(task.elements)})
        for ei, element in enumerate(task.elements):
            for upstream in element.iterations[0].get_element_dependencies(
                as_objects=True
            ):
                edges.add((upstream.task.index, upstream.index, ti, ei))
    return tasks, [list(edge) for edge in sorted(edges)]


def loop_annotations(data: dict[str, Any]) -> list[dict[str, Any]]:
    # These examples have no meta-task expansion. Resolve named references too.
    names = {task.get("name", task["schema"]): i for i, task in enumerate(data["tasks"])}

    def index(reference: int | str) -> int:
        return reference if isinstance(reference, int) else names[reference]

    result = []
    for loop_index, loop in enumerate(data.get("loops", [])):
        members = [index(ref) for ref in loop["tasks"]]
        item = {
            "name": loop.get("name") or f"loop_{loop_index+1}",
            "tasks": members,
            "iterations": loop["num_iterations"],
            "termination_task": index(loop.get("termination_task", loop["tasks"][-1])),
        }
        if termination := loop.get("termination"):
            item["termination"] = (
                f'{termination["path"]}: {json.dumps(termination["condition"])}'
            )
        result.append(item)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--matflow-repo", type=Path, default=ROOT.parent.parent / "matflow"
    )
    parser.add_argument("--only", nargs="+", help="Export only these named diagram cases")
    args = parser.parse_args()
    # Importing hpcflow does not import MatFlow or its scientific dependencies.
    from hpcflow.app import app

    yaml = YAML(typ="safe")
    manifest = json.loads((ROOT / "source-manifest.json").read_text(encoding="utf-8"))
    revision = manifest["matflow"]["commit"]
    repo = args.matflow_repo.resolve()
    raw = subprocess.check_output(
        [
            "git",
            "-c",
            f"safe.directory={repo.as_posix()}",
            "-C",
            str(repo),
            "show",
            f"{revision}:matflow/data/template_components/task_schemas.yaml",
        ]
    ).decode("utf-8")
    subset_path = ROOT / "matflow/examples/subset_simulation_toy_model.yaml"
    subset_data = yaml.load(subset_path.read_text(encoding="utf-8"))
    names = {task["schema"] for task in subset_data["tasks"]}
    all_schemas = yaml.load(raw)
    schemas = [
        schema
        for schema in all_schemas
        if "_".join(
            str(schema[k])
            for k in ("objective", "method", "implementation")
            if schema.get(k)
        )
        in names
    ]
    if len(schemas) != len(names):
        raise ValueError(
            "Could not resolve every subset-simulation schema at the pinned revision"
        )
    snapshot = ROOT / "matflow/workflows/_diagrams/subset-schemas.yaml"
    snapshot.parent.mkdir(parents=True, exist_ok=True)
    with snapshot.open("w", encoding="utf-8", newline="\n") as stream:
        yaml.dump(schemas, stream)
    components = {
        "subset_simulation_toy_model": (snapshot, {"task_schemas": schemas}, revision)
    }
    if not args.only or "tension_DAMASK_Al" in args.only:
        tension_data = yaml.load(
            (ROOT / "matflow/examples/tension_DAMASK_Al.yaml").read_text(encoding="utf-8")
        )
        tension_names = {task["schema"] for task in tension_data["tasks"]}
        tension_schemas = [
            schema
            for schema in all_schemas
            if "_".join(
                str(schema[k])
                for k in ("objective", "method", "implementation")
                if schema.get(k)
            )
            in tension_names
        ]
        if len(tension_schemas) != len(tension_names):
            raise ValueError(
                "Could not resolve every tension schema at the pinned revision"
            )
        command_files = yaml.load(
            subprocess.check_output(
                [
                    "git",
                    "-c",
                    f"safe.directory={repo.as_posix()}",
                    "-C",
                    str(repo),
                    "show",
                    f"{revision}:matflow/data/template_components/command_files.yaml",
                ]
            ).decode("utf-8")
        )
        tension_components = {
            "task_schemas": tension_schemas,
            "command_files": command_files,
        }
        tension_snapshot = snapshot.with_name("tension-components.yaml")
        with tension_snapshot.open("w", encoding="utf-8", newline="\n") as stream:
            yaml.dump(tension_components, stream)
        components["tension_DAMASK_Al"] = (tension_snapshot, tension_components, revision)
    if not args.only or "lm_fit_toy_model" in args.only:
        fit_data = yaml.load(
            (ROOT / "matflow/examples/lm_fit_toy_model.yaml").read_text(encoding="utf-8")
        )
        fit_names = {task["schema"] for task in fit_data["tasks"]}
        fit_schemas = [
            schema
            for schema in all_schemas
            if "_".join(
                str(schema[k])
                for k in ("objective", "method", "implementation")
                if schema.get(k)
            )
            in fit_names
        ]
        if len(fit_schemas) != len(fit_names):
            raise ValueError(
                "Could not resolve every fitting schema at the pinned revision"
            )
        fit_components = {"task_schemas": fit_schemas}
        fit_snapshot = snapshot.with_name("lm-fit-components.yaml")
        with fit_snapshot.open("w", encoding="utf-8", newline="\n") as stream:
            yaml.dump(fit_components, stream)
        components["lm_fit_toy_model"] = (fit_snapshot, fit_components, revision)
    for component_case, snapshot_name in (
        ("fit_single_crystal_parameters", "crystal-fitting-components.yaml"),
        ("generate_ROM_training_data", "rom-training-components.yaml"),
        ("subset_simulation_DAMASK_Mg_DA", "subset-damask-da-components.yaml"),
    ):
        if args.only and component_case not in args.only:
            continue
        cp_source = f"matflow/data/workflows/{component_case}.yaml"
        cp_revision = (
            manifest["matflow"].get("workflow_revisions", {}).get(cp_source, revision)
        )
        cp_data = yaml.load(
            (ROOT / f"matflow/examples/{component_case}.yaml").read_text(encoding="utf-8")
        )
        meta_tasks = cp_data.get("meta_tasks", {})
        task_definitions = cp_data["tasks"] + [
            task for group in meta_tasks.values() for task in group
        ]
        cp_names = {
            task["schema"]
            for task in task_definitions
            if task["schema"] not in meta_tasks
        }
        cp_definitions = {}
        for component in ("task_schemas", "command_files"):
            content = subprocess.check_output(
                [
                    "git",
                    "-c",
                    f"safe.directory={repo.as_posix()}",
                    "-C",
                    str(repo),
                    "show",
                    f"{cp_revision}:matflow/data/template_components/{component}.yaml",
                ]
            ).decode("utf-8")
            definitions = yaml.load(content)
            if component == "task_schemas":
                definitions = [
                    schema
                    for schema in definitions
                    if "_".join(
                        str(schema[k])
                        for k in ("objective", "method", "implementation")
                        if schema.get(k)
                    )
                    in cp_names
                ]
                if len(definitions) != len(cp_names):
                    raise ValueError(
                        f"Could not resolve every schema for {component_case}"
                    )
            cp_definitions[component] = definitions
        cp_snapshot = snapshot.with_name(snapshot_name)
        with cp_snapshot.open("w", encoding="utf-8", newline="\n") as stream:
            yaml.dump(cp_definitions, stream)
        components[component_case] = (
            cp_snapshot,
            cp_definitions,
            cp_revision,
        )
    cases = [
        (
            "hpcflow",
            "numbers",
            "Numbers: single case",
            "hpcflow/examples/numbers/numbers.yaml",
            None,
        ),
        (
            "hpcflow",
            "numbers-paired",
            "Numbers: paired cases",
            "hpcflow/examples/numbers/numbers.yaml",
            "paired",
        ),
        (
            "hpcflow",
            "numbers-combined",
            "Numbers: all combinations",
            "hpcflow/examples/numbers/numbers.yaml",
            "combined",
        ),
        (
            "hpcflow",
            "workflow_1",
            "Minimal shell task",
            "hpcflow/examples/workflow_1.yaml",
            None,
        ),
        (
            "matflow",
            "elasticity",
            "Elastic response and modulus",
            "matflow/examples/elasticity/elasticity.yaml",
            None,
        ),
        (
            "matflow",
            "subset_simulation_toy_model",
            "Subset simulation: initial element space",
            "matflow/examples/subset_simulation_toy_model.yaml",
            None,
        ),
        (
            "matflow",
            "tension_DAMASK_Al",
            "Aluminium tension with DAMASK",
            "matflow/examples/tension_DAMASK_Al.yaml",
            None,
        ),
        (
            "matflow",
            "lm_fit_toy_model",
            "Levenberg-Marquardt fitting: initial element space",
            "matflow/examples/lm_fit_toy_model.yaml",
            None,
        ),
    ]
    cases.append(
        (
            "matflow",
            "fit_single_crystal_parameters",
            "Fit crystal-plasticity parameters",
            "matflow/examples/fit_single_crystal_parameters.yaml",
            None,
        )
    )
    cases.append(
        (
            "matflow",
            "generate_ROM_training_data",
            "ROM training data: three loads and two microstructures",
            "matflow/examples/generate_ROM_training_data.yaml",
            None,
        )
    )
    cases.append(
        (
            "matflow",
            "subset_simulation_DAMASK_Mg_DA",
            "DAMASK magnesium subset simulation with delayed acceptance",
            "matflow/examples/subset_simulation_DAMASK_Mg_DA.yaml",
            None,
        )
    )
    if args.only:
        unknown = set(args.only) - {case[1] for case in cases}
        if unknown:
            parser.error(f"Unknown diagram cases: {', '.join(sorted(unknown))}")
        cases = [case for case in cases if case[1] in args.only]
    engine_revision = subprocess.check_output(
        ["git", "-C", str(ROOT.parent), "rev-parse", "HEAD"], text=True
    ).strip()
    # All config, caches, runtime files and unsubmitted workflow stores are private.
    with tempfile.TemporaryDirectory(
        prefix="workflow-diagrams-"
    ) as tmp, ExitStack() as cleanup:
        directory = Path(tmp)
        app._user_data_dir = directory / "data"
        app._user_cache_dir = directory / "cache"
        app._user_runtime_dir = directory / "runtime"
        app._user_data_hostname_dir = None

        def close() -> None:
            app.unload_config()
            handler = app.log.file_handler
            app.log.remove_file_handler()
            if handler is not None:
                handler.close()

        cleanup.callback(close)
        app.load_config(config_dir=directory / "config")
        external_inputs: list[str] = []

        def symbolic_demo_file(name: str) -> Path:
            # File contents are inputs to task scripts, not to element planning.
            # Resolve their names without downloading or reading experimental data.
            external_inputs.append(name)
            return directory / "external-inputs" / name

        cleanup.enter_context(
            patch.object(app, "get_demo_data_file_path", symbolic_demo_file)
        )
        for application, name, title, source, variant in cases:
            external_inputs.clear()
            data = yaml.load((ROOT / source).read_text(encoding="utf-8"))
            sources = {source: content_hash(ROOT / source)}
            data.setdefault("name", name)
            variables = None
            planning_assumptions = None
            if name == "generate_ROM_training_data":
                # Preserve all sampling/nesting declarations. Only the external
                # numeric values are replaced with repeated template defaults.
                # They are used for cardinality planning, never for a simulation.
                variables = {
                    "num_load_cases": "3",
                    "num_microstructures_per_load_case": "2",
                }
                parameter_file = directory / "external-inputs/posterior.txt"
                parameter_file.parent.mkdir(parents=True, exist_ok=True)
                paths = data["tasks"][-1]["multi_path_sequences"][0]["paths"]
                values = []
                for path in paths:
                    value = data["tasks"][-1]
                    for part in path.split("."):
                        value = (
                            value[int(part)] if isinstance(value, list) else value[part]
                        )
                    values.append(value)
                parameter_file.write_text(
                    (" ".join(str(v) for v in values) + "\n") * 6,
                    encoding="utf-8",
                    newline="\n",
                )
                planning_assumptions = {
                    "variables": variables,
                    "parameter_file": "posterior.txt",
                    "rows": 6,
                    "columns": len(paths),
                    "values": "repeated template defaults for structural planning only; not posterior samples",
                }
            if variant:
                edit = f"hpcflow/examples/numbers/{variant}.yaml"
                data["tasks"][0] = yaml.load((ROOT / edit).read_text(encoding="utf-8"))[0]
                sources[edit] = content_hash(ROOT / edit)
            if name in components:
                component_path, definitions, _ = components[name]
                data.setdefault("template_components", {}).update(
                    copy.deepcopy(definitions)
                )
                relative = component_path.relative_to(ROOT).as_posix()
                sources[relative] = content_hash(component_path)
            buffer = StringIO()
            yaml.dump(data, buffer)
            template = app.WorkflowTemplate.from_YAML_string(
                buffer.getvalue(), variables=variables
            )
            workflow = app.Workflow.from_template(
                template,
                path=directory,
                name=name,
                name_add_timestamp=False,
                store="json",
            )
            if data.get("meta_tasks"):
                resolved = graph_from_workflow(workflow)
                tasks, edges = resolved["tasks"], resolved["edges"]
            else:
                resolved = None
                tasks, edges = extract_graph(workflow)
            graph: dict[str, Any] = {
                "format": 1,
                "title": title,
                "sources": sources,
                "resolver": {
                    "engine_commit": engine_revision,
                    "engine_version": app.version,
                    "component_commit": (
                        components[name][2] if name in components else None
                    ),
                },
                "scope": "initial element iteration; no tasks executed or submitted",
                "tasks": tasks,
                "edges": edges,
                "loops": resolved["loops"] if resolved else loop_annotations(data),
            }
            if resolved:
                graph["task_inputs"] = resolved["task_inputs"]
                graph["meta_task_expansion"] = {
                    "template_tasks": len(data["tasks"]),
                    "expanded_tasks": len(tasks),
                    "definitions": {
                        name: len(group) for name, group in data["meta_tasks"].items()
                    },
                }
            if external_inputs:
                graph["external_inputs"] = {
                    "demo_data_files": sorted(set(external_inputs)),
                    "resolution": "symbolic paths only; file contents were not downloaded or read",
                }
            if planning_assumptions:
                graph["planning_assumptions"] = planning_assumptions
                graph["external_inputs"][
                    "resolution"
                ] = "No external data downloaded or read; posterior.txt replaced by six local shape-only rows"
            destination = ROOT / application / "workflows/_diagrams" / f"{name}.json"
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(
                json.dumps(graph, indent=2) + "\n", encoding="utf-8", newline="\n"
            )
            print(
                f'{application}/{name}: {[task["elements"] for task in tasks]} elements; {len(edges)} links'
            )


if __name__ == "__main__":
    main()
