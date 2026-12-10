"""Refresh the selected MatFlow task schemas and their calculation source listings."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
from ruamel.yaml import YAML

from task_input_docs import export_input_docs

ROOT = Path(__file__).resolve().parent
SCHEMAS = {
    "generate_volume_element_from_voronoi": (
        "generate_volume_element",
        "from_voronoi",
        None,
    ),
    "generate_volume_element_from_statistics": (
        "generate_volume_element",
        "from_statistics",
        None,
    ),
    "sample_texture_random_mtex": ("sample_texture", "random", "mtex"),
}
SCRIPTS = (
    "damask/generate_volume_element_voronoi.py",
    "dream_3D/generate_volume_element_statistics.py",
    "dream_3D/parse_dream_3D_volume_element.py",
    "mtex/sample_texture_random.m",
)
SUPPORTING_SOURCES = {
    "param_classes/seeds.py": "matflow/param_classes/seeds.py",
    "param_classes/orientations.py": "matflow/param_classes/orientations.py",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--matflow-repo", type=Path, default=ROOT.parent.parent / "matflow"
    )
    args = parser.parse_args()
    repo = args.matflow_repo.resolve()
    git = ["git", "-c", f"safe.directory={repo.as_posix()}", "-C", str(repo)]
    commit = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
    yaml = YAML(typ="safe")
    yaml.default_flow_style = False
    source = repo / "matflow/data/template_components/task_schemas.yaml"
    schemas = yaml.load(source.read_text(encoding="utf-8"))
    selected = {}
    for name, selector in SCHEMAS.items():
        matches = [
            s
            for s in schemas
            if tuple(s.get(k) for k in ("objective", "method", "implementation"))
            == selector
        ]
        if len(matches) != 1:
            raise ValueError(
                f"Expected exactly one schema for {name}; found {len(matches)}"
            )
        selected[name] = matches[0]
    parameter_source = repo / "matflow/data/template_components/parameters.yaml"
    parameter_names = {
        entry["parameter"] for schema in selected.values() for entry in schema["inputs"]
    }
    parameters = {
        p["type"]: p
        for p in yaml.load(parameter_source.read_text(encoding="utf-8"))
        if p["type"] in parameter_names
    }
    # A schema can introduce a parameter name without a global validation definition.
    implicit_parameters = sorted(parameter_names - parameters.keys())
    parameters.update({name: {"type": name} for name in implicit_parameters})
    # Read and validate all sources before updating the snapshot.
    scripts = {
        name: (repo / "matflow/data/scripts" / name).read_text(encoding="utf-8")
        for name in SCRIPTS
    }
    supporting = {
        name: (repo / source).read_text(encoding="utf-8")
        for name, source in SUPPORTING_SOURCES.items()
    }
    paths = [
        "matflow/data/template_components/task_schemas.yaml",
        "matflow/data/template_components/parameters.yaml",
        *[f"matflow/data/scripts/{name}" for name in SCRIPTS],
        *SUPPORTING_SOURCES.values(),
    ]
    dirty = subprocess.check_output(
        [*git, "status", "--porcelain", "--", *paths], text=True
    ).strip()
    destination = ROOT / "matflow/tasks/_sources"
    destination.mkdir(parents=True, exist_ok=True)
    for name, schema in selected.items():
        with (destination / f"{name}.yaml").open(
            "w", encoding="utf-8", newline="\n"
        ) as stream:
            yaml.dump(schema, stream)
    for name, content in scripts.items():
        path = destination / "scripts" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8", newline="\n")
    for name, content in supporting.items():
        path = destination / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8", newline="\n")
    parameter_snapshot = destination / "parameters.yaml"
    with parameter_snapshot.open("w", encoding="utf-8", newline="\n") as stream:
        yaml.dump(list(parameters.values()), stream)
    input_docs = export_input_docs(destination, selected, parameters)
    files = [
        *(destination / f"{name}.yaml" for name in selected),
        *(destination / "scripts" / name for name in scripts),
        *(destination / name for name in supporting),
        parameter_snapshot,
        *input_docs,
    ]
    manifest = {
        "repository": "hpcflow/matflow",
        "commit": commit,
        "sources_have_local_changes": bool(dirty),
        "source_paths": paths,
        "parameters_without_definitions": implicit_parameters,
        "example_sha256": {
            p.relative_to(destination.parent)
            .as_posix(): hashlib.sha256(p.read_text(encoding="utf-8").encode("utf-8"))
            .hexdigest()
            for p in [
                destination.parent / "input-examples.yaml",
                *sorted((destination.parent / "examples").glob("*.yaml")),
            ]
        },
        "sha256": {
            p.relative_to(destination)
            .as_posix(): hashlib.sha256(p.read_text(encoding="utf-8").encode("utf-8"))
            .hexdigest()
            for p in files
        },
    }
    (destination / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    print(f"Refreshed {len(selected)} schemas and {len(scripts)} scripts from {commit}")


if __name__ == "__main__":
    main()
